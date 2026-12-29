//! Event-driven executor on top of a Tokio runtime.
//!
//! The middleware tells this executor when something is ready, instead of the executor
//! asking a wait set. The work is spread over [pumps][pump]: Tokio tasks that each own
//! a payload and run the callbacks of their entities one at a time. Every
//! [`Worker`][crate::Worker] is one pump, and so is every entity that belongs directly
//! to a node. Tokio decides which thread runs which pump.
//!
//! What runs when:
//!
//! - Synchronous callbacks are called directly by the pump.
//! - An async callback of a subscription finishes before the next message is taken, so
//!   the history setting of the subscription applies when it is slow.
//! - Async callbacks of services and actions run in a task of their own, so one slow
//!   request does not hold up the next.
//! - Callbacks only *start* while the executor is spinning, and none is running when
//!   spin returns. An async callback that is waiting for something at that moment
//!   continues like any other Tokio task, and so does everything that was started with
//!   [`ExecutorCommands::run`][crate::ExecutorCommands::run].
//!
//! If a callback panics, no other callback starts, and once the running ones are done
//! the panic continues out of [`Executor::spin`]. An error also ends the spin.

mod pump;
#[cfg(test)]
mod scheduling_tests;
mod spin;
mod timer_scheduler;

use std::{sync::Arc, time::Duration};

use futures::future::BoxFuture;
use tokio::runtime::{Handle, Runtime, RuntimeFlavor};

use pump::PumpShared;
use spin::{ExecutorShared, Outcome};
pub(crate) use timer_scheduler::{Alarm, AlarmHandle, AlarmKind};

use super::Executor;
use crate::{
    log_error, Context, ExecutorChannel, ExecutorRuntime, ExecutorWorkerOptions, PayloadTask,
    RclPrimitiveKind, RclrsError, SpinConditions, Waitable, WeakActivityListener, WorkerChannel,
};

/// The runtime of the Tokio executor. Create one with [`CreateTokioExecutor`].
pub struct TokioExecutorRuntime {
    /// `None` only while a helper thread drives a runtime that has no threads of its own.
    host: Option<RuntimeHost>,
    shared: Arc<ExecutorShared>,
}

impl TokioExecutorRuntime {
    fn new() -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("Failed to create Tokio runtime for rclrs executor");

        Self::with_runtime(runtime)
    }

    fn with_runtime(runtime: Runtime) -> Self {
        Self {
            shared: ExecutorShared::new(runtime.handle().clone()),
            host: Some(RuntimeHost::Owned(runtime)),
        }
    }

    fn with_handle(handle: Handle) -> Self {
        Self {
            shared: ExecutorShared::new(handle),
            host: Some(RuntimeHost::Adopted),
        }
    }

    /// Whether Tokio allows the current thread to block on a future.
    fn can_block(&self) -> bool {
        if Handle::try_current().is_err() {
            return true;
        }

        // A current runtime alone does not rule it out. There also is one in
        // `spawn_blocking`, for example. Tokio has no way to ask, it only panics, so
        // without unwinding there is no way to find out.
        cfg!(panic = "unwind")
            && std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                self.shared.handle().block_on(async {})
            }))
            .is_ok()
    }

    /// Whether anything runs the tasks of the runtime. This waits until `limit` for it.
    fn is_driven(&self, limit: Duration) -> bool {
        let (sender, receiver) = std::sync::mpsc::channel();
        self.shared.handle().spawn(async move {
            let _ = sender.send(());
        });

        receiver.recv_timeout(limit).is_ok()
    }

    /// Spin on the runtime of the executor and wait for it from any other one.
    async fn spin_on_host(&mut self, conditions: SpinConditions) -> Outcome {
        let spin = Arc::clone(&self.shared).spin(conditions);

        match self.host.take() {
            Some(RuntimeHost::Owned(runtime))
                if runtime.handle().runtime_flavor() == RuntimeFlavor::CurrentThread =>
            {
                // Such a runtime only makes progress while a thread is blocked on it.
                let (sender, receiver) = futures::channel::oneshot::channel();
                std::thread::spawn(move || {
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        runtime.block_on(spin)
                    }));
                    // If nobody waits for this anymore, the runtime is dropped here,
                    // which would not be allowed in an async context.
                    let _ = sender.send((runtime, result));
                });

                let (runtime, result) = receiver.await.expect("the thread always sends a result");
                self.host = Some(RuntimeHost::Owned(runtime));

                result.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
            }
            host => {
                self.host = host;

                match self.shared.handle().spawn(spin).await {
                    Ok(outcome) => outcome,
                    Err(err) => match err.try_into_panic() {
                        Ok(panic) => std::panic::resume_unwind(panic),
                        // An adopted runtime was shut down.
                        Err(_) => Outcome::default(),
                    },
                }
            }
        }
    }
}

impl ExecutorRuntime for TokioExecutorRuntime {
    fn channel(&self) -> Arc<dyn ExecutorChannel> {
        Arc::new(TokioExecutorChannel {
            shared: Arc::clone(&self.shared),
        })
    }

    fn spin(&mut self, conditions: SpinConditions) -> Vec<RclrsError> {
        if !self.can_block() {
            return vec![RclrsError::BlockingSpinInAsyncContext];
        }

        let is_adopted = matches!(self.host, Some(RuntimeHost::Adopted));
        let flavor = self.shared.handle().runtime_flavor();
        if is_adopted
            && flavor == RuntimeFlavor::CurrentThread
            && !self.is_driven(Duration::from_secs(1))
        {
            log_error!(
                "rclrs.executor.tokio_executor",
                "This executor uses a current-thread runtime that is not running, and spin \
                cannot run it. No callback will run and no timeout will fire until another \
                thread blocks on that runtime. Use `spin_async` inside its `block_on`, or \
                let the executor own the runtime.",
            );
        }

        let spin = Arc::clone(&self.shared).spin(conditions);
        let outcome = match &self.host {
            Some(RuntimeHost::Owned(runtime)) => runtime.block_on(spin),
            _ => self.shared.handle().block_on(spin),
        };

        outcome.into_errors()
    }

    fn spin_async(
        mut self: Box<Self>,
        conditions: SpinConditions,
    ) -> BoxFuture<'static, (Box<dyn ExecutorRuntime>, Vec<RclrsError>)> {
        // If this future is dropped early, the executor inside it is dropped too, which
        // ends the spin.
        Box::pin(async move {
            let errors = self.spin_on_host(conditions).await.into_errors();

            (self as Box<dyn ExecutorRuntime>, errors)
        })
    }
}

impl Drop for TokioExecutorRuntime {
    fn drop(&mut self) {
        self.shared.shutdown();

        if let Some(RuntimeHost::Owned(runtime)) = self.host.take() {
            if Handle::try_current().is_ok() {
                // Tokio does not allow to wait for a runtime in an async context.
                runtime.shutdown_background();
            }
        }

        self.shared.timers.shutdown();
    }
}

/// Where the tasks of the executor run.
enum RuntimeHost {
    /// A runtime that belongs to this executor and shuts down with it.
    Owned(Runtime),
    /// A runtime of the caller. The executor only spawns tasks on it.
    Adopted,
}

/// This trait allows [`Context`] to create a Tokio-based executor.
///
/// There are two families of constructors. The `create_tokio_executor*` methods
/// give the executor its **own** runtime. The `*_on_current_runtime` /
/// `*_with_handle` methods **adopt** a runtime the caller already has (for
/// example the one set up by `#[tokio::main]`), so ROS callbacks and the caller's
/// other Tokio work share a single runtime and thread pool.
///
/// Inside `#[tokio::main]`, prefer the adopting constructors, so that there is only
/// one set of threads. An executor with its own runtime also works there, as long as
/// it is driven with `spin_async`.
///
/// When adopting a runtime, note that:
///
/// - The blocking [`Executor::spin`] returns an error when it is called from async
///   code, even if the executor has its own runtime. Use [`Executor::spin_async`] there,
///   or call `spin` inside `tokio::task::spawn_blocking`. A program that is built with
///   `panic = "abort"` gets the error in `spawn_blocking` too, because Tokio offers no
///   other way to tell the two apart than to catch a panic.
/// - The blocking [`Executor::spin`] cannot run a current-thread runtime that it adopted.
///   Some thread has to block on that runtime, or nothing runs and not even a timeout
///   ends the spin.
/// - The adopted runtime must have Tokio's time driver enabled (`enable_time` or
///   `enable_all`; `#[tokio::main]` does by default). Every spin relies on it, also
///   without a timeout.
/// - A current-thread runtime is fine for async or short non-blocking callbacks,
///   but a blocking or CPU-bound sync callback occupies the single thread, and
///   `tokio::task::block_in_place` (the usual escape hatch) panics on a
///   current-thread runtime. Use a multi-threaded runtime if callbacks can block.
pub trait CreateTokioExecutor {
    /// Create an event-driven Tokio-based executor associated with this
    /// [`Context`], with its own default multi-threaded Tokio runtime.
    fn create_tokio_executor(&self) -> Executor;

    /// Create an event-driven Tokio-based executor with a caller-provided Tokio
    /// runtime (e.g. to control worker-thread count or names). The executor owns
    /// the runtime.
    fn create_tokio_executor_with_runtime(&self, runtime: tokio::runtime::Runtime) -> Executor;

    /// Create an event-driven Tokio-based executor that runs on the **current**
    /// Tokio runtime instead of creating its own. Must be called from within a
    /// runtime (panics otherwise, like [`tokio::runtime::Handle::current`]). See
    /// the trait docs for the time-driver and current-thread caveats.
    fn create_tokio_executor_on_current_runtime(&self) -> Executor;

    /// Create an event-driven Tokio-based executor that runs on the runtime
    /// behind `handle`, instead of creating its own. Like
    /// [`create_tokio_executor_on_current_runtime`][Self::create_tokio_executor_on_current_runtime]
    /// but for callers that hold a [`Handle`][tokio::runtime::Handle] without
    /// being on a runtime thread at construction time.
    fn create_tokio_executor_with_handle(&self, handle: tokio::runtime::Handle) -> Executor;
}

impl CreateTokioExecutor for Context {
    fn create_tokio_executor(&self) -> Executor {
        self.create_executor(TokioExecutorRuntime::new())
    }

    fn create_tokio_executor_with_runtime(&self, runtime: tokio::runtime::Runtime) -> Executor {
        self.create_executor(TokioExecutorRuntime::with_runtime(runtime))
    }

    fn create_tokio_executor_on_current_runtime(&self) -> Executor {
        self.create_executor(TokioExecutorRuntime::with_handle(
            tokio::runtime::Handle::current(),
        ))
    }

    fn create_tokio_executor_with_handle(&self, handle: tokio::runtime::Handle) -> Executor {
        self.create_executor(TokioExecutorRuntime::with_handle(handle))
    }
}

struct TokioExecutorChannel {
    shared: Arc<ExecutorShared>,
}

impl ExecutorChannel for TokioExecutorChannel {
    fn create_worker(&self, options: ExecutorWorkerOptions) -> Arc<dyn WorkerChannel> {
        Arc::new(TokioWorkerChannel {
            pump: PumpShared::spawn(&self.shared, options.payload, true),
        })
    }

    fn create_node_channel(&self, options: ExecutorWorkerOptions) -> Arc<dyn WorkerChannel> {
        Arc::new(TokioNodeChannel {
            base: PumpShared::spawn(&self.shared, options.payload, false),
        })
    }

    fn wake_all_wait_sets(&self) {
        self.shared.wake();
    }
}

/// The channel of a [`Worker`][crate::Worker]. Everything goes to the same pump.
struct TokioWorkerChannel {
    pump: Arc<PumpShared>,
}

impl WorkerChannel for TokioWorkerChannel {
    fn add_async_task(&self, f: BoxFuture<'static, ()>) {
        self.pump.executor().spawn(f);
    }

    fn add_to_wait_set(&self, new_entity: Waitable) {
        self.pump.add_entity(new_entity);
    }

    fn send_payload_task(&self, f: PayloadTask) {
        self.pump.send_task(f);
    }

    fn add_activity_listener(&self, listener: WeakActivityListener) {
        self.pump.add_listener(listener);
    }
}

impl Drop for TokioWorkerChannel {
    fn drop(&mut self) {
        self.pump.seal();
    }
}

/// The channel for everything that belongs directly to a node. Every entity gets a pump
/// of its own.
struct TokioNodeChannel {
    /// For everything that is not an entity with callbacks.
    base: Arc<PumpShared>,
}

impl WorkerChannel for TokioNodeChannel {
    fn add_async_task(&self, f: BoxFuture<'static, ()>) {
        self.base.executor().spawn(f);
    }

    /// Guard conditions do nothing here, because the middleware cannot tell when they
    /// are triggered. The ones that wake up a wait set are not needed. The one that
    /// reports changes of the graph would be, but everyone who waits for such a change
    /// also checks for it periodically, so it is only noticed a bit later.
    fn add_to_wait_set(&self, new_entity: Waitable) {
        if new_entity.kind() == RclPrimitiveKind::GuardCondition {
            self.base.add_entity(new_entity);
            return;
        }

        let pump = PumpShared::spawn(self.base.executor(), Box::new(()), false);
        pump.add_entity(new_entity);
        pump.seal();
    }

    fn send_payload_task(&self, f: PayloadTask) {
        self.base.send_task(f);
    }

    fn add_activity_listener(&self, listener: WeakActivityListener) {
        self.base.add_listener(listener);
    }
}

impl Drop for TokioNodeChannel {
    fn drop(&mut self) {
        self.base.seal();
    }
}

#[cfg(test)]
mod tests {
    use crate::*;
    use ros_env::{test_msgs, test_msgs::msg};
    use std::{
        sync::{
            atomic::{AtomicBool, AtomicUsize, Ordering},
            Arc,
        },
        time::{Duration, Instant},
    };

    /// The executor can adopt the current Tokio runtime (the `#[tokio::main]`
    /// pattern) instead of owning one, and deliver messages while driven by
    /// `spin_async().await` from within that runtime.
    #[tokio::test(flavor = "multi_thread")]
    async fn tokio_adopts_current_runtime() -> Result<(), RclrsError> {
        let mut executor = Context::default().create_tokio_executor_on_current_runtime();
        let node = executor.create_node(
            format!("test_tokio_adopt_mt_{}", line!()).start_parameter_services(false),
        )?;
        let qos = QoSProfile::default().reliable().keep_last(10);

        let received = Arc::new(AtomicUsize::new(0));
        let received_cb = Arc::clone(&received);
        let _sub = node.create_subscription::<msg::Empty, _>(
            "tokio_adopt_mt_topic".qos(qos),
            move |_m: msg::Empty| {
                received_cb.fetch_add(1, Ordering::Relaxed);
            },
        )?;
        let publisher = node.create_publisher::<msg::Empty>("tokio_adopt_mt_topic".qos(qos))?;

        // Drive the executor with `spin_async` on the current runtime (no separate
        // runtime, no helper thread), republishing to ride out discovery until a
        // message arrives.
        let deadline = Instant::now() + Duration::from_secs(10);
        while received.load(Ordering::Relaxed) == 0 && Instant::now() < deadline {
            publisher.publish(msg::Empty::default())?;
            let (exec, _) = executor
                .spin_async(SpinOptions::spin_once().timeout(Duration::from_millis(200)))
                .await;
            executor = exec;
        }

        assert!(
            received.load(Ordering::Relaxed) > 0,
            "no message delivered while running on the adopted runtime",
        );
        Ok(())
    }

    /// Adopting a current-thread runtime works for a short non-blocking callback.
    #[tokio::test(flavor = "current_thread")]
    async fn tokio_adopts_current_thread_runtime() -> Result<(), RclrsError> {
        let mut executor = Context::default().create_tokio_executor_on_current_runtime();
        let node = executor.create_node(
            format!("test_tokio_adopt_ct_{}", line!()).start_parameter_services(false),
        )?;
        let qos = QoSProfile::default().reliable().keep_last(10);

        let received = Arc::new(AtomicUsize::new(0));
        let received_cb = Arc::clone(&received);
        let _sub = node.create_subscription::<msg::Empty, _>(
            "tokio_adopt_ct_topic".qos(qos),
            move |_m: msg::Empty| {
                received_cb.fetch_add(1, Ordering::Relaxed);
            },
        )?;
        let publisher = node.create_publisher::<msg::Empty>("tokio_adopt_ct_topic".qos(qos))?;

        let deadline = Instant::now() + Duration::from_secs(10);
        while received.load(Ordering::Relaxed) == 0 && Instant::now() < deadline {
            publisher.publish(msg::Empty::default())?;
            let (exec, _) = executor
                .spin_async(SpinOptions::spin_once().timeout(Duration::from_millis(200)))
                .await;
            executor = exec;
        }

        assert!(
            received.load(Ordering::Relaxed) > 0,
            "no message delivered on an adopted current-thread runtime",
        );
        Ok(())
    }

    /// A blocking `spin()` within a Tokio runtime returns an error that says what to do
    /// instead. This also drops an executor with its own runtime in an async context.
    #[tokio::test(flavor = "multi_thread")]
    async fn tokio_blocking_spin_within_runtime_is_an_error() {
        for mut executor in [
            Context::default().create_tokio_executor_on_current_runtime(),
            Context::default().create_tokio_executor(),
        ] {
            let errors = executor.spin(SpinOptions::default());
            assert_eq!(errors, [RclrsError::BlockingSpinInAsyncContext]);
        }
    }

    /// `only_next_available_work` (spin_once) drains the currently-available work
    /// and returns promptly — it must not be ignored (loop forever) on the Tokio
    /// path. We publish then spin_once until the message is delivered.
    #[test]
    fn tokio_spin_once_processes_available_work() -> Result<(), RclrsError> {
        let mut executor = Context::default().create_tokio_executor();
        let node = executor.create_node(
            format!("test_tokio_spin_once_{}", line!()).start_parameter_services(false),
        )?;
        let qos = QoSProfile::default().reliable().keep_last(10);

        let received = Arc::new(AtomicUsize::new(0));
        let received_cb = Arc::clone(&received);
        let _sub = node.create_subscription::<msg::Empty, _>(
            "tokio_spin_once_topic".qos(qos),
            move |_m: msg::Empty| {
                received_cb.fetch_add(1, Ordering::Relaxed);
            },
        )?;
        let publisher = node.create_publisher::<msg::Empty>("tokio_spin_once_topic".qos(qos))?;

        // Each spin_once waits up to its timeout for work, drains it, and returns;
        // republish to ride out discovery. A wedged/ignored spin_once would never
        // deliver the message and this would time out at the outer deadline.
        let deadline = Instant::now() + Duration::from_secs(10);
        while received.load(Ordering::Relaxed) == 0 && Instant::now() < deadline {
            publisher.publish(msg::Empty::default())?;
            let _ = executor.spin(SpinOptions::spin_once().timeout(Duration::from_millis(200)));
        }

        assert!(
            received.load(Ordering::Relaxed) > 0,
            "spin_once never delivered the message (only_next_available_work ignored?)",
        );
        Ok(())
    }

    /// Regression for strict quiescence: once `spin()` returns, no callback may
    /// still be running. The callback signals the moment it starts (resolving the
    /// until-promise, so spinning is asked to stop *while it runs*) and then
    /// blocks for 400ms. `spin()` must not return until it has finished — proven
    /// by `completed` being set and by the elapsed time exceeding the callback's
    /// duration. Using the start-signal (rather than a fixed sleep) makes the
    /// test robust to discovery/delivery latency.
    #[test]
    fn tokio_spin_waits_for_in_flight_callback() -> Result<(), RclrsError> {
        use futures::channel::oneshot;
        use std::sync::Mutex;

        let mut executor = Context::default().create_tokio_executor();
        let node = executor.create_node(
            format!("test_tokio_quiescence_{}", line!()).start_parameter_services(false),
        )?;
        let qos = QoSProfile::default().reliable().keep_last(10);

        let count = Arc::new(AtomicUsize::new(0));
        let completed = Arc::new(AtomicBool::new(false));
        // The long blocking body runs only once "armed", so discovery stays fast.
        let armed = Arc::new(AtomicBool::new(false));
        // Sender the callback uses to announce that it has started running.
        let start_tx = Arc::new(Mutex::new(None::<oneshot::Sender<()>>));

        let (count_cb, completed_cb, armed_cb, tx_cb) = (
            Arc::clone(&count),
            Arc::clone(&completed),
            Arc::clone(&armed),
            Arc::clone(&start_tx),
        );
        let _sub = node.create_subscription::<msg::Empty, _>(
            "tokio_quiescence_topic".qos(qos),
            move |_m: msg::Empty| {
                count_cb.fetch_add(1, Ordering::Relaxed);
                if armed_cb.swap(false, Ordering::AcqRel) {
                    if let Some(tx) = tx_cb.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                    std::thread::sleep(Duration::from_millis(400));
                    completed_cb.store(true, Ordering::Release);
                }
            },
        )?;
        let publisher = node.create_publisher::<msg::Empty>("tokio_quiescence_topic".qos(qos))?;

        // Discovery: spin_once (fast callback) until a message lands.
        let deadline = Instant::now() + Duration::from_secs(10);
        while count.load(Ordering::Relaxed) == 0 && Instant::now() < deadline {
            publisher.publish(msg::Empty::default())?;
            let _ = executor.spin(SpinOptions::spin_once().timeout(Duration::from_millis(200)));
        }
        assert!(
            count.load(Ordering::Relaxed) > 0,
            "discovery never delivered"
        );

        // Arm, then spin until the callback *starts* (the promise resolves from
        // inside it). spin() waits for the message and the callback to begin, so
        // there is no fixed-window race; the 10s timeout is just a safety net.
        let (tx, rx) = oneshot::channel();
        *start_tx.lock().unwrap() = Some(tx);
        armed.store(true, Ordering::Release);
        let halt_on_start = executor.commands().run(async move {
            let _ = rx.await;
        });

        publisher.publish(msg::Empty::default())?;
        let start = Instant::now();
        executor.spin(
            SpinOptions::default()
                .until_promise_resolved(halt_on_start)
                .timeout(Duration::from_secs(10)),
        );
        let elapsed = start.elapsed();

        assert!(
            completed.load(Ordering::Acquire),
            "spin() returned while a callback was still running (quiescence violated)",
        );
        assert!(
            elapsed >= Duration::from_millis(350),
            "spin() returned after {elapsed:?}, before the in-flight callback finished",
        );
        Ok(())
    }

    /// Regression for notification combining / no message loss: a burst of messages
    /// published while the executor is NOT spinning must all be delivered once it
    /// resumes (the per-entity `pending` accumulator preserves the count), and the
    /// entity must not wedge.
    #[test]
    fn tokio_burst_while_paused_is_delivered() -> Result<(), RclrsError> {
        const BURST: usize = 20;

        let mut executor = Context::default().create_tokio_executor();
        let node = executor
            .create_node(format!("test_tokio_burst_{}", line!()).start_parameter_services(false))?;
        let qos = QoSProfile::default().reliable().keep_last(100);

        let received = Arc::new(AtomicUsize::new(0));
        let received_cb = Arc::clone(&received);
        let _sub = node.create_subscription::<msg::Empty, _>(
            "tokio_burst_topic".qos(qos),
            move |_m: msg::Empty| {
                received_cb.fetch_add(1, Ordering::Relaxed);
            },
        )?;
        let publisher = node.create_publisher::<msg::Empty>("tokio_burst_topic".qos(qos))?;

        // Discovery: get one message through so pub/sub are matched.
        let deadline = Instant::now() + Duration::from_secs(10);
        while received.load(Ordering::Relaxed) == 0 && Instant::now() < deadline {
            publisher.publish(msg::Empty::default())?;
            let _ = executor.spin(SpinOptions::spin_once().timeout(Duration::from_millis(200)));
        }
        let baseline = received.load(Ordering::Relaxed);

        // Burst while NOT spinning: these fire push callbacks that combine into a
        // single queued `Ready` whose accumulated count is BURST.
        for _ in 0..BURST {
            publisher.publish(msg::Empty::default())?;
        }
        std::thread::sleep(Duration::from_millis(300));

        // Resume: a wedged entity or lost count would leave us short.
        let target = baseline + BURST;
        let deadline = Instant::now() + Duration::from_secs(10);
        while received.load(Ordering::Relaxed) < target && Instant::now() < deadline {
            let _ = executor.spin(SpinOptions::spin_once().timeout(Duration::from_millis(200)));
        }

        assert!(
            received.load(Ordering::Relaxed) >= target,
            "only {} of {} messages delivered after a paused burst (combining lost work or wedged)",
            received.load(Ordering::Relaxed),
            target,
        );
        Ok(())
    }

    /// A panic of a callback comes out of `spin()`. Afterwards the executor can spin
    /// again, and the callback that panicked is still there.
    #[test]
    fn tokio_panic_continues_out_of_spin() -> Result<(), RclrsError> {
        let mut executor = Context::default().create_tokio_executor();
        let node = executor
            .create_node(format!("test_tokio_panic_{}", line!()).start_parameter_services(false))?;

        let calls = Arc::new(AtomicUsize::new(0));
        let calls_cb = Arc::clone(&calls);
        let _timer = node.create_timer_repeating(Duration::from_millis(1), move || {
            if calls_cb.fetch_add(1, Ordering::Relaxed) == 0 {
                panic!("expected panic of this test");
            }
        })?;

        let options = || SpinOptions::new().timeout(Duration::from_millis(200));
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            executor.spin(options());
        }))
        .unwrap_err();
        assert_eq!(
            panic.downcast_ref::<&str>(),
            Some(&"expected panic of this test"),
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);

        executor.spin(options());
        assert!(calls.load(Ordering::Relaxed) > 1);
        Ok(())
    }

    /// The payload of a worker may be half updated after a panic, so the worker does not
    /// run again, and `spin()` says so until it is gone.
    #[test]
    fn tokio_panic_poisons_worker() -> Result<(), RclrsError> {
        let mut executor = Context::default().create_tokio_executor();
        let node = executor.create_node(
            format!("test_tokio_poison_{}", line!()).start_parameter_services(false),
        )?;
        let worker = node.create_worker(0_usize);
        let timer =
            worker.create_timer_repeating(Duration::from_millis(1), |calls: &mut usize| {
                *calls += 1;
                assert_eq!(*calls, 0, "expected panic of this test");
            })?;

        let options = || SpinOptions::new().timeout(Duration::from_millis(100));
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            executor.spin(options());
        }))
        .unwrap_err();

        assert_eq!(executor.spin(options()), [RclrsError::WorkerPoisoned]);

        drop(timer);
        drop(worker);
        let deadline = Instant::now() + Duration::from_secs(5);
        while executor.spin(options()) == [RclrsError::WorkerPoisoned] {
            assert!(Instant::now() < deadline, "the worker is still poisoned");
        }
        Ok(())
    }

    /// End-to-end: a node-scoped subscription receives messages via the
    /// event-driven path (push callback -> mailbox -> worker task -> callback).
    #[test]
    fn tokio_events_pubsub() -> Result<(), RclrsError> {
        let mut executor = Context::default().create_tokio_executor();
        let node = executor.create_node(
            format!("test_tokio_events_pubsub_{}", line!()).start_parameter_services(false),
        )?;
        let qos = QoSProfile::default().reliable().keep_last(10);

        let publisher = node.create_publisher::<msg::Empty>("tokio_events_topic".qos(qos))?;
        let received = Arc::new(AtomicUsize::new(0));
        let received_cb = Arc::clone(&received);
        let _sub = node.create_subscription::<msg::Empty, _>(
            "tokio_events_topic".qos(qos),
            move |_: msg::Empty| {
                received_cb.fetch_add(1, Ordering::Relaxed);
            },
        )?;

        let deadline = Instant::now() + Duration::from_secs(10);
        while received.load(Ordering::Relaxed) == 0 && Instant::now() < deadline {
            publisher.publish(msg::Empty::default())?;
            executor.spin(SpinOptions::new().timeout(Duration::from_millis(50)));
            std::thread::sleep(Duration::from_millis(20));
        }

        assert!(
            received.load(Ordering::Relaxed) > 0,
            "subscription callback never ran via the event-driven path"
        );
        Ok(())
    }

    /// Callbacks must NOT run before spinning (deferred-execution guarantee that
    /// the spin gate provides).
    #[test]
    fn tokio_events_no_callbacks_before_spin() -> Result<(), RclrsError> {
        let mut executor = Context::default().create_tokio_executor();
        let node = executor.create_node(
            format!("test_tokio_no_early_{}", line!()).start_parameter_services(false),
        )?;
        let qos = QoSProfile::default().reliable().keep_last(10);

        let publisher = node.create_publisher::<msg::Empty>("tokio_no_early_topic".qos(qos))?;
        let received = Arc::new(AtomicUsize::new(0));
        let received_cb = Arc::clone(&received);
        let _sub = node.create_subscription::<msg::Empty, _>(
            "tokio_no_early_topic".qos(qos),
            move |_: msg::Empty| {
                received_cb.fetch_add(1, Ordering::Relaxed);
            },
        )?;

        // Publish and wait WITHOUT spinning; the callback must not run.
        for _ in 0..5 {
            publisher.publish(msg::Empty::default())?;
        }
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(
            received.load(Ordering::Relaxed),
            0,
            "callback ran before the executor was spun"
        );

        // Now spin and confirm the buffered messages are delivered.
        let deadline = Instant::now() + Duration::from_secs(10);
        while received.load(Ordering::Relaxed) == 0 && Instant::now() < deadline {
            publisher.publish(msg::Empty::default())?;
            executor.spin(SpinOptions::new().timeout(Duration::from_millis(50)));
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            received.load(Ordering::Relaxed) > 0,
            "callback never ran while spinning"
        );
        Ok(())
    }

    /// A dropped subscription must stop firing callbacks (its entity is pruned).
    #[test]
    fn tokio_events_dropped_subscription_stops() -> Result<(), RclrsError> {
        let mut executor = Context::default().create_tokio_executor();
        let node = executor
            .create_node(format!("test_tokio_drop_{}", line!()).start_parameter_services(false))?;
        let qos = QoSProfile::default().reliable().keep_last(10);

        let publisher = node.create_publisher::<msg::Empty>("tokio_drop_topic".qos(qos))?;
        let count = Arc::new(AtomicUsize::new(0));
        let count_cb = Arc::clone(&count);
        let sub = node.create_subscription::<msg::Empty, _>(
            "tokio_drop_topic".qos(qos),
            move |_: msg::Empty| {
                count_cb.fetch_add(1, Ordering::Relaxed);
            },
        )?;

        // Confirm the subscription is delivering.
        let deadline = Instant::now() + Duration::from_secs(10);
        while count.load(Ordering::Relaxed) == 0 && Instant::now() < deadline {
            publisher.publish(msg::Empty::default())?;
            executor.spin(SpinOptions::new().timeout(Duration::from_millis(50)));
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            count.load(Ordering::Relaxed) > 0,
            "subscription never delivered"
        );

        // Drop it, then keep publishing + spinning: the callback must not fire again.
        drop(sub);
        let after_drop = count.load(Ordering::Relaxed);
        for _ in 0..10 {
            publisher.publish(msg::Empty::default())?;
            executor.spin(SpinOptions::new().timeout(Duration::from_millis(50)));
        }
        assert_eq!(
            count.load(Ordering::Relaxed),
            after_drop,
            "callback fired after the subscription was dropped"
        );
        Ok(())
    }

    /// End-to-end service round-trip driven entirely by the event-driven executor.
    #[test]
    fn tokio_events_service_roundtrip() -> Result<(), RclrsError> {
        let mut executor = Context::default().create_tokio_executor();
        let node = executor.create_node(
            format!("test_tokio_events_service_{}", line!()).start_parameter_services(false),
        )?;

        let _service = node.create_service::<test_msgs::srv::Empty, _>(
            "tokio_events_service",
            |_request: test_msgs::srv::Empty_Request| test_msgs::srv::Empty_Response::default(),
        )?;
        let client = node.create_client::<test_msgs::srv::Empty>("tokio_events_service")?;

        let deadline = Instant::now() + Duration::from_secs(10);
        while !client.service_is_ready()? {
            assert!(Instant::now() < deadline, "service never became ready");
            std::thread::sleep(Duration::from_millis(20));
        }

        let response: Promise<test_msgs::srv::Empty_Response> =
            client.call(test_msgs::srv::Empty_Request::default())?;
        let (mut response, notice) = executor.commands().create_notice(response);
        executor.spin(
            SpinOptions::new()
                .until_promise_resolved(notice)
                .timeout(Duration::from_secs(5)),
        );

        assert!(
            response.try_recv().ok().flatten().is_some(),
            "client never received the service response via the event-driven path"
        );
        Ok(())
    }

    /// Timers fire on the event-driven executor.
    #[test]
    fn tokio_events_timer_fires() -> Result<(), RclrsError> {
        let mut executor = Context::default().create_tokio_executor();
        let node = executor.create_node(
            format!("test_tokio_events_timer_{}", line!()).start_parameter_services(false),
        )?;

        let count = Arc::new(AtomicUsize::new(0));
        let count_cb = Arc::clone(&count);
        let _timer = node.create_timer_repeating(Duration::from_millis(10), move || {
            count_cb.fetch_add(1, Ordering::Relaxed);
        })?;

        executor.spin(SpinOptions::new().timeout(Duration::from_millis(300)));

        let fired = count.load(Ordering::Relaxed);
        assert!(
            fired >= 3,
            "timer fired only {fired} times in ~300ms (expected several)"
        );
        Ok(())
    }

    /// Worker-scoped subscription + `listen_until` activity listener on the
    /// event-driven executor.
    #[test]
    fn tokio_events_worker() -> Result<(), RclrsError> {
        let mut executor = Context::default().create_tokio_executor();
        let node = executor.create_node(
            format!("test_tokio_worker_{}", line!()).start_parameter_services(false),
        )?;

        let worker = node.create_worker::<usize>(0);
        let _sub = worker.create_subscription(
            "tokio_worker_topic",
            |payload: &mut usize, _msg: msg::Empty| {
                *payload += 1;
            },
        )?;
        let promise = worker.listen_until(|payload: &mut usize| (*payload > 0).then_some(*payload));

        let publisher = node.create_publisher::<msg::Empty>("tokio_worker_topic")?;
        let stop = Arc::new(AtomicBool::new(false));
        let stop_pub = Arc::clone(&stop);
        let pub_thread = std::thread::spawn(move || {
            while !stop_pub.load(Ordering::Acquire) {
                let _ = publisher.publish(msg::Empty::default());
                std::thread::sleep(Duration::from_millis(10));
            }
        });

        let (mut promise, notice) = executor.commands().create_notice(promise);
        executor.spin(
            SpinOptions::new()
                .until_promise_resolved(notice)
                .timeout(Duration::from_secs(5)),
        );
        stop.store(true, Ordering::Release);
        pub_thread.join().unwrap();

        assert!(
            promise.try_recv().ok().flatten().is_some(),
            "worker subscription / activity listener never fired on the event-driven executor"
        );
        Ok(())
    }

    /// A node with parameter services enabled drives cleanly on the executor.
    #[test]
    fn tokio_events_node_with_parameter_services() -> Result<(), RclrsError> {
        let mut executor = Context::default().create_tokio_executor();
        let _node = executor.create_node(&format!("test_tokio_paramsvc_{}", line!()))?;
        let errors = executor.spin(SpinOptions::new().timeout(Duration::from_millis(200)));
        // A bare-timeout spin reports a `Timeout` error (matching the basic
        // executor); assert nothing *other* than that was produced.
        assert!(
            errors.iter().all(|e| matches!(
                e,
                RclrsError::RclError {
                    code: RclReturnCode::Timeout,
                    ..
                }
            )),
            "spinning a node with parameter services produced unexpected errors: {errors:?}"
        );
        Ok(())
    }

    /// Async tasks run on the Tokio runtime (would panic on the basic executor).
    #[test]
    fn tokio_async_task_runs() {
        let mut executor = Context::default().create_tokio_executor();
        let _node = executor
            .create_node(&format!("test_tokio_async_task_{}", line!()))
            .unwrap();

        let done = Arc::new(AtomicBool::new(false));
        let done_clone = Arc::clone(&done);

        let promise = executor.commands().run(async move {
            tokio::time::sleep(Duration::from_millis(1)).await;
            done_clone.store(true, Ordering::Release);
        });

        let (_, notice) = executor.commands().create_notice(promise);
        executor
            .spin(
                SpinOptions::new()
                    .until_promise_resolved(notice)
                    .timeout(Duration::from_secs(5)),
            )
            .first_error()
            .unwrap();

        assert!(done.load(Ordering::Acquire));
    }

    /// A 1 kHz timer should fire close to its ideal rate with the shared scheduler.
    #[test]
    fn tokio_high_rate_timer() -> Result<(), RclrsError> {
        let mut executor = Context::default().create_tokio_executor();
        let node = executor.create_node(
            format!("test_tokio_high_rate_{}", line!()).start_parameter_services(false),
        )?;

        let count = Arc::new(AtomicUsize::new(0));
        let count_cb = Arc::clone(&count);
        let _timer = node.create_timer_repeating(Duration::from_millis(1), move || {
            count_cb.fetch_add(1, Ordering::Relaxed);
        })?;

        executor.spin(SpinOptions::new().timeout(Duration::from_secs(1)));

        let fired = count.load(Ordering::Relaxed);
        assert!(
            fired >= 800,
            "1 kHz timer fired only {fired} times in ~1s (expected >= 800)"
        );
        Ok(())
    }

    /// Several timers at different rates each fire from one shared scheduler.
    #[test]
    fn tokio_multi_rate_timers() -> Result<(), RclrsError> {
        let mut executor = Context::default().create_tokio_executor();
        let node = executor.create_node(
            format!("test_tokio_multi_rate_{}", line!()).start_parameter_services(false),
        )?;

        let fast = Arc::new(AtomicUsize::new(0));
        let slow = Arc::new(AtomicUsize::new(0));
        let fast_cb = Arc::clone(&fast);
        let slow_cb = Arc::clone(&slow);

        let _t1 = node.create_timer_repeating(Duration::from_millis(5), move || {
            fast_cb.fetch_add(1, Ordering::Relaxed);
        })?;
        let _t2 = node.create_timer_repeating(Duration::from_millis(20), move || {
            slow_cb.fetch_add(1, Ordering::Relaxed);
        })?;

        executor.spin(SpinOptions::new().timeout(Duration::from_millis(500)));

        let fast_fired = fast.load(Ordering::Relaxed);
        let slow_fired = slow.load(Ordering::Relaxed);
        assert!(
            fast_fired >= 60,
            "fast timer fired only {fast_fired} times in ~500ms (expected ~100)"
        );
        assert!(
            slow_fired >= 15,
            "slow timer fired only {slow_fired} times in ~500ms (expected ~25)"
        );
        assert!(
            fast_fired > slow_fired * 2,
            "fast timer ({fast_fired}) did not outpace slow ({slow_fired})"
        );
        Ok(())
    }

    /// Cancelled timers stop firing.
    #[test]
    fn tokio_timer_cancel_stops() -> Result<(), RclrsError> {
        let mut executor = Context::default().create_tokio_executor();
        let node = executor.create_node(
            format!("test_tokio_timer_cancel_{}", line!()).start_parameter_services(false),
        )?;

        let count = Arc::new(AtomicUsize::new(0));
        let count_cb = Arc::clone(&count);
        let timer = node.create_timer_repeating(Duration::from_millis(5), move || {
            count_cb.fetch_add(1, Ordering::Relaxed);
        })?;

        executor.spin(SpinOptions::new().timeout(Duration::from_millis(100)));
        assert!(
            count.load(Ordering::Relaxed) > 0,
            "timer never fired before cancel"
        );

        timer.cancel()?;
        let after_cancel = count.load(Ordering::Relaxed);
        executor.spin(SpinOptions::new().timeout(Duration::from_millis(100)));
        assert_eq!(
            count.load(Ordering::Relaxed),
            after_cancel,
            "timer kept firing after cancel"
        );
        Ok(())
    }

    /// A slow callback causes dropped ticks, not unbounded pending growth.
    #[test]
    fn tokio_slow_timer_callback_drops_ticks() -> Result<(), RclrsError> {
        let mut executor = Context::default().create_tokio_executor();
        let node = executor.create_node(
            format!("test_tokio_slow_timer_{}", line!()).start_parameter_services(false),
        )?;

        let count = Arc::new(AtomicUsize::new(0));
        let count_cb = Arc::clone(&count);
        let _timer = node.create_timer_repeating(Duration::from_millis(1), move || {
            count_cb.fetch_add(1, Ordering::Relaxed);
            std::thread::sleep(Duration::from_millis(10));
        })?;

        executor.spin(SpinOptions::new().timeout(Duration::from_millis(200)));

        let fired = count.load(Ordering::Relaxed);
        assert!(
            fired < 150,
            "slow callback allowed {fired} fires in 200ms (pending burst?)"
        );
        assert!(fired >= 5, "timer never fired at all ({fired})");
        Ok(())
    }

    /// Steady- and system-clock timers both fire on the shared scheduler.
    #[test]
    fn tokio_timer_steady_and_system_clocks() -> Result<(), RclrsError> {
        use crate::IntoTimerOptions;

        let mut executor = Context::default().create_tokio_executor();
        let node = executor.create_node(
            format!("test_tokio_timer_clocks_{}", line!()).start_parameter_services(false),
        )?;

        let steady_count = Arc::new(AtomicUsize::new(0));
        let system_count = Arc::new(AtomicUsize::new(0));
        let steady_cb = Arc::clone(&steady_count);
        let system_cb = Arc::clone(&system_count);

        let _steady =
            node.create_timer_repeating(Duration::from_millis(10).steady_time(), move || {
                steady_cb.fetch_add(1, Ordering::Relaxed);
            })?;
        let _system =
            node.create_timer_repeating(Duration::from_millis(10).system_time(), move || {
                system_cb.fetch_add(1, Ordering::Relaxed);
            })?;

        executor.spin(SpinOptions::new().timeout(Duration::from_millis(200)));

        assert!(
            steady_count.load(Ordering::Relaxed) >= 5,
            "steady-clock timer did not fire"
        );
        assert!(
            system_count.load(Ordering::Relaxed) >= 5,
            "system-clock timer did not fire"
        );
        Ok(())
    }

    /// A cancelled timer fires again after reset().
    #[test]
    fn tokio_timer_reset_after_cancel() -> Result<(), RclrsError> {
        let mut executor = Context::default().create_tokio_executor();
        let node = executor.create_node(
            format!("test_tokio_timer_reset_cancel_{}", line!()).start_parameter_services(false),
        )?;

        let count = Arc::new(AtomicUsize::new(0));
        let count_cb = Arc::clone(&count);
        let timer = node.create_timer_repeating(Duration::from_millis(5), move || {
            count_cb.fetch_add(1, Ordering::Relaxed);
        })?;

        executor.spin(SpinOptions::new().timeout(Duration::from_millis(100)));
        assert!(
            count.load(Ordering::Relaxed) > 0,
            "timer never fired before cancel"
        );

        timer.cancel()?;
        let after_cancel = count.load(Ordering::Relaxed);
        executor.spin(SpinOptions::new().timeout(Duration::from_millis(100)));
        assert_eq!(
            count.load(Ordering::Relaxed),
            after_cancel,
            "timer kept firing after cancel"
        );

        timer.reset()?;
        executor.spin(SpinOptions::new().timeout(Duration::from_millis(100)));
        assert!(
            count.load(Ordering::Relaxed) > after_cancel,
            "timer did not fire again after reset"
        );
        Ok(())
    }

    /// reset() on an active timer keeps it firing without stopping it or
    /// double-scheduling a burst.
    #[test]
    fn tokio_timer_reset_keeps_firing() -> Result<(), RclrsError> {
        let mut executor = Context::default().create_tokio_executor();
        let node = executor.create_node(
            format!("test_tokio_timer_reset_reseed_{}", line!()).start_parameter_services(false),
        )?;

        let count = Arc::new(AtomicUsize::new(0));
        let count_cb = Arc::clone(&count);
        let timer = node.create_timer_repeating(Duration::from_millis(20), move || {
            count_cb.fetch_add(1, Ordering::Relaxed);
        })?;

        executor.spin(SpinOptions::new().timeout(Duration::from_millis(100)));
        let before_reset = count.load(Ordering::Relaxed);
        assert!(before_reset > 0, "timer never fired before reset");

        timer.reset()?;
        executor.spin(SpinOptions::new().timeout(Duration::from_millis(200)));
        let after = count.load(Ordering::Relaxed) - before_reset;
        assert!(
            after >= 4,
            "timer stopped firing after reset ({after} in ~200ms, expected ~10)"
        );
        assert!(
            after <= 20,
            "reset() caused a burst ({after} in ~200ms, expected ~10)"
        );
        Ok(())
    }

    /// Repeating timers stay near their ideal rate over several seconds.
    #[test]
    fn tokio_timer_no_drift() -> Result<(), RclrsError> {
        let mut executor = Context::default().create_tokio_executor();
        let node = executor.create_node(
            format!("test_tokio_timer_no_drift_{}", line!()).start_parameter_services(false),
        )?;

        let count = Arc::new(AtomicUsize::new(0));
        let count_cb = Arc::clone(&count);
        let _timer = node.create_timer_repeating(Duration::from_millis(10), move || {
            count_cb.fetch_add(1, Ordering::Relaxed);
        })?;

        executor.spin(SpinOptions::new().timeout(Duration::from_secs(2)));

        let fired = count.load(Ordering::Relaxed);
        assert!(
            fired >= 160,
            "10 ms timer drifted low: {fired} fires in ~2s (expected ~200)"
        );
        assert!(
            fired <= 240,
            "10 ms timer drifted high: {fired} fires in ~2s (expected ~200)"
        );
        Ok(())
    }
}
