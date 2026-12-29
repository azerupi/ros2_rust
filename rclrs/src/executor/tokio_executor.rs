//! Event-driven executor on top of a Tokio runtime.
//!
//! The middleware tells this executor when something is ready, instead of the executor
//! asking a wait set. The work is spread over [pumps][pump]: Tokio tasks that each own
//! a payload and run the callbacks of their entities one at a time. Every
//! [`Worker`][crate::Worker] is one pump, and so is every entity that belongs directly
//! to a node. Tokio decides which thread runs which pump.
//!
//! An async callback of a subscription finishes before the next message is taken, so the
//! history setting of the subscription applies when it is slow. Async callbacks of services
//! and actions run in a task of their own, so one slow request does not hold up the next.
//!
//! Callbacks only *start* while the executor is spinning, and none is running when spin
//! returns. An async callback that is waiting for something at that moment continues like
//! any other Tokio task, and so does everything that was started with
//! [`ExecutorCommands::run`][crate::ExecutorCommands::run].
//!
//! If a callback panics, no other callback starts, and once the running ones are done
//! the panic continues out of [`Executor::spin`]. An error also ends the spin. The payload
//! of a [`Worker`][crate::Worker] may be half updated after a panic, so like with a poisoned
//! mutex, nobody gets to see it anymore: every spin fails until the worker is dropped.

mod entity;
mod pump;
mod slice;
mod source;
mod spin;
#[cfg(test)]
mod tests;
mod timer_scheduler;

use std::{
    future::Future,
    panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
    sync::{mpsc, Arc},
    thread,
    time::Duration,
};

use futures::{channel::oneshot, future::BoxFuture};
use tokio::runtime::{Handle, Runtime, RuntimeFlavor};

use pump::PumpShared;
use spin::{ExecutorShared, Outcome, Panic};
#[cfg(test)]
pub(crate) use tests::executor_with_threads;
pub(crate) use timer_scheduler::{Alarm, AlarmHandle, AlarmStatus};

use super::Executor;
use crate::{
    log_error, Context, ExecutorChannel, ExecutorRuntime, ExecutorWorkerOptions, PayloadTask,
    RclrsError, SpinConditions, Waitable, WeakActivityListener, WorkerChannel,
};

/// This trait allows [`Context`] to create an executor that is based on Tokio.
pub trait CreateTokioExecutor {
    /// Create an event-driven executor that runs callbacks in parallel, on a Tokio runtime
    /// with one thread for each CPU core.
    fn create_tokio_executor(&self) -> Executor;

    /// Like [`create_tokio_executor`][Self::create_tokio_executor], but with a runtime that
    /// the caller has configured, for example to limit the number of threads. Timers have to
    /// be enabled for it, with `enable_time` or `enable_all`.
    ///
    /// With a current-thread runtime, all callbacks run on the thread that calls
    /// [`Executor::spin`].
    fn create_tokio_executor_with_runtime(&self, runtime: Runtime) -> Executor;

    /// Like [`create_tokio_executor`][Self::create_tokio_executor], but on a runtime that
    /// already exists, so that callbacks share its threads with the rest of a program that
    /// uses Tokio. Inside of `#[tokio::main]` the handle is [`Handle::current`].
    ///
    /// - Timers have to be enabled for this runtime, with `enable_time` or `enable_all`.
    /// - [`Executor::spin`] returns an error in async code, because Tokio does not allow to
    ///   block there. Use [`Executor::spin_async`], or `tokio::task::spawn_blocking`. With
    ///   `panic = "abort"` it aborts instead of returning an error.
    /// - When the executor is dropped, async callbacks that are still waiting for something
    ///   are dropped too. What was started with [`ExecutorCommands::run`][1] continues,
    ///   because the runtime does.
    /// - A current-thread runtime only runs while a thread is blocked on it, which
    ///   [`Executor::spin`] cannot do from the outside. Use [`Executor::spin_async`] there.
    ///   Callbacks must not block on such a runtime, since they share its only thread.
    ///
    /// [1]: crate::ExecutorCommands::run
    fn create_tokio_executor_with_handle(&self, handle: Handle) -> Executor;
}

impl CreateTokioExecutor for Context {
    fn create_tokio_executor(&self) -> Executor {
        self.create_executor(TokioExecutorRuntime::new())
    }

    fn create_tokio_executor_with_runtime(&self, runtime: Runtime) -> Executor {
        self.create_executor(TokioExecutorRuntime::with_runtime(runtime))
    }

    fn create_tokio_executor_with_handle(&self, handle: Handle) -> Executor {
        self.create_executor(TokioExecutorRuntime::with_handle(handle))
    }
}

/// The runtime of the Tokio executor. Create one with [`CreateTokioExecutor`].
pub struct TokioExecutorRuntime {
    /// `None` if the runtime belongs to somebody else, or while `spin_async` lends it to a
    /// thread.
    runtime: Option<Runtime>,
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
            runtime: Some(runtime),
        }
    }

    fn with_handle(handle: Handle) -> Self {
        Self {
            shared: ExecutorShared::new(handle),
            runtime: None,
        }
    }

    /// Whether Tokio allows the current thread to block on a future.
    fn can_block(&self) -> bool {
        if Handle::try_current().is_err() {
            return true;
        }

        // Tokio can only be asked by trying, and it panics if the answer is no. If that aborts
        // the process, leave it to the spin itself. The message of Tokio says what is wrong.
        if cfg!(panic = "abort") {
            return true;
        }

        // A current runtime alone does not rule it out. There also is one in
        // `spawn_blocking`, for example.
        let block = AssertUnwindSafe(|| self.shared.handle().block_on(async {}));

        catch_unwind(block).is_ok()
    }

    /// Whether anything runs the tasks of the runtime. This waits until `limit` for it.
    fn is_driven(&self, limit: Duration) -> bool {
        let (sender, receiver) = mpsc::channel();
        self.shared.handle().spawn(async move {
            let _ = sender.send(());
        });

        receiver.recv_timeout(limit).is_ok()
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

        let flavor = self.shared.handle().runtime_flavor();
        let needs_other_thread = self.runtime.is_none() && flavor == RuntimeFlavor::CurrentThread;
        if needs_other_thread && !self.is_driven(Duration::from_secs(1)) {
            log_error!(
                "rclrs.executor.tokio_executor",
                "This executor uses a current-thread runtime that is not running, and spin \
                cannot run it. No callback will run and no timeout will fire until another \
                thread blocks on that runtime. Use `spin_async` inside its `block_on` instead.",
            );
        }

        let spin = Arc::clone(&self.shared).spin(conditions);

        let outcome = match &self.runtime {
            // Unlike the handle, this also runs a current-thread runtime.
            Some(runtime) => runtime.block_on(spin),
            None => self.shared.handle().block_on(spin),
        };

        outcome.into_errors()
    }

    fn spin_async(
        mut self: Box<Self>,
        conditions: SpinConditions,
    ) -> BoxFuture<'static, (Box<dyn ExecutorRuntime>, Vec<RclrsError>)> {
        Box::pin(async move {
            let spin = Arc::clone(&self.shared).spin(conditions);
            let is_current_thread = |runtime: &mut Runtime| {
                runtime.handle().runtime_flavor() == RuntimeFlavor::CurrentThread
            };

            if let Some(runtime) = self.runtime.take_if(is_current_thread) {
                let (runtime, result) = spin_on_new_thread(runtime, spin).await;
                self.runtime = Some(runtime);
                let errors = result
                    .unwrap_or_else(|panic| resume_unwind(panic))
                    .into_errors();

                return (self as Box<dyn ExecutorRuntime>, errors);
            }

            // This future may run on another runtime, or on none.
            let errors = match self.shared.handle().spawn(spin).await {
                Ok(outcome) => outcome.into_errors(),
                Err(err) => match err.try_into_panic() {
                    Ok(panic) => resume_unwind(panic),
                    // Somebody shut down the runtime.
                    Err(_) => Vec::new(),
                },
            };

            (self as Box<dyn ExecutorRuntime>, errors)
        })
    }
}

/// Run a current-thread runtime, which only makes progress while a thread is blocked on it.
/// If nobody waits for the result anymore, the runtime is dropped on the new thread, because
/// that is not allowed in async code.
async fn spin_on_new_thread(
    runtime: Runtime,
    spin: impl Future<Output = Outcome> + Send + 'static,
) -> (Runtime, Result<Outcome, Panic>) {
    let (sender, receiver) = oneshot::channel();
    thread::spawn(move || {
        let result = catch_unwind(AssertUnwindSafe(|| runtime.block_on(spin)));
        let _ = sender.send((runtime, result));
    });

    receiver.await.expect("the thread always sends a result")
}

impl Drop for TokioExecutorRuntime {
    fn drop(&mut self) {
        self.shared.shutdown();
        self.shared.timers.shutdown();

        if let Some(runtime) = self.runtime.take() {
            if Handle::try_current().is_ok() {
                // Tokio does not allow to wait for a runtime in an async context.
                runtime.shutdown_background();
            }
        }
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
/// of its own, so its callback can wait for something that another one receives.
struct TokioNodeChannel {
    /// For everything that is not an entity.
    base: Arc<PumpShared>,
}

impl WorkerChannel for TokioNodeChannel {
    fn add_async_task(&self, f: BoxFuture<'static, ()>) {
        self.base.executor().spawn(f);
    }

    fn add_to_wait_set(&self, new_entity: Waitable) {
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
