//! What all pumps of one executor share: whether they may run callbacks right now,
//! how many are inside one, and what went wrong while they did.
//!
//! A pump counts itself as active *before* it reads the [`Phase`], and the
//! controller changes the phase *before* it reads the count. The phase is behind a
//! lock, so one of them always sees the other. That is what guarantees that no
//! callback runs once a spin has returned.

use std::{
    any::Any,
    future::Future,
    panic::AssertUnwindSafe,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex, MutexGuard,
    },
    task::Poll,
    time::{Duration, Instant},
};

use futures::{
    future::{BoxFuture, CatchUnwind},
    FutureExt,
};
use tokio::{
    runtime::Handle,
    sync::{watch, Notify},
    task,
};

use crate::{log_error, Context, Promise, RclReturnCode, RclrsError, SpinConditions};

/// How often a spin checks for changes that nothing announces, which is only the
/// shutdown of the ROS context.
const CONTEXT_POLL: Duration = Duration::from_millis(100);

/// The payload of a caught panic.
pub(super) type Panic = Box<dyn Any + Send>;

/// State shared by the executor, its channels and all of its pumps.
pub(super) struct ExecutorShared {
    /// Where the pumps and all async callbacks run.
    handle: Handle,

    /// Whether another thread of the runtime could take over a queued task. See
    /// [`kick`][Self::kick].
    has_other_workers: bool,

    phase: watch::Sender<Phase>,

    /// How many pumps and spawned callbacks are running user code right now.
    active: AtomicUsize,

    /// Set while the controller waits for `active` to reach zero.
    closing: AtomicBool,

    /// Wakes the controller of the current spin. There is at most one, and it
    /// checks all of its conditions on every wake, so a surplus wake is harmless.
    wake: Notify,

    /// Set while a spin that should end after some work has not seen any.
    is_waiting_for_work: AtomicBool,

    outcome: Mutex<Outcome>,

    /// Set together with an entry in `outcome`, and ends the spin.
    failed: AtomicBool,
}

impl ExecutorShared {
    pub(super) fn new(handle: Handle) -> Arc<Self> {
        let (phase, _) = watch::channel(Phase::Paused);

        Arc::new(Self {
            has_other_workers: handle.metrics().num_workers() > 1,
            handle,
            phase,
            active: AtomicUsize::new(0),
            closing: AtomicBool::new(false),
            wake: Notify::new(),
            is_waiting_for_work: AtomicBool::new(false),
            outcome: Mutex::default(),
            failed: AtomicBool::new(false),
        })
    }

    /// Run the executor until the conditions say to stop, and wait until no callback
    /// is running anymore.
    pub(super) async fn spin(self: Arc<Self>, conditions: SpinConditions) -> Outcome {
        let mut stop = StopConditions::new(conditions);

        self.is_waiting_for_work
            .store(stop.only_next_available_work, Ordering::Release);
        if stop.context.ok() {
            self.open(Phase::Running);
        }
        let reason = self.wait_until_stopped(&mut stop).await;
        self.quiesce().await;

        let mut outcome = self.take_outcome();
        if reason == StopReason::Timeout {
            outcome.errors.push(RclrsError::RclError {
                code: RclReturnCode::Timeout,
                msg: None,
            });
        }

        outcome
    }

    async fn wait_until_stopped(&self, stop: &mut StopConditions) -> StopReason {
        loop {
            if let Some(reason) = self.check(stop) {
                return reason;
            }

            self.next_change(stop).await;
        }
    }

    /// Whether the spin should stop now.
    fn check(&self, stop: &StopConditions) -> Option<StopReason> {
        let is_work_done =
            stop.only_next_available_work && !self.is_waiting_for_work.load(Ordering::Acquire);
        if is_work_done
            || stop.promise_resolved
            || stop.halt_spinning.load(Ordering::Acquire)
            || self.failed.load(Ordering::Acquire)
            || !stop.context.ok()
        {
            return Some(StopReason::Finished);
        }

        stop.deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
            .then_some(StopReason::Timeout)
    }

    /// Wait for anything that could change the result of [`check`][Self::check].
    async fn next_change(&self, stop: &mut StopConditions) {
        let mut wait = CONTEXT_POLL;
        if let Some(deadline) = stop.deadline {
            wait = wait.min(deadline.saturating_duration_since(Instant::now()));
        }

        let promise = async {
            match &mut stop.promise {
                Some(promise) => {
                    let _ = promise.await;
                }
                None => std::future::pending().await,
            }
        };

        tokio::select! {
            _ = promise => {
                stop.promise = None;
                stop.promise_resolved = true;
            }
            _ = self.wake.notified() => {}
            _ = tokio::time::sleep(wait) => {}
        }
    }

    /// Stop the pumps and wait until none of them is inside a callback.
    async fn quiesce(&self) {
        self.closing.store(true, Ordering::SeqCst);
        self.set_phase(Phase::Paused);
        while self.active.load(Ordering::SeqCst) > 0 {
            self.wake.notified().await;
        }
        self.closing.store(false, Ordering::SeqCst);
    }

    /// Let callbacks start, unless something failed since the last spin.
    fn open(&self, phase: Phase) {
        // The lock orders this with `fail`, which could close the gate just before this.
        let _outcome = self.outcome.lock().unwrap();
        if !self.failed.load(Ordering::Acquire) {
            self.set_phase(phase);
        }
    }

    fn set_phase(&self, new: Phase) {
        self.phase
            .send_if_modified(|phase| std::mem::replace(phase, new) != new);
    }

    /// Wake the controller so that it checks its conditions.
    pub(super) fn wake(&self) {
        self.wake.notify_one();
    }

    pub(super) fn subscribe(&self) -> watch::Receiver<Phase> {
        self.phase.subscribe()
    }

    pub(super) fn handle(&self) -> &Handle {
        &self.handle
    }

    /// Count the caller as running user code until [`leave`][Self::leave].
    pub(super) fn enter(&self) {
        self.active.fetch_add(1, Ordering::SeqCst);
    }

    pub(super) fn leave(&self) {
        let before = self.active.fetch_sub(1, Ordering::SeqCst);
        if before == 1 && self.closing.load(Ordering::SeqCst) {
            self.wake();
        }
    }

    /// Called by a pump that ran something.
    pub(super) fn mark_work(&self) {
        if self.is_waiting_for_work.load(Ordering::Relaxed) {
            self.is_waiting_for_work.store(false, Ordering::Release);
            self.wake();
        }
    }

    /// Report an error, which ends the spin that is running or the next one.
    pub(super) fn report_error(&self, error: RclrsError) {
        {
            let mut outcome = self.outcome.lock().unwrap();
            outcome.errors.push(error);
            self.fail(&outcome);
        }
        self.wake();
    }

    /// Report a panic of a callback. The first one of a spin continues on the thread
    /// that called spin, once no other callback is running.
    pub(super) fn report_panic(&self, panic: Panic) {
        let is_first = {
            let mut outcome = self.outcome.lock().unwrap();
            let is_first = outcome.panic.is_none();
            if is_first {
                outcome.panic = Some(panic);
            }
            self.fail(&outcome);

            is_first
        };
        self.wake();

        if !is_first {
            log_error!(
                "rclrs.executor.tokio_executor",
                "Another callback panicked before the spin could stop. Only the first \
                panic is passed on to the caller of spin.",
            );
        }
    }

    /// End the spin because of what was just added to the outcome. The caller still holds
    /// the lock, or a spin that takes the outcome before this would leave the failure to
    /// the next one.
    fn fail(&self, _outcome: &MutexGuard<'_, Outcome>) {
        self.failed.store(true, Ordering::Release);

        // Close the gate from here, so that nothing else starts until the controller
        // gets to run.
        self.set_phase(Phase::Paused);
    }

    fn take_outcome(&self) -> Outcome {
        let mut outcome = self.outcome.lock().unwrap();
        self.failed.store(false, Ordering::Release);

        std::mem::take(&mut *outcome)
    }

    /// Run the future of an async callback in its own task. The caller has to be
    /// active, which carries over to the first poll of the future.
    pub(super) fn spawn_callback(self: &Arc<Self>, future: BoxFuture<'static, ()>) {
        let active = ActiveGuard::new(self);
        let shared = Arc::clone(self);
        self.handle.spawn(async move {
            let active = active;
            let mut future = catch_unwind(future);
            if let Poll::Ready(result) = poll_once(&mut future).await {
                // Report this while still active, so that the current spin waits for it.
                if let Err(panic) = result {
                    shared.report_panic(panic);
                }

                return;
            }

            drop(active);
            if let Err(panic) = future.await {
                shared.report_panic(panic);
            }
        });
        self.kick(None);
    }

    /// Run a future that does not belong to a callback and may run at any time.
    pub(super) fn spawn(&self, future: BoxFuture<'static, ()>) {
        self.handle.spawn(future);
        self.kick(None);
    }

    /// Make a task that was just woken by the current task available to the other
    /// threads of the runtime.
    ///
    /// Tokio keeps the task that was woken last in a slot that other threads cannot
    /// steal from, because it expects the current task to finish soon. A callback that
    /// calls a service and then blocks until the response arrives would wait forever,
    /// since the service is stuck behind it. Spawning an empty task takes over the slot
    /// and moves the real one to the queue where others find it. A single reusable task
    /// cannot do this: waking it again while it is still queued has no effect.
    ///
    /// `target` is the woken task. There is nothing to do if it woke itself.
    pub(super) fn kick(&self, target: Option<task::Id>) {
        if !self.has_other_workers {
            return;
        }

        if task::try_id().is_some_and(|current| Some(current) != target) {
            self.handle.spawn(std::future::ready(()));
        }
    }
}

/// What the pumps are allowed to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Phase {
    /// Nothing may run.
    Paused,
    /// Everything may run.
    Running,
}

/// Counts as running user code until it is dropped.
struct ActiveGuard(Arc<ExecutorShared>);

impl ActiveGuard {
    fn new(shared: &Arc<ExecutorShared>) -> Self {
        shared.enter();

        Self(Arc::clone(shared))
    }
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.0.leave();
    }
}

/// What a spin leaves behind.
#[derive(Default)]
pub(super) struct Outcome {
    errors: Vec<RclrsError>,
    panic: Option<Panic>,
}

impl Outcome {
    /// Return the errors, or continue the panic of a callback.
    pub(super) fn into_errors(self) -> Vec<RclrsError> {
        if let Some(panic) = self.panic {
            std::panic::resume_unwind(panic);
        }

        self.errors
    }
}

/// When a spin has to end.
struct StopConditions {
    halt_spinning: Arc<AtomicBool>,
    context: Context,
    deadline: Option<Instant>,
    /// Polled only by this spin, so a promise that never resolves leaves nothing
    /// behind and one that resolves late cannot stop a later spin.
    promise: Option<Promise<()>>,
    promise_resolved: bool,
    only_next_available_work: bool,
}

impl StopConditions {
    fn new(conditions: SpinConditions) -> Self {
        let options = conditions.options;

        Self {
            halt_spinning: conditions.halt_spinning,
            context: conditions.context,
            // A timeout that is too large to represent is no timeout.
            deadline: options
                .timeout
                .and_then(|timeout| Instant::now().checked_add(timeout)),
            promise: options.until_promise_resolved,
            promise_resolved: false,
            only_next_available_work: options.only_next_available_work,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StopReason {
    Finished,
    Timeout,
}

/// The future of a callback that turns a panic into a value.
type CallbackFuture = CatchUnwind<AssertUnwindSafe<BoxFuture<'static, ()>>>;

fn catch_unwind(future: BoxFuture<'static, ()>) -> CallbackFuture {
    AssertUnwindSafe(future).catch_unwind()
}

/// Poll a future exactly once.
async fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    let mut future = Pin::new(future);

    std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}
