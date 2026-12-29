//! What all pumps of one executor share: whether they may run callbacks right now,
//! how many are inside one, and what went wrong while they did.
//!
//! A pump counts itself as active *before* it reads the [`Phase`], and the
//! controller changes the phase *before* it reads the count. The phase is behind a
//! lock, so one of them always sees the other. That is what guarantees that no
//! callback runs once a spin has returned.

use std::{
    any::Any,
    collections::HashMap,
    future::Future,
    panic::AssertUnwindSafe,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex, MutexGuard, Weak,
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

use super::{pump::PumpShared, timer_scheduler::TimerScheduler};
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

    /// Set by a pump that has work while the phase is [`Phase::Armed`].
    work_available: AtomicBool,

    /// Whether anything ran during the current pass.
    pass_did_work: AtomicBool,

    pumps: Mutex<PumpList>,

    /// How many workers have a payload that a panic may have left half updated.
    poisoned_workers: AtomicUsize,

    /// Drives everything that has no callback in the middleware.
    pub(super) timers: TimerScheduler,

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
            work_available: AtomicBool::new(false),
            pass_did_work: AtomicBool::new(false),
            pumps: Mutex::default(),
            poisoned_workers: AtomicUsize::new(0),
            timers: TimerScheduler::new(),
            outcome: Mutex::default(),
            failed: AtomicBool::new(false),
        })
    }

    /// Run the executor until the conditions say to stop, and wait until no callback
    /// is running anymore.
    pub(super) async fn spin(self: Arc<Self>, conditions: SpinConditions) -> Outcome {
        if self.poisoned_workers.load(Ordering::Acquire) > 0 {
            let mut outcome = self.take_outcome();
            outcome.errors.push(RclrsError::WorkerPoisoned);

            return outcome;
        }

        let only_one_pass = conditions.options.only_next_available_work;
        let no_time = conditions.options.timeout == Some(Duration::ZERO);
        let mut stop = StopConditions::new(conditions);

        let reason = if let Some(reason) = self.check(&stop, None) {
            // Something failed since the last spin, or the context is shut down.
            reason
        } else if only_one_pass {
            self.spin_once(&mut stop).await
        } else if no_time {
            // Opening the gate for no time at all would run nothing. Run what is
            // ready instead, like a wait set with a zero timeout does.
            self.run_pass(&mut stop)
                .await
                .unwrap_or(StopReason::Timeout)
        } else {
            self.open(Phase::Running);
            self.wait_until_stopped(&mut stop).await
        };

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

    /// Wait until some work is available and then run it.
    async fn spin_once(&self, stop: &mut StopConditions) -> StopReason {
        loop {
            if let Some(reason) = self.run_pass(stop).await {
                return reason;
            }

            if self.pass_did_work.load(Ordering::Acquire) {
                return StopReason::Finished;
            }

            // Nothing was ready. Wait for the first pump that receives something.
            self.work_available.store(false, Ordering::Release);
            self.set_phase(Phase::Armed);
            while !self.work_available.load(Ordering::Acquire) {
                if let Some(reason) = self.check(stop, stop.deadline) {
                    return reason;
                }

                self.next_change(stop, stop.deadline).await;
            }
        }
    }

    /// Let every pump run the work that is queued right now, but nothing that arrives
    /// later, so that this ends even if messages arrive faster than they are handled.
    /// Returns a reason if the spin should stop, also if that ended the pass early. A
    /// timeout does not interrupt a pass.
    async fn run_pass(&self, stop: &mut StopConditions) -> Option<StopReason> {
        let pass = Arc::new(Pass::default());
        self.pass_did_work.store(false, Ordering::Release);

        {
            // This lock keeps a pump that is created meanwhile out of this pass.
            let mut pumps = self.pumps.lock().unwrap();
            pumps.last_pass += 1;
            let id = pumps.last_pass;
            pass.remaining.store(1, Ordering::Release);

            for pump in pumps.pumps.values().filter_map(Weak::upgrade) {
                pass.remaining.fetch_add(1, Ordering::AcqRel);
                pump.join_pass(PassTicket {
                    id,
                    pass: Arc::clone(&pass),
                });
            }

            pass.remaining.fetch_sub(1, Ordering::AcqRel);
            self.open(Phase::Pass(id));
        }

        loop {
            let is_complete = pass.remaining.load(Ordering::Acquire) == 0;
            let reason = self.check(stop, None);
            if is_complete || reason.is_some() {
                return reason;
            }

            self.next_change(stop, None).await;
        }
    }

    async fn wait_until_stopped(&self, stop: &mut StopConditions) -> StopReason {
        loop {
            if let Some(reason) = self.check(stop, stop.deadline) {
                return reason;
            }

            self.next_change(stop, stop.deadline).await;
        }
    }

    /// Whether the spin should stop now.
    fn check(&self, stop: &StopConditions, deadline: Option<Instant>) -> Option<StopReason> {
        if stop.promise_resolved
            || *self.phase.borrow() == Phase::Shutdown
            || stop.halt_spinning.load(Ordering::Acquire)
            || self.failed.load(Ordering::Acquire)
            || !stop.context.ok()
        {
            return Some(StopReason::Finished);
        }

        deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
            .then_some(StopReason::Timeout)
    }

    /// Wait for anything that could change the result of [`check`][Self::check].
    async fn next_change(&self, stop: &mut StopConditions, deadline: Option<Instant>) {
        let mut wait = CONTEXT_POLL;
        if let Some(deadline) = deadline {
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

    /// Change the phase. A shutdown is final.
    fn set_phase(&self, new: Phase) {
        self.phase.send_if_modified(|phase| {
            let change = *phase != Phase::Shutdown && *phase != new;
            if change {
                *phase = new;
            }

            change
        });
    }

    /// Make every pump finish, also the ones that are created from now on.
    pub(super) fn shutdown(&self) {
        let pumps: Vec<_> = {
            let pumps = self.pumps.lock().unwrap();
            self.set_phase(Phase::Shutdown);
            pumps.pumps.values().filter_map(Weak::upgrade).collect()
        };

        for pump in pumps {
            pump.wake_to_finish();
        }

        self.wake();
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

    /// Called by a pump that has work while the phase is [`Phase::Armed`].
    pub(super) fn announce_work(&self) {
        self.work_available.store(true, Ordering::Release);
        self.wake();
    }

    pub(super) fn mark_pass_did_work(&self) {
        self.pass_did_work.store(true, Ordering::Release);
    }

    /// Start tracking a pump. Returns `false` if the executor is shut down.
    pub(super) fn add_pump(&self, pump: &Arc<PumpShared>) -> bool {
        let mut pumps = self.pumps.lock().unwrap();
        pumps.pumps.insert(pump.id(), Arc::downgrade(pump));

        *self.phase.borrow() != Phase::Shutdown
    }

    pub(super) fn remove_pump(&self, id: usize) {
        self.pumps.lock().unwrap().pumps.remove(&id);
    }

    pub(super) fn add_poisoned_worker(&self) {
        self.poisoned_workers.fetch_add(1, Ordering::AcqRel);
    }

    pub(super) fn remove_poisoned_worker(&self) {
        self.poisoned_workers.fetch_sub(1, Ordering::AcqRel);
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
            if let Err(panic) = shared.finish_callback(future).await {
                shared.report_panic(panic);
            }
        });
        self.kick(None);
    }

    /// Wait for the rest of an async callback, but not longer than the executor exists. The
    /// runtime may outlive the executor, and a callback that waits for something from the
    /// executor would then stay there forever.
    pub(super) async fn finish_callback(&self, future: CallbackFuture) -> Result<(), Panic> {
        let mut phase = self.subscribe();
        let shutdown = async {
            // The result locks the phase, so drop it before the future of the callback.
            let _ = phase.wait_for(|phase| *phase == Phase::Shutdown).await;
        };

        tokio::select! {
            result = future => result,
            _ = shutdown => Ok(()),
        }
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
    /// Nothing may run, but a pump that has work announces it.
    Armed,
    /// Everything may run.
    Running,
    /// Pumps that hold the ticket of this pass may run until they reach its marker.
    Pass(u64),
    /// The executor is gone. This never changes again.
    Shutdown,
}

/// All pumps of an executor.
#[derive(Default)]
struct PumpList {
    pumps: HashMap<usize, Weak<PumpShared>>,
    last_pass: u64,
}

/// One round over all pumps.
#[derive(Default)]
struct Pass {
    remaining: AtomicUsize,
}

/// Held by a pump until it is done with a pass. Dropping it reports that, so a pump
/// that disappears cannot keep the controller waiting.
pub(super) struct PassTicket {
    pub(super) id: u64,
    pass: Arc<Pass>,
}

impl PassTicket {
    /// Give up the ticket and wake the controller if it was the last one.
    pub(super) fn finish(self, shared: &ExecutorShared) {
        let pass = Arc::clone(&self.pass);
        drop(self);
        if pass.remaining.load(Ordering::Acquire) == 0 {
            shared.wake();
        }
    }
}

impl Drop for PassTicket {
    fn drop(&mut self) {
        self.pass.remaining.fetch_sub(1, Ordering::AcqRel);
    }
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
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StopReason {
    Finished,
    Timeout,
}

/// The future of a callback that turns a panic into a value.
pub(super) type CallbackFuture = CatchUnwind<AssertUnwindSafe<BoxFuture<'static, ()>>>;

pub(super) fn catch_unwind(future: BoxFuture<'static, ()>) -> CallbackFuture {
    AssertUnwindSafe(future).catch_unwind()
}

/// Poll a future exactly once.
pub(super) async fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    let mut future = Pin::new(future);

    std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}
