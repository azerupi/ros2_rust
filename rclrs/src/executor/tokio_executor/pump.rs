//! A pump is a Tokio task that owns a payload and a set of entities, and runs their
//! callbacks one at a time. So the payload of a [`Worker`][crate::Worker] needs no lock.
//!
//! What there is to do comes in through a mailbox. The docs of [`Source`] and its module
//! explain how an entity gets in there.

use std::{
    any::Any,
    future::Future,
    panic::AssertUnwindSafe,
    pin::pin,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex, OnceLock,
    },
    task::{Context, Poll, Waker},
    time::Instant,
};

use futures::future::BoxFuture;
use tokio::{
    sync::{
        mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender},
        watch, Notify,
    },
    task::{self, unconstrained},
};

use super::{
    entity::{Entities, EntityCell, EntityState, RunningEntity},
    slice::{Slice, MAX_SLICE},
    source::{Batch, Source, SourceKind},
    spin::{catch_unwind, poll_once, ExecutorShared, Panic, PassTicket, Phase},
};
use crate::{
    log_error, worker::run_activity_listeners, Execution, PayloadTask, RclPrimitiveKind, Waitable,
    WeakActivityListener,
};

/// How many callbacks one source may run before the others get a turn, and how many a
/// pump may run before it lets other tasks of the runtime run.
pub(super) const MAX_BATCH: usize = 64;

/// The part of a pump that others can access.
pub(super) struct PumpShared {
    id: usize,
    executor: Arc<ExecutorShared>,
    mailbox: UnboundedSender<Message>,
    entities: Mutex<Entities>,
    listeners: Mutex<Vec<WeakActivityListener>>,

    /// The task that runs the pump.
    task: OnceLock<task::Id>,

    /// Wakes a pump that waits for its turn while it holds a message, because it does not
    /// look at its mailbox then.
    finish: Notify,

    /// Whether this counts as a poisoned worker.
    counts_as_poisoned: AtomicBool,

    pass: Mutex<PassState>,
}

impl PumpShared {
    /// Start a pump. With `can_be_poisoned`, a panic of a callback is considered to leave
    /// the payload in an unknown state, and the pump does not run anything afterwards.
    pub(super) fn spawn(
        executor: &Arc<ExecutorShared>,
        payload: Box<dyn Any + Send>,
        can_be_poisoned: bool,
    ) -> Arc<Self> {
        static NEXT_ID: AtomicUsize = AtomicUsize::new(0);

        let (mailbox, receiver) = unbounded_channel();
        let shared = Arc::new(Self {
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            executor: Arc::clone(executor),
            mailbox,
            entities: Mutex::default(),
            listeners: Mutex::default(),
            task: OnceLock::new(),
            finish: Notify::new(),
            counts_as_poisoned: AtomicBool::new(false),
            pass: Mutex::default(),
        });
        if !executor.add_pump(&shared) {
            shared.wake_to_finish();
        }

        let pump = Pump {
            shared: Arc::clone(&shared),
            mailbox: receiver,
            payload,
            phase: executor.subscribe(),
            is_active: false,
            is_in_pass: false,
            can_be_poisoned,
            is_poisoned: false,
            slice: Slice::new(),
        };
        let task = executor.handle().spawn(pump.run());
        let _ = shared.task.set(task.id());

        shared
    }

    pub(super) fn id(&self) -> usize {
        self.id
    }

    pub(super) fn executor(&self) -> &Arc<ExecutorShared> {
        &self.executor
    }

    /// Hand an entity to this pump and connect it to whatever tells that it is ready.
    pub(super) fn add_entity(self: &Arc<Self>, waitable: Waitable) {
        let kind = waitable.kind();
        let alarm = waitable.alarm();
        let retire_hook = waitable.retire_hook();
        let cell = Arc::new(EntityCell {
            id: self.entities.lock().unwrap().next_id(),
            pump: Arc::downgrade(self),
            state: Mutex::new(EntityState::Running),
            on_ready: Mutex::default(),
            sources: OnceLock::new(),
        });

        let sources: Vec<_> = Source::kinds(kind)
            .iter()
            .map(|(ready, kind)| Arc::new(Source::new(*ready, *kind, &cell, self)))
            .collect();

        let registration = {
            let sources = sources.clone();
            waitable.register_on_ready(Box::new(move |ready, count| {
                if let Some(source) = sources.iter().find(|source| source.ready == ready) {
                    source.signal(count.max(1));
                }
            }))
        };

        let on_ready = registration.unwrap_or_else(|err| {
            self.executor.report_error(err);
            None
        });
        let is_connected = on_ready.is_some();

        // The middleware cannot tell when a guard condition is triggered. The ones that wake
        // up a wait set are not needed here. The one that reports changes of the graph would
        // be, but everyone who waits for such a change also checks for it periodically.
        if !is_connected && alarm.is_none() && kind != RclPrimitiveKind::GuardCondition {
            log_error!(
                "rclrs.executor.tokio_executor",
                "The Tokio executor cannot find out when a primitive is ready, so it will \
                never run it",
            );
        }

        *cell.on_ready.lock().unwrap() = on_ready;
        let _ = cell.sources.set(sources.clone());
        *cell.state.lock().unwrap() = EntityState::Idle(waitable);

        if !self.entities.lock().unwrap().insert(&cell) {
            // The pump is gone because the executor is.
            cell.retire();
            return;
        }

        // From here on the entity can disappear at any time.
        let weak_cell = Arc::downgrade(&cell);
        retire_hook.set(Box::new(move || {
            if let Some(cell) = weak_cell.upgrade() {
                cell.retire();
            }
        }));

        if let Some(alarm) = alarm {
            if let Some(source) = sources.iter().find(|s| s.kind == SourceKind::Alarm) {
                self.executor.timers.register(alarm, source);
            }
        }

        if is_connected {
            // These sources start with one credit that nobody has queued yet. It makes
            // the pump look for samples that arrived before the callback was set.
            for source in sources.iter().filter(|s| s.kind != SourceKind::Alarm) {
                source.enqueue();
            }
        }
    }

    /// Announce that no more entities will be added. The pump finishes once it has
    /// none left.
    pub(super) fn seal(&self) {
        let is_finished = {
            let mut entities = self.entities.lock().unwrap();
            entities.is_sealed = true;
            entities.is_finished()
        };

        if is_finished {
            self.wake_to_finish();
        }
    }

    pub(super) fn remove_entity(&self, id: u64) {
        let (cell, is_finished) = {
            let mut entities = self.entities.lock().unwrap();
            (entities.cells.remove(&id), entities.is_finished())
        };
        drop(cell);

        if is_finished {
            self.wake_to_finish();
        }
    }

    fn add_poison(&self) {
        self.executor.add_poisoned_worker();
        self.counts_as_poisoned.store(true, Ordering::SeqCst);

        // Everything may have been dropped just before that.
        if self.entities.lock().unwrap().is_finished() {
            self.remove_poison();
        }
    }

    fn remove_poison(&self) {
        if self.counts_as_poisoned.swap(false, Ordering::SeqCst) {
            self.executor.remove_poisoned_worker();
        }
    }

    /// Make the pump check whether it should finish.
    pub(super) fn wake_to_finish(&self) {
        // Do not leave this to the pump, which may not run before the next spin.
        self.remove_poison();
        let _ = self.mailbox.send(Message::Finish);
        self.finish.notify_one();
    }

    /// Queue a source that has credits.
    pub(super) fn send_source(&self, source: Arc<Source>) {
        let _ = self.mailbox.send(Message::Ready(source));
        self.kick();
    }

    pub(super) fn send_task(&self, task: PayloadTask) {
        let _ = self.mailbox.send(Message::Task(task));
        self.kick();
    }

    fn kick(&self) {
        self.executor.kick(self.task.get().copied());
    }

    pub(super) fn add_listener(&self, listener: WeakActivityListener) {
        self.listeners.lock().unwrap().push(listener);
    }

    /// Take part in a pass. A pump that waits for an async callback does not, because
    /// that callback may need something that only a later spin provides.
    pub(super) fn join_pass(&self, ticket: PassTicket) {
        let id = ticket.id;
        let mut pass = self.pass.lock().unwrap();
        if pass.is_suspended {
            return;
        }

        pass.ticket = Some(ticket);
        let _ = self.mailbox.send(Message::PassEnd(id));
    }

    fn may_run_in_pass(&self, id: u64) -> bool {
        let pass = self.pass.lock().unwrap();

        pass.ticket.as_ref().is_some_and(|ticket| ticket.id == id)
    }

    /// Give back the ticket of a pass, or of any pass if `id` is `None`.
    fn finish_pass(&self, id: Option<u64>) {
        let ticket = {
            let mut pass = self.pass.lock().unwrap();
            pass.ticket
                .take_if(|ticket| id.is_none_or(|id| ticket.id == id))
        };

        if let Some(ticket) = ticket {
            ticket.finish(&self.executor);
        }
    }

    fn set_suspended(&self, is_suspended: bool) {
        self.pass.lock().unwrap().is_suspended = is_suspended;
        if is_suspended {
            self.finish_pass(None);
        }
    }
}

/// A pump's part in the current pass.
#[derive(Default)]
struct PassState {
    ticket: Option<PassTicket>,
    is_suspended: bool,
}

/// What a pump finds in its mailbox.
enum Message {
    /// This source has credits.
    Ready(Arc<Source>),
    /// Run this with the payload.
    Task(PayloadTask),
    /// Everything that was queued when the pass started has been handled.
    PassEnd(u64),
    /// Check whether the pump should finish.
    Finish,
}

/// The task behind a pump. See the module docs.
struct Pump {
    shared: Arc<PumpShared>,
    mailbox: UnboundedReceiver<Message>,
    payload: Box<dyn Any + Send>,
    phase: watch::Receiver<Phase>,

    /// Whether this pump is counted as running user code.
    is_active: bool,

    /// Whether this pump was last allowed to run by a pass instead of a full spin.
    is_in_pass: bool,

    can_be_poisoned: bool,
    is_poisoned: bool,

    slice: Slice,
}

impl Pump {
    async fn run(mut self) {
        while let Some(message) = self.next_message().await {
            // Do this while holding a message. If this thread has nothing else to do, it
            // then takes tasks from threads that have too many. See `Slice`.
            if self.slice.is_used_up() {
                task::yield_now().await;
                self.slice = Slice::new();
                // The message in hand already belongs to the new slice.
                self.slice.has_message = true;
            }

            match message {
                Message::Ready(source) => {
                    if self.enter(Some(&source)).await {
                        self.run_source(&source).await;
                    }
                }
                Message::Task(task) => {
                    if self.enter(None).await {
                        self.run_task(task);
                    }
                }
                Message::PassEnd(id) => self.shared.finish_pass(Some(id)),
                Message::Finish => {
                    if self.should_finish() {
                        return;
                    }
                }
            }
            self.leave();

            if self.is_poisoned {
                return self.wait_as_poisoned().await;
            }
        }
    }

    async fn next_message(&mut self) -> Option<Message> {
        if let Ok(message) = self.mailbox.try_recv() {
            return Some(message);
        }

        self.slice.pause();

        self.mailbox.recv().await
    }

    /// Do nothing but wait for the worker to be dropped.
    async fn wait_as_poisoned(&mut self) {
        self.shared.finish_pass(None);
        while let Some(message) = self.mailbox.recv().await {
            if matches!(message, Message::Finish) && self.should_finish() {
                return;
            }
        }
    }

    fn should_finish(&self) -> bool {
        *self.phase.borrow() == Phase::Shutdown
            || self.shared.entities.lock().unwrap().is_finished()
    }

    /// Wait until this pump may run a callback, and count it as active. This returns
    /// `false` if the entity of `source` is dropped in the meantime, or the executor.
    async fn enter(&mut self, source: Option<&Source>) -> bool {
        loop {
            // This has to come before reading the phase. See the docs of `spin`.
            self.shared.executor.enter();
            self.is_active = true;
            let phase = *self.phase.borrow_and_update();
            let may_run = match phase {
                Phase::Running => true,
                Phase::Pass(id) => self.shared.may_run_in_pass(id),
                Phase::Paused | Phase::Armed | Phase::Shutdown => false,
            };

            if may_run {
                self.is_in_pass = phase != Phase::Running;
                return true;
            }

            self.leave();
            if phase == Phase::Shutdown || source.is_some_and(Source::is_retired) {
                return false;
            }

            if phase == Phase::Armed {
                self.shared.executor.announce_work();
            }

            tokio::select! {
                _ = self.phase.changed() => {}
                _ = self.shared.finish.notified() => {}
            }
        }
    }

    fn leave(&mut self) {
        if std::mem::take(&mut self.is_active) {
            self.shared.executor.leave();
        }
    }

    /// Record that this pass was not in vain.
    fn mark_work(&self) {
        if self.is_in_pass {
            self.shared.executor.mark_pass_did_work();
        }
    }

    fn run_task(&mut self, task: PayloadTask) {
        self.slice.callbacks += 1;
        let payload = &mut *self.payload;
        if let Err(panic) = catch(|| task(payload)) {
            self.handle_panic(panic);
        }

        self.run_listeners();
        self.mark_work();
    }

    /// Run one batch of a source and settle its credits.
    async fn run_source(&mut self, source: &Arc<Source>) {
        let Some(cell) = source.cell.upgrade() else {
            return;
        };

        let Some(waitable) = cell.take() else {
            return;
        };

        let mut batch = Batch::new(source);
        let future = self.run_batch(waitable, source, &cell, &mut batch);

        if batch.did_work {
            self.mark_work();
        }

        if let Some(future) = future {
            self.wait_for_callback(future).await;
        }

        source.settle(&batch);
    }

    /// Take items and run the callback for each until the batch is over. Returns the
    /// future of an async callback that has to finish before the next item is taken.
    fn run_batch(
        &mut self,
        waitable: Waitable,
        source: &Source,
        cell: &EntityCell,
        batch: &mut Batch,
    ) -> Option<BoxFuture<'static, ()>> {
        // Puts the waitable back even if something in here panics.
        let mut waitable = RunningEntity {
            cell,
            waitable: Some(waitable),
        };

        // A single message does not need the clock.
        let may_be_long = batch.is_probing || batch.seen > 1;
        let started = may_be_long.then(Instant::now);

        loop {
            let entity = waitable.waitable.as_mut()?;
            if !entity.in_use() {
                batch.give_up();
                return None;
            }

            let payload = &mut *self.payload;
            // SAFETY: The entity was created for this pump, whose payload has the type
            // that the entity expects.
            let result = catch(|| unsafe { entity.try_execute(source.ready, payload) });
            self.slice.callbacks += 1;

            let execution = match result {
                Ok(Ok(execution)) => execution,
                Ok(Err(err)) => {
                    self.shared.executor.report_error(err);
                    batch.record_error();
                    return None;
                }
                Err(panic) => {
                    self.handle_panic(panic);
                    batch.record_panic();
                    return None;
                }
            };

            batch.record(&execution);
            if !matches!(execution, Execution::NoWork) {
                self.run_listeners();
            }

            if let Execution::Pending(future) = execution {
                if source.kind == SourceKind::Topic {
                    return Some(future);
                }

                // One slow request must not hold up the next one.
                self.shared.executor.spawn_callback(future);
            }

            let is_over = !batch.may_continue()
                || batch.taken >= MAX_BATCH
                || started.is_some_and(|started| started.elapsed() >= MAX_SLICE)
                || self.is_poisoned
                || self.phase.has_changed().unwrap_or(true);

            if is_over {
                return None;
            }
        }
    }

    /// Wait for the future of an async callback. Everything after the first poll is
    /// like any other Tokio task, so it neither holds up the end of a spin nor needs
    /// one to continue.
    async fn wait_for_callback(&mut self, future: BoxFuture<'static, ()>) {
        let mut future = catch_unwind(future);
        let result = match poll_once(&mut future).await {
            Poll::Ready(result) => result,
            Poll::Pending => {
                self.shared.set_suspended(true);
                self.leave();
                let result = self.shared.executor.finish_callback(future).await;
                self.shared.set_suspended(false);

                result
            }
        };

        if let Err(panic) = result {
            self.handle_panic(panic);
        }
    }

    fn handle_panic(&mut self, panic: Panic) {
        if self.can_be_poisoned && !self.is_poisoned {
            self.is_poisoned = true;
            self.shared.add_poison();
        }

        self.shared.executor.report_panic(panic);
    }

    fn run_listeners(&mut self) {
        let listeners = &self.shared.listeners;
        let payload = &mut *self.payload;
        if let Err(panic) = catch(|| run_activity_listeners(listeners, payload)) {
            self.handle_panic(panic);
        }
    }
}

impl Drop for Pump {
    fn drop(&mut self) {
        let cells = self.shared.entities.lock().unwrap().close();
        for cell in cells {
            cell.retire();
        }

        self.leave();
        // In this order, or a new pass could still ask this pump to join.
        self.shared.executor.remove_pump(self.shared.id);
        self.shared.finish_pass(None);
        self.shared.remove_poison();
        close_and_drain(&mut self.mailbox);
    }
}

/// Run a closure and catch its panic.
fn catch<T>(f: impl FnOnce() -> T) -> Result<T, Panic> {
    std::panic::catch_unwind(AssertUnwindSafe(f))
}

/// Close a channel and drop everything in it, also what is being sent right now. Dropping the
/// receiver does not wait for that, so messages could stay in the channel for as long as it
/// has senders. The promises of such tasks would never finish.
pub(super) fn close_and_drain<T>(receiver: &mut UnboundedReceiver<T>) {
    receiver.close();

    // Without `unconstrained`, this could be pending because the task used up its budget.
    let mut drain = pin!(unconstrained(async {
        while receiver.recv().await.is_some() {}
    }));
    let mut context = Context::from_waker(Waker::noop());
    while drain.as_mut().poll(&mut context).is_pending() {
        // Another thread is about to finish sending.
        std::thread::yield_now();
    }
}
