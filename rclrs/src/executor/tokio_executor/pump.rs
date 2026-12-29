//! A pump is a Tokio task that owns a payload and a set of entities, and runs their
//! callbacks one at a time.
//!
//! Every [`Worker`][crate::Worker] is one pump, so its payload needs no lock. Every
//! entity that belongs directly to a node has a pump of its own, so node entities run
//! in parallel with each other while each of them keeps its order.
//!
//! ## Readiness
//!
//! Each part of an entity that can become ready is a [`Source`] with a count of
//! credits, one for each event that was reported but not yet handled. A source is in
//! the mailbox of its pump exactly while it has credits:
//!
//! - Whoever raises the credits from zero puts it there. Everyone else only adds.
//! - The credits stay in place while a batch runs. Afterwards the pump subtracts what
//!   it used, and if some remain it puts the source back at the end of the mailbox.
//!
//! So memory depends on the number of entities and not on the number of messages, a
//! burst causes a single wake, and no event can get lost between the two sides.

use std::{
    any::Any,
    collections::HashMap,
    panic::AssertUnwindSafe,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex, OnceLock, Weak,
    },
    task::Poll,
    time::{Duration, Instant},
};

use futures::future::BoxFuture;
use tokio::{
    sync::{
        mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender},
        watch, Notify,
    },
    task,
};

use super::spin::{
    catch_unwind, poll_once, CallbackFuture, ExecutorShared, Panic, PassTicket, Phase,
};
use crate::{
    log_error, ActionClientReady, ActionServerReady, Execution, OnReadyHandle, PayloadTask,
    RclPrimitiveKind, ReadyKind, Waitable, WeakActivityListener,
};

/// How many callbacks one source may run before the others get a turn, and how many a
/// pump may run before it lets other tasks of the runtime run.
const MAX_BATCH: usize = 64;

/// Like [`MAX_BATCH`], but as a duration, for callbacks that are not that short.
const MAX_SLICE: Duration = Duration::from_micros(200);

/// How often a pump that sleeps between its messages gives way to other tasks. More often
/// makes chains of pumps slower, because they move between threads more.
const REBALANCE_INTERVAL: Duration = Duration::from_millis(2);

/// The part of a pump that others can access.
pub(super) struct PumpShared {
    id: usize,
    executor: Arc<ExecutorShared>,
    mailbox: UnboundedSender<Message>,
    entities: Mutex<Entities>,
    listeners: Mutex<Vec<WeakActivityListener>>,

    /// Whether `listeners` may have an entry, to skip its lock if not.
    has_listeners: AtomicBool,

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
    /// Start a pump. With `can_be_poisoned`, a panic of a callback is considered to
    /// leave the payload in an unknown state, and the pump does not run anything
    /// afterwards.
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
            has_listeners: AtomicBool::new(false),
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
            slice: Slice::new(),
            can_be_poisoned,
            is_poisoned: false,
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
            drivers: Mutex::default(),
        });

        let sources: Vec<_> = Source::kinds(kind)
            .iter()
            .map(|(ready, kind)| Arc::new(Source::new(*ready, *kind, &cell, self)))
            .collect();

        let registration = {
            let sources = sources.clone();
            waitable.register_on_ready(Box::new(move |ready, count| {
                // An action has at most five of these, so a search is fast enough.
                if let Some(source) = sources.iter().find(|source| source.ready == ready) {
                    source.signal(count.max(1));
                }
            }))
        };

        let on_ready = match registration {
            Ok(on_ready) => {
                if on_ready.is_none()
                    && !matches!(
                        kind,
                        RclPrimitiveKind::Timer | RclPrimitiveKind::GuardCondition
                    )
                {
                    log_error!(
                        "rclrs.executor.tokio_executor",
                        "A primitive cannot report when it is ready, so the Tokio executor \
                        will never run it.",
                    );
                }

                on_ready
            }
            Err(err) => {
                self.executor.report_error(err);
                None
            }
        };
        let is_connected = on_ready.is_some();

        *cell.drivers.lock().unwrap() = Drivers {
            on_ready,
            sources: sources.clone(),
        };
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
            self.finish();
        }
    }

    fn remove_entity(&self, id: u64) {
        let (cell, is_finished) = {
            let mut entities = self.entities.lock().unwrap();
            (entities.cells.remove(&id), entities.is_finished())
        };
        drop(cell);

        if is_finished {
            self.finish();
        }
    }

    /// The user dropped everything that belongs to this pump.
    fn finish(&self) {
        // Do not leave this to the pump, which may not run before the next spin.
        self.remove_poison();
        self.wake_to_finish();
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
        let _ = self.mailbox.send(Message::Finish);
        self.finish.notify_one();
    }

    pub(super) fn send_task(&self, task: PayloadTask) {
        let _ = self.mailbox.send(Message::Task(task));
        self.kick();
    }

    pub(super) fn add_listener(&self, listener: WeakActivityListener) {
        let mut listeners = self.listeners.lock().unwrap();
        listeners.push(listener);
        self.has_listeners.store(true, Ordering::Release);
    }

    fn kick(&self) {
        self.executor.kick(self.task.get().copied());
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

    /// Whether this pump is counted as running user code. It stays that way from one
    /// message to the next, so a busy pump does not touch the shared counter.
    is_active: bool,

    /// Whether this pump was last allowed to run by a pass instead of a full spin.
    is_in_pass: bool,

    slice: Slice,
    can_be_poisoned: bool,
    is_poisoned: bool,
}

impl Pump {
    async fn run(mut self) {
        loop {
            let message = match self.mailbox.try_recv() {
                Ok(message) => message,
                Err(_) => {
                    self.leave();
                    self.slice.pause();
                    let Some(message) = self.mailbox.recv().await else {
                        return;
                    };

                    message
                }
            };

            // Do this while holding a message. If this thread has nothing else to do, it
            // then takes tasks from threads that have too many. See `Slice`.
            if self.slice.is_used_up() {
                self.leave();
                task::yield_now().await;
                self.slice = Slice::new();
            }

            match message {
                Message::Ready(source) => match self.enter(Some(&source)).await {
                    Entry::Granted => self.run_source(&source).await,
                    Entry::NotNeeded => {}
                    Entry::Shutdown => return,
                },
                Message::Task(task) => {
                    if self.enter(None).await != Entry::Granted {
                        return;
                    }

                    self.mark_work();
                    self.slice.callbacks += 1;
                    let payload = &mut *self.payload;
                    if let Err(panic) = catch(|| task(payload)) {
                        self.handle_panic(panic);
                    }
                }
                Message::PassEnd(id) => {
                    self.leave();
                    self.shared.finish_pass(Some(id));
                }
                Message::Finish => {
                    if self.should_finish() {
                        return;
                    }
                }
            }

            if self.is_poisoned {
                return self.wait_as_poisoned().await;
            }
        }
    }

    fn should_finish(&self) -> bool {
        *self.phase.borrow() == Phase::Shutdown
            || self.shared.entities.lock().unwrap().is_finished()
    }

    /// Wait until this pump may run a callback, and count it as active. This gives up if
    /// the entity of `source` is dropped in the meantime.
    async fn enter(&mut self, source: Option<&Source>) -> Entry {
        // An active pump only has to look again after the phase changed.
        if self.is_active && !self.phase.has_changed().unwrap_or(true) {
            return Entry::Granted;
        }

        loop {
            if !self.is_active {
                // This has to come before reading the phase. See the docs of `spin`.
                self.shared.executor.enter();
                self.is_active = true;
            }

            let phase = *self.phase.borrow_and_update();
            let may_run = match phase {
                Phase::Running => true,
                Phase::Pass(id) => self.shared.may_run_in_pass(id),
                Phase::Paused | Phase::Armed | Phase::Shutdown => false,
            };

            if may_run {
                self.is_in_pass = phase != Phase::Running;
                return Entry::Granted;
            }

            self.leave();
            match phase {
                Phase::Shutdown => return Entry::Shutdown,
                _ if source.is_some_and(Source::is_retired) => return Entry::NotNeeded,
                Phase::Armed => self.shared.executor.announce_work(),
                _ => {}
            }

            tokio::select! {
                changed = self.phase.changed() => {
                    if changed.is_err() {
                        return Entry::Shutdown;
                    }
                }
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
        let started = batch.may_continue().then(Instant::now);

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
                let result = self.finish_or_shutdown(&mut future).await;
                self.shared.set_suspended(false);

                result
            }
        };

        if let Err(panic) = result {
            self.handle_panic(panic);
        }
    }

    async fn finish_or_shutdown(&mut self, future: &mut CallbackFuture) -> Result<(), Panic> {
        loop {
            tokio::select! {
                result = &mut *future => return result,
                changed = self.phase.changed() => {
                    if changed.is_err() || *self.phase.borrow() == Phase::Shutdown {
                        return Ok(());
                    }
                }
            }
        }
    }

    fn run_listeners(&mut self) {
        if !self.shared.has_listeners.load(Ordering::Acquire) {
            return;
        }

        let shared = &self.shared;
        let payload = &mut *self.payload;
        let result = catch(|| crate::worker::run_activity_listeners(&shared.listeners, payload));

        {
            let listeners = self.shared.listeners.lock().unwrap();
            self.shared
                .has_listeners
                .store(!listeners.is_empty(), Ordering::Release);
        }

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

    /// Do nothing but wait for the worker to be dropped.
    async fn wait_as_poisoned(&mut self) {
        self.leave();
        self.shared.finish_pass(None);

        loop {
            match self.mailbox.recv().await {
                Some(Message::Finish) if self.should_finish() => return,
                Some(Message::PassEnd(id)) => self.shared.finish_pass(Some(id)),
                Some(_) => {}
                None => return,
            }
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
    }
}

/// Whether a pump may run what it holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Entry {
    Granted,
    /// The entity is gone.
    NotNeeded,
    /// The executor is gone.
    Shutdown,
}

/// Decides when a pump gives way to other tasks.
///
/// A pump that stays awake does so after [`MAX_BATCH`] callbacks or [`MAX_SLICE`]. One
/// that sleeps between messages does not hold up anybody, but it still has to give way
/// every [`REBALANCE_INTERVAL`] to spread the load. A thread of Tokio only takes tasks
/// from others when it runs out of its own, and pumps that keep waking each other never
/// let that happen. Without a break, a thread with one such chain would stay faster than
/// a thread with three of them forever.
struct Slice {
    /// Callbacks since the pump woke up.
    callbacks: usize,
    /// When the pump woke up. Only set when it continues with a second message. Most of
    /// the time it goes back to sleep after the first one and does not need the clock.
    started: Option<Instant>,
    has_message: bool,

    /// Callbacks before the pump last went to sleep, since the last look at the clock.
    earlier_callbacks: usize,
    last_break: Instant,
}

impl Slice {
    fn new() -> Self {
        Self {
            callbacks: 0,
            started: None,
            has_message: false,
            earlier_callbacks: 0,
            last_break: Instant::now(),
        }
    }

    /// Call this once for every message.
    fn is_used_up(&mut self) -> bool {
        if std::mem::replace(&mut self.has_message, true) {
            return self.callbacks >= MAX_BATCH
                || self.started.get_or_insert_with(Instant::now).elapsed() >= MAX_SLICE;
        }

        if self.earlier_callbacks < MAX_BATCH {
            return false;
        }

        self.earlier_callbacks = 0;

        self.last_break.elapsed() >= REBALANCE_INTERVAL
    }

    /// The pump goes to sleep.
    fn pause(&mut self) {
        self.earlier_callbacks += std::mem::take(&mut self.callbacks);
        self.started = None;
        self.has_message = false;
    }
}

/// Run a closure and catch its panic.
fn catch<T>(f: impl FnOnce() -> T) -> Result<T, Panic> {
    std::panic::catch_unwind(AssertUnwindSafe(f))
}

/// The entities of a pump.
#[derive(Default)]
struct Entities {
    cells: HashMap<u64, Arc<EntityCell>>,
    last_id: u64,
    /// No more entities will be added by the channel.
    is_sealed: bool,
    /// The pump is gone.
    is_closed: bool,
}

impl Entities {
    fn next_id(&mut self) -> u64 {
        self.last_id += 1;

        self.last_id
    }

    /// Returns `false` if the pump is gone.
    fn insert(&mut self, cell: &Arc<EntityCell>) -> bool {
        if !self.is_closed {
            self.cells.insert(cell.id, Arc::clone(cell));
        }

        !self.is_closed
    }

    fn is_finished(&self) -> bool {
        self.is_sealed && self.cells.is_empty()
    }

    fn close(&mut self) -> Vec<Arc<EntityCell>> {
        self.is_closed = true;

        self.cells.drain().map(|(_, cell)| cell).collect()
    }
}

/// An entity that belongs to a pump.
///
/// The user can drop the entity from any thread. The thread that does so also cleans
/// up here, instead of leaving that to a pump that may not run for a long time. Only
/// if a callback of the entity is running at that moment, the pump finishes the job
/// when it returns.
pub(super) struct EntityCell {
    id: u64,
    pump: Weak<PumpShared>,
    state: Mutex<EntityState>,
    drivers: Mutex<Drivers>,
}

impl EntityCell {
    /// Take the entity out to run it.
    fn take(&self) -> Option<Waitable> {
        let mut state = self.state.lock().unwrap();
        match std::mem::replace(&mut *state, EntityState::Running) {
            EntityState::Idle(waitable) => Some(waitable),
            other => {
                *state = other;
                None
            }
        }
    }

    fn put_back(&self, waitable: Waitable) {
        let mut state = self.state.lock().unwrap();
        if matches!(*state, EntityState::Running) {
            *state = EntityState::Idle(waitable);
        } else {
            // It was retired while it ran. Drop it without the lock.
            drop(state);
            drop(waitable);
        }
    }

    /// Stop everything that could make this entity ready and drop it.
    fn retire(&self) {
        let drivers = std::mem::take(&mut *self.drivers.lock().unwrap());
        drop(drivers);

        let state = {
            let mut state = self.state.lock().unwrap();
            std::mem::replace(&mut *state, EntityState::Retired)
        };
        drop(state);

        if let Some(pump) = self.pump.upgrade() {
            pump.remove_entity(self.id);
        }
    }
}

enum EntityState {
    /// Nothing is running.
    Idle(Waitable),
    /// The pump has taken the entity, or it is still being set up.
    Running,
    /// The user dropped the entity.
    Retired,
}

/// An entity whose callback may be running. Goes back into its cell when dropped.
struct RunningEntity<'a> {
    cell: &'a EntityCell,
    waitable: Option<Waitable>,
}

impl Drop for RunningEntity<'_> {
    fn drop(&mut self) {
        if let Some(waitable) = self.waitable.take() {
            self.cell.put_back(waitable);
        }
    }
}

/// What makes an entity ready.
#[derive(Default)]
struct Drivers {
    /// Dropped first, which guarantees that the middleware does not use the sources
    /// anymore.
    #[allow(dead_code)]
    on_ready: Option<Box<dyn OnReadyHandle>>,
    /// The timer thread only has weak references to these.
    #[allow(dead_code)]
    sources: Vec<Arc<Source>>,
}

/// A part of an entity that can become ready on its own. See the module docs.
pub(super) struct Source {
    ready: ReadyKind,
    kind: SourceKind,
    credits: AtomicUsize,

    /// Whether the pump still has to look for samples from before the registration.
    /// Only the pump uses this.
    is_probing: AtomicBool,

    /// Set for a timer with a period of zero, which is due again right after it ran.
    is_always_due: AtomicBool,

    cell: Weak<EntityCell>,
    pump: Arc<PumpShared>,
}

impl Source {
    fn new(
        ready: ReadyKind,
        kind: SourceKind,
        cell: &Arc<EntityCell>,
        pump: &Arc<PumpShared>,
    ) -> Self {
        let is_probing = kind != SourceKind::Alarm;

        Self {
            ready,
            kind,
            credits: AtomicUsize::new(usize::from(is_probing)),
            is_probing: AtomicBool::new(is_probing),
            is_always_due: AtomicBool::new(false),
            cell: Arc::downgrade(cell),
            pump: Arc::clone(pump),
        }
    }

    /// The sources that a primitive consists of.
    fn kinds(kind: RclPrimitiveKind) -> &'static [(ReadyKind, SourceKind)] {
        use ReadyKind::{ActionClient, ActionServer, Basic};
        use SourceKind::{Alarm, Request, Topic};

        match kind {
            RclPrimitiveKind::Subscription => &[(Basic, Topic)],
            RclPrimitiveKind::Client | RclPrimitiveKind::Service | RclPrimitiveKind::Event => {
                &[(Basic, Request)]
            }
            RclPrimitiveKind::Timer => &[(Basic, Alarm)],
            RclPrimitiveKind::GuardCondition => &[],
            RclPrimitiveKind::ActionServer => &[
                (ActionServer(ActionServerReady::GOAL_REQUEST), Request),
                (ActionServer(ActionServerReady::CANCEL_REQUEST), Request),
                (ActionServer(ActionServerReady::RESULT_REQUEST), Request),
                (ActionServer(ActionServerReady::GOAL_EXPIRED), Alarm),
            ],
            RclPrimitiveKind::ActionClient => &[
                (ActionClient(ActionClientReady::FEEDBACK), Topic),
                (ActionClient(ActionClientReady::STATUS), Topic),
                (ActionClient(ActionClientReady::GOAL_RESPONSE), Request),
                (ActionClient(ActionClientReady::CANCEL_RESPONSE), Request),
                (ActionClient(ActionClientReady::RESULT_RESPONSE), Request),
            ],
        }
    }

    /// Report new events. The middleware calls this while it holds its own locks, so
    /// this must not take a lock of rclrs, run user code or drop an entity.
    pub(super) fn signal(self: &Arc<Self>, count: usize) {
        if self.credits.fetch_add(count, Ordering::AcqRel) == 0 {
            self.enqueue();
        }
    }

    /// Report an event unless an earlier one is still waiting or being handled.
    pub(super) fn signal_if_idle(self: &Arc<Self>) {
        let result = self
            .credits
            .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Relaxed);

        if result.is_ok() {
            self.enqueue();
        }
    }

    /// Make the pump keep running this once it was signaled, until it reports that there
    /// is nothing to do.
    pub(super) fn set_always_due(&self) {
        self.is_always_due.store(true, Ordering::Relaxed);
    }

    /// Whether the user dropped the entity.
    fn is_retired(&self) -> bool {
        self.cell
            .upgrade()
            .is_none_or(|cell| matches!(*cell.state.lock().unwrap(), EntityState::Retired))
    }

    fn enqueue(self: &Arc<Self>) {
        let _ = self.pump.mailbox.send(Message::Ready(Arc::clone(self)));
        self.pump.kick();
    }

    /// Give up the credits that a batch used, and queue the source again if it has some
    /// left.
    fn settle(self: &Arc<Self>, batch: &Batch) {
        self.is_probing.store(batch.is_probing, Ordering::Relaxed);
        let used = batch.used_credits();
        let before = self.credits.fetch_sub(used, Ordering::AcqRel);
        if before > used {
            // The pump sends this to itself, so there is no need for a kick.
            let _ = self.pump.mailbox.send(Message::Ready(Arc::clone(self)));
        }
    }
}

/// How the credits of a source relate to what there is to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SourceKind {
    /// Messages of a topic. If there is none, all credits that were seen are void,
    /// because the middleware may have replaced messages that were never taken.
    ///
    /// Async callbacks run one after the other, so that the history setting of the
    /// subscription decides what happens if they are slow.
    Topic,
    /// Requests or responses. A take can fail although there is another one, so a
    /// failure only uses up one credit. Async callbacks run in parallel.
    Request,
    /// A point in time. One run handles everything that is due.
    Alarm,
}

/// Counts what happens to the credits of a source while the pump runs it.
#[derive(Debug)]
struct Batch {
    kind: SourceKind,
    /// The credits at the start.
    seen: usize,
    used: usize,
    /// How many times something was executed, including without success.
    taken: usize,
    is_probing: bool,
    is_always_due: bool,
    did_work: bool,
}

impl Batch {
    fn new(source: &Source) -> Self {
        Self {
            kind: source.kind,
            seen: source.credits.load(Ordering::Acquire),
            used: 0,
            taken: 0,
            is_probing: source.is_probing.load(Ordering::Relaxed),
            is_always_due: source.is_always_due.load(Ordering::Relaxed),
            did_work: false,
        }
    }

    fn record(&mut self, execution: &Execution) {
        self.taken += 1;
        self.used += 1;

        match execution {
            Execution::NoWork => {
                self.is_probing = false;
                self.is_always_due = false;
                if self.kind != SourceKind::Request {
                    self.used = self.seen;
                }
            }
            Execution::Ran | Execution::Pending(_) => {
                self.did_work = true;
                if self.kind == SourceKind::Alarm {
                    self.used = self.seen;
                }
            }
            Execution::Unknown => {
                // Without knowing when it is empty there is no way to probe.
                self.did_work = true;
                self.is_probing = false;
                if self.kind == SourceKind::Alarm {
                    self.used = self.seen;
                }
            }
        }
    }

    /// Record a callback that panicked. It did take its item, so a probe goes on.
    fn record_panic(&mut self) {
        self.taken += 1;
        self.used += 1;
        self.did_work = true;
    }

    /// Record an error. The next attempt may fail in the same way, so this ends a probe
    /// instead of reporting the same error forever.
    fn record_error(&mut self) {
        self.record_panic();
        self.is_probing = false;
    }

    /// The entity is being dropped, so nothing will ever be taken from it again.
    fn give_up(&mut self) {
        self.used = self.seen;
        self.is_probing = false;
        self.is_always_due = false;
    }

    /// Whether there may be more to take.
    fn may_continue(&self) -> bool {
        self.is_probing || (self.kind != SourceKind::Alarm && self.used < self.seen)
    }

    /// How many credits to give up. This is never more than what was seen, or the
    /// counter would wrap. A source that has to run again keeps one.
    fn used_credits(&self) -> usize {
        let limit = self.seen - usize::from(self.is_probing || self.is_always_due);

        self.used.min(limit)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn batch(kind: SourceKind, seen: usize, is_probing: bool) -> Batch {
        Batch {
            kind,
            seen,
            used: 0,
            taken: 0,
            is_probing,
            is_always_due: false,
            did_work: false,
        }
    }

    #[test]
    fn each_message_uses_one_credit() {
        let mut batch = batch(SourceKind::Topic, 3, false);
        batch.record(&Execution::Ran);
        assert!(batch.may_continue());
        batch.record(&Execution::Ran);
        batch.record(&Execution::Ran);
        assert!(!batch.may_continue());
        assert_eq!(batch.used_credits(), 3);
    }

    #[test]
    fn empty_topic_voids_all_credits_that_were_seen() {
        let mut batch = batch(SourceKind::Topic, 5, false);
        batch.record(&Execution::Ran);
        batch.record(&Execution::NoWork);
        assert!(!batch.may_continue());
        assert_eq!(batch.used_credits(), 5);
    }

    #[test]
    fn failed_take_of_a_request_uses_one_credit() {
        let mut batch = batch(SourceKind::Request, 2, false);
        batch.record(&Execution::NoWork);
        assert!(batch.may_continue());
        assert_eq!(batch.used_credits(), 1);
    }

    #[test]
    fn unfinished_probe_keeps_a_credit() {
        let mut batch = batch(SourceKind::Topic, 1, true);
        for _ in 0..10 {
            batch.record(&Execution::Ran);
        }
        assert!(batch.may_continue());
        assert_eq!(batch.used_credits(), 0);
    }

    #[test]
    fn probe_never_uses_more_credits_than_it_saw() {
        for kind in [SourceKind::Topic, SourceKind::Request] {
            let mut batch = batch(kind, 1, true);
            for _ in 0..10 {
                batch.record(&Execution::Ran);
            }
            batch.record(&Execution::NoWork);
            assert!(!batch.may_continue());
            assert_eq!(batch.used_credits(), 1);
        }
    }

    #[test]
    fn primitive_that_does_not_report_ends_the_probe() {
        let mut batch = batch(SourceKind::Topic, 1, true);
        batch.record(&Execution::Unknown);
        assert!(!batch.may_continue());
        assert_eq!(batch.used_credits(), 1);
    }

    #[test]
    fn one_run_handles_all_alarms() {
        let mut batch = batch(SourceKind::Alarm, 4, false);
        batch.record(&Execution::Ran);
        assert!(!batch.may_continue());
        assert_eq!(batch.used_credits(), 4);
    }

    #[test]
    fn timer_without_a_period_stays_queued_until_it_is_canceled() {
        let mut batch = batch(SourceKind::Alarm, 1, false);
        batch.is_always_due = true;
        batch.record(&Execution::Ran);
        assert!(!batch.may_continue());
        assert_eq!(batch.used_credits(), 0);

        batch.record(&Execution::NoWork);
        assert_eq!(batch.used_credits(), 1);
    }

    #[test]
    fn error_ends_the_probe() {
        let mut batch = batch(SourceKind::Topic, 1, true);
        batch.record_error();
        assert_eq!(batch.used_credits(), 1);
    }
}
