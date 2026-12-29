//! A pump is a Tokio task that owns a payload and runs everything that uses it, one after
//! the other. So the payload of a [`Worker`][crate::Worker] needs no lock.

use std::{
    any::Any,
    future::Future,
    panic::AssertUnwindSafe,
    pin::pin,
    sync::{Arc, Mutex},
    task::{Context, Waker},
};

use tokio::{
    sync::{
        mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender},
        watch,
    },
    task::unconstrained,
};

use super::spin::{ExecutorShared, Panic, Phase};
use crate::{worker::run_activity_listeners, PayloadTask, WeakActivityListener};

/// The part of a pump that others can access.
pub(super) struct PumpShared {
    executor: Arc<ExecutorShared>,
    mailbox: UnboundedSender<Message>,
    listeners: Mutex<Vec<WeakActivityListener>>,
}

impl PumpShared {
    /// Start a pump.
    pub(super) fn spawn(executor: &Arc<ExecutorShared>, payload: Box<dyn Any + Send>) -> Arc<Self> {
        let (mailbox, receiver) = unbounded_channel();
        let shared = Arc::new(Self {
            executor: Arc::clone(executor),
            mailbox,
            listeners: Mutex::default(),
        });

        let pump = Pump {
            shared: Arc::clone(&shared),
            mailbox: receiver,
            payload,
            phase: executor.subscribe(),
            is_active: false,
        };
        executor.handle().spawn(pump.run());

        shared
    }

    pub(super) fn executor(&self) -> &Arc<ExecutorShared> {
        &self.executor
    }

    /// Announce that nothing will be sent anymore. The pump finishes once it is done.
    pub(super) fn seal(&self) {
        let _ = self.mailbox.send(Message::Finish);
    }

    pub(super) fn send_task(&self, task: PayloadTask) {
        let _ = self.mailbox.send(Message::Task(task));
    }

    pub(super) fn add_listener(&self, listener: WeakActivityListener) {
        self.listeners.lock().unwrap().push(listener);
    }
}

/// What a pump finds in its mailbox.
enum Message {
    /// Run this with the payload.
    Task(PayloadTask),
    /// There will be no more messages.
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
}

impl Pump {
    async fn run(mut self) {
        // Tokio makes this give way to other tasks if there is always a message.
        while let Some(message) = self.mailbox.recv().await {
            match message {
                Message::Task(task) => {
                    self.enter().await;
                    self.run_task(task);
                    self.leave();
                }
                Message::Finish => return,
            }
        }
    }

    /// Wait until this pump may run a callback, and count it as active.
    async fn enter(&mut self) {
        loop {
            // This has to come before reading the phase. See the docs of `spin`.
            self.shared.executor.enter();
            self.is_active = true;
            if *self.phase.borrow_and_update() == Phase::Running {
                return;
            }

            self.leave();
            // This only fails without an executor, and then the runtime drops this task.
            let _ = self.phase.changed().await;
        }
    }

    fn leave(&mut self) {
        if std::mem::take(&mut self.is_active) {
            self.shared.executor.leave();
        }
    }

    fn run_task(&mut self, task: PayloadTask) {
        let payload = &mut *self.payload;
        if let Err(panic) = catch(|| task(payload)) {
            self.shared.executor.report_panic(panic);
        }

        self.run_listeners();
        self.shared.executor.mark_work();
    }

    fn run_listeners(&mut self) {
        let listeners = &self.shared.listeners;
        let payload = &mut *self.payload;
        if let Err(panic) = catch(|| run_activity_listeners(listeners, payload)) {
            self.shared.executor.report_panic(panic);
        }
    }
}

impl Drop for Pump {
    fn drop(&mut self) {
        self.leave();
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
