//! A source is a part of an entity that can become ready on its own.
//!
//! Each [`Source`] has a count of credits, one for each event that was reported but not yet
//! handled. A source is in the mailbox of its pump exactly while it has credits:
//!
//! - Whoever raises the credits from zero puts it there. Everyone else only adds.
//! - The credits stay in place while a batch runs. Afterwards the pump subtracts what
//!   it used, and if some remain it puts the source back at the end of the mailbox.
//!
//! So memory depends on the number of entities and not on the number of messages, a
//! burst causes a single wake, and no event can get lost between the two sides.

use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Weak,
};

use super::{
    entity::{EntityCell, EntityState},
    pump::PumpShared,
};
use crate::{ActionClientReady, ActionServerReady, Execution, RclPrimitiveKind, ReadyKind};

/// A part of an entity that can become ready on its own. See the module docs.
pub(super) struct Source {
    pub(super) ready: ReadyKind,
    pub(super) kind: SourceKind,
    credits: AtomicUsize,

    /// Whether the pump still has to look for samples from before the registration.
    /// Only the pump uses this.
    is_probing: AtomicBool,

    /// Set for a timer with a period of zero, which is due again right after it ran.
    is_always_due: AtomicBool,

    pub(super) cell: Weak<EntityCell>,
    pump: Arc<PumpShared>,
}

impl Source {
    pub(super) fn new(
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
    pub(super) fn kinds(kind: RclPrimitiveKind) -> &'static [(ReadyKind, SourceKind)] {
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
    pub(super) fn is_retired(&self) -> bool {
        self.cell
            .upgrade()
            .is_none_or(|cell| matches!(*cell.state.lock().unwrap(), EntityState::Retired))
    }

    pub(super) fn enqueue(self: &Arc<Self>) {
        self.pump.send_source(Arc::clone(self));
    }

    /// Give up the credits that a batch used, and queue the source again if it has some
    /// left.
    pub(super) fn settle(self: &Arc<Self>, batch: &Batch) {
        self.is_probing.store(batch.is_probing, Ordering::Relaxed);
        let used = batch.used_credits();
        let before = self.credits.fetch_sub(used, Ordering::AcqRel);
        if before > used {
            self.enqueue();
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
pub(super) struct Batch {
    kind: SourceKind,
    /// The credits at the start.
    pub(super) seen: usize,
    used: usize,
    /// How many times something was executed, including without success.
    pub(super) taken: usize,
    pub(super) is_probing: bool,
    is_always_due: bool,
    pub(super) did_work: bool,
}

impl Batch {
    pub(super) fn new(source: &Source) -> Self {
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

    pub(super) fn record(&mut self, execution: &Execution) {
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
            }
        }
    }

    /// Record a callback that panicked. It did take its item, so a probe goes on.
    pub(super) fn record_panic(&mut self) {
        self.taken += 1;
        self.used += 1;
        self.did_work = true;
    }

    /// Record an error. The next attempt may fail in the same way, so this ends a probe
    /// instead of reporting the same error forever.
    pub(super) fn record_error(&mut self) {
        self.record_panic();
        self.is_probing = false;
    }

    /// The entity is being dropped, so nothing will ever be taken from it again.
    pub(super) fn give_up(&mut self) {
        self.used = self.seen;
        self.is_probing = false;
        self.is_always_due = false;
    }

    /// Whether there may be more to take.
    pub(super) fn may_continue(&self) -> bool {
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
    use Execution::{NoWork, Ran, Unknown};
    use SourceKind::{Alarm, Request, Topic};

    #[test]
    fn batches_settle_their_credits() {
        // The kind, the credits at the start, whether it probes, what happens, whether there
        // may be more afterwards, and the credits that were used.
        let cases: [(_, _, _, &[Execution], _, _); 10] = [
            // Each item uses one credit.
            (Topic, 3, false, &[Ran], true, 1),
            (Topic, 3, false, &[Ran, Ran, Ran], false, 3),
            // The middleware may have replaced messages, so an empty topic voids all credits.
            (Topic, 5, false, &[Ran, NoWork], false, 5),
            // A failed take of a request does not say anything about the others.
            (Request, 2, false, &[NoWork], true, 1),
            // One run handles everything that is due.
            (Alarm, 3, false, &[Ran], false, 3),
            // A probe goes on until nothing is left. It keeps its credit until then, and it
            // never uses more credits than it saw.
            (Topic, 1, true, &[Ran, Ran, Ran], true, 0),
            (Topic, 1, true, &[Ran, Ran, NoWork], false, 1),
            (Request, 1, true, &[Ran, Ran, NoWork], false, 1),
            // Primitives that do not report what they did cannot be probed.
            (Topic, 1, true, &[Unknown], false, 1),
            (Topic, 2, true, &[Unknown], true, 1),
        ];

        for (i, (kind, seen, is_probing, executions, may_continue, used)) in
            cases.into_iter().enumerate()
        {
            let mut batch = Batch {
                kind,
                seen,
                used: 0,
                taken: 0,
                is_probing,
                is_always_due: false,
                did_work: false,
            };
            for execution in executions {
                batch.record(execution);
            }

            assert_eq!(batch.may_continue(), may_continue, "case {i}");
            assert_eq!(batch.used_credits(), used, "case {i}");
        }
    }
}
