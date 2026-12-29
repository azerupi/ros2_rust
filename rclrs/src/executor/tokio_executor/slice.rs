//! Decides when a pump gives way to the other tasks of the runtime.

use std::time::{Duration, Instant};

use super::pump::MAX_BATCH;

/// Like [`MAX_BATCH`], but as a duration, for callbacks that are not that short.
pub(super) const MAX_SLICE: Duration = Duration::from_micros(200);

/// How often a pump that sleeps between its messages gives way to other tasks. More often
/// makes chains of pumps slower, because they move between threads more.
const REBALANCE_INTERVAL: Duration = Duration::from_millis(2);

/// Decides when a pump gives way to other tasks.
///
/// A pump that stays awake does so after [`MAX_BATCH`] callbacks or [`MAX_SLICE`]. One
/// that sleeps between messages does not hold up anybody, but it still has to give way
/// every [`REBALANCE_INTERVAL`] to spread the load. A thread of Tokio only takes tasks
/// from others when it runs out of its own, and pumps that keep waking each other never
/// let that happen. Without a break, a thread with one such chain would stay faster than
/// a thread with three of them forever.
pub(super) struct Slice {
    /// Callbacks since the pump woke up.
    pub(super) callbacks: usize,
    /// When the pump woke up. Only set when it continues with a second message. Most of
    /// the time it goes back to sleep after the first one and does not need the clock.
    started: Option<Instant>,
    pub(super) has_message: bool,

    /// Callbacks before the pump last went to sleep, since the last look at the clock.
    earlier_callbacks: usize,
    last_break: Instant,
}

impl Slice {
    pub(super) fn new() -> Self {
        Self {
            callbacks: 0,
            started: None,
            has_message: false,
            earlier_callbacks: 0,
            last_break: Instant::now(),
        }
    }

    /// Call this once for every message.
    pub(super) fn is_used_up(&mut self) -> bool {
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
    pub(super) fn pause(&mut self) {
        self.earlier_callbacks += std::mem::take(&mut self.callbacks);
        self.started = None;
        self.has_message = false;
    }
}
