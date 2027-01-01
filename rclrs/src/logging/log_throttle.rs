use crate::{ThrottleClock, Time};
use std::{
    sync::Mutex,
    time::{Duration, Instant, SystemTime},
};

/// Remembers when one call site of the [`log`][crate::log] macro published its last message. It
/// is only public because the macro uses it.
///
/// Times of different clocks cannot be compared, so each clock has its own interval.
#[derive(Default)]
pub struct LogThrottle {
    last_logs: Mutex<LastLogs>,
}

impl LogThrottle {
    #[allow(missing_docs)]
    pub const fn new() -> Self {
        Self {
            last_logs: Mutex::new(LastLogs {
                steady_time: None,
                system_time: None,
                clocks: Vec::new(),
            }),
        }
    }

    /// Whether the last message for this clock is less than an interval ago. This changes nothing,
    /// so a message that turns out to be disabled does not use up the interval.
    pub fn is_throttled(&self, interval: Duration, clock: ThrottleClock<'_>) -> bool {
        !self.check(interval, clock, false)
    }

    /// Whether the interval has passed since the last message for this clock. If so, this counts
    /// as the next message.
    pub fn is_due(&self, interval: Duration, clock: ThrottleClock<'_>) -> bool {
        self.check(interval, clock, true)
    }

    fn check(&self, interval: Duration, clock: ThrottleClock<'_>, restart: bool) -> bool {
        let mut last_logs = self.last_logs.lock().unwrap();

        match clock {
            ThrottleClock::SteadyTime => {
                let now = Instant::now();
                let is_due = last_logs
                    .steady_time
                    .is_none_or(|last| now >= last + interval);
                if is_due && restart {
                    last_logs.steady_time = Some(now);
                }

                is_due
            }
            ThrottleClock::SystemTime => {
                let now = SystemTime::now();
                let is_due = last_logs
                    .system_time
                    .is_none_or(|last| now >= last + interval);
                if is_due && restart {
                    last_logs.system_time = Some(now);
                }

                is_due
            }
            ThrottleClock::Clock(clock) => {
                let now = clock.now();
                let clocks = &mut last_logs.clocks;
                let Some(last) = clocks.iter_mut().find(|last| last.clock.ptr_eq(&now.clock))
                else {
                    if restart {
                        // Forget the clocks that do not exist anymore.
                        clocks.retain(|last| last.clock.strong_count() > 0);
                        clocks.push(now);
                    }

                    return true;
                };

                let is_due = now.nsec >= (last.clone() + interval).nsec;
                if is_due && restart {
                    *last = now;
                }

                is_due
            }
        }
    }
}

#[derive(Default)]
struct LastLogs {
    steady_time: Option<Instant>,
    system_time: Option<SystemTime>,
    clocks: Vec<Time>,
}
