//! One thread per executor that tells pumps when a timer is due.
//!
//! The middleware has no callback for timers, nor for the time at which an action server
//! forgets a goal. rcl stays the only source of truth for timers: this thread keeps a deadline for each one, and when that is reached it asks
//! rcl whether the timer is really due. If so, it signals the pump and moves on to the
//! next period, without waiting for the callback. A tick that comes while the callback
//! of the previous one is still queued or running is skipped.
//!
//! A change from the outside, like a reset or simulated time, only asks the thread to have another look. So
//! there is no second copy of the state of a timer that could get out of step with rcl.
//!
//! This is a thread and not a Tokio task, because the timers of Tokio only have a
//! resolution of 1 ms.
//!
//! The lock of the scheduler is never held together with the lock of a timer or clock.

use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap},
    sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, Weak},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use super::pump::Source;
use crate::{
    clock::ClockObserver,
    log_error,
    rcl_bindings::{
        rcl_timer_get_period, rcl_timer_get_time_until_next_call, rcl_timer_is_canceled,
        rcl_timer_t,
    },
    Clock, ClockType, RclrsError, ToResult,
};

/// The system clock can be moved at any time without notice, which has no effect on the
/// clock that a thread sleeps on. So look at least this often.
const SYSTEM_CLOCK_POLL: Duration = Duration::from_secs(1);

/// How long to wait after rcl failed to report the state of a timer.
const RETRY_AFTER_ERROR: Duration = Duration::from_millis(50);

/// Something that becomes ready at a point in time. See
/// [`RclPrimitive::alarm`][crate::RclPrimitive::alarm].
pub(crate) struct Alarm {
    pub(crate) kind: AlarmKind,
    /// The clock that the time refers to.
    pub(crate) clock: Clock,
    /// Lets the owner tell the scheduler about changes.
    pub(crate) handle: Arc<AlarmHandle>,
}

pub(crate) enum AlarmKind {
    Timer(Arc<Mutex<rcl_timer_t>>),
    /// Returns the next deadline in nanoseconds, if there is one. It has to return a
    /// later one or `None` after the pump has handled it.
    Deadline(Box<dyn Fn() -> Option<i64> + Send + Sync>),
}

/// Connects the owner of an alarm with the scheduler. It does nothing until the alarm
/// is registered.
#[derive(Default)]
pub(crate) struct AlarmHandle {
    registration: OnceLock<(Weak<Shared>, u64)>,
}

impl AlarmHandle {
    /// Tell the scheduler that the deadline may be different now.
    pub(crate) fn changed(&self) {
        self.with_scheduler(|state, id| state.check_soon(id));
    }

    /// Make the scheduler forget the alarm. It does not use it anymore afterwards,
    /// except for a check that is already running, which has its own reference.
    pub(crate) fn remove(&self) {
        self.with_scheduler(|state, id| {
            state.entries.remove(&id);
        });
    }

    fn with_scheduler(&self, f: impl FnOnce(&mut State, u64)) {
        let Some((shared, id)) = self.registration.get() else {
            return;
        };

        if let Some(shared) = shared.upgrade() {
            f(&mut shared.lock(), *id);
            shared.changed.notify_one();
        }
    }
}

/// See the module docs.
pub(super) struct TimerScheduler {
    shared: Arc<Shared>,
    /// Runs when somebody sets the time of a clock that an alarm uses.
    clock_observer: Arc<ClockObserver>,
    /// Started for the first alarm.
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl TimerScheduler {
    pub(super) fn new() -> Self {
        let shared = Arc::<Shared>::default();
        let weak = Arc::downgrade(&shared);
        let clock_observer = Arc::new(move || {
            if let Some(shared) = weak.upgrade() {
                shared.lock().is_clock_changed = true;
                shared.changed.notify_one();
            }
        });

        Self {
            shared,
            clock_observer,
            thread: Mutex::default(),
        }
    }

    /// Signal `source` whenever the alarm is due.
    pub(super) fn register(&self, alarm: Alarm, source: &Arc<Source>) {
        if matches!(alarm.clock.clock_type(), ClockType::RosTime) {
            alarm.clock.add_observer(&self.clock_observer);
        }

        let id = {
            let mut state = self.shared.lock();
            if state.is_shutdown {
                return;
            }

            state.last_id += 1;
            let id = state.last_id;
            let entry = Entry {
                kind: Arc::new(alarm.kind),
                clock: alarm.clock,
                source: Arc::downgrade(source),
                version: 0,
            };
            state.entries.insert(id, entry);

            id
        };

        // Nothing can change the alarm before this, because its owner is still being
        // created.
        let _ = alarm
            .handle
            .registration
            .set((Arc::downgrade(&self.shared), id));

        self.shared.lock().check_soon(id);
        self.shared.changed.notify_one();
        self.start_thread();
    }

    fn start_thread(&self) {
        let mut thread = self.thread.lock().unwrap();
        // A shutdown sets the flag before it takes the thread, so it either finds the new
        // thread or is seen here.
        if thread.is_some() || self.shared.lock().is_shutdown {
            return;
        }

        let shared = Arc::clone(&self.shared);
        let result = thread::Builder::new()
            .name("rclrs-timers".into())
            .spawn(move || shared.run());

        match result {
            Ok(handle) => *thread = Some(handle),
            Err(err) => log_error!(
                "rclrs.executor.tokio_executor",
                "Unable to start the timer thread, so timers will not run: {err}",
            ),
        }
    }

    /// Stop the thread and wait for it.
    pub(super) fn shutdown(&self) {
        // The condition variable belongs to the same lock, so the thread cannot miss
        // this between checking the flag and going to sleep.
        self.shared.lock().is_shutdown = true;
        self.shared.changed.notify_one();

        let handle = self.thread.lock().unwrap().take();
        if let Some(handle) = handle {
            // The thread itself can end up dropping the last reference to an executor.
            if handle.thread().id() != thread::current().id() {
                let _ = handle.join();
            }
        }
    }
}

impl Drop for TimerScheduler {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Shared between the thread and everyone who wants to tell it something.
#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    changed: Condvar,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    /// The timer thread.
    fn run(&self) {
        #[cfg(windows)]
        let _timer_resolution = WindowsTimerResolution::raise();
        #[cfg(target_os = "linux")]
        minimize_timer_slack();

        let mut state = self.lock();
        while !state.is_shutdown {
            if std::mem::take(&mut state.is_clock_changed) {
                state.check_all_soon();
            }

            let now = Instant::now();
            if let Some((id, entry)) = state.pop_due(now) {
                // Release the lock, because this takes the locks of the timer and clock.
                drop(state);
                let next = entry.check();
                state = self.lock();
                state.schedule(id, entry.version, next);
                continue;
            }

            state = match state.next_deadline() {
                Some(deadline) => {
                    let timeout = deadline.saturating_duration_since(now);
                    self.changed.wait_timeout(state, timeout).unwrap().0
                }
                None => self.changed.wait(state).unwrap(),
            };
        }
    }
}

/// Linux may wake a sleeping thread up to 50 us late by default, to combine wakeups. Ask
/// it not to do that for the current thread.
#[cfg(target_os = "linux")]
fn minimize_timer_slack() {
    use std::ffi::{c_int, c_ulong};

    const PR_SET_TIMERSLACK: c_int = 29;
    const ONE_NANOSECOND: c_ulong = 1;
    const UNUSED: c_ulong = 0;

    extern "C" {
        fn prctl(option: c_int, ...) -> c_int;
    }

    // SAFETY: This option takes one `unsigned long` and only affects the current thread. A
    // libc may read all four arguments whatever the option is, so they have to be there.
    // If it fails, timers are just less precise.
    unsafe { prctl(PR_SET_TIMERSLACK, ONE_NANOSECOND, UNUSED, UNUSED, UNUSED) };
}

#[derive(Default)]
struct State {
    entries: HashMap<u64, Entry>,

    /// Deadlines with the id and version of their entry. An entry that has a different
    /// version by now made the deadline obsolete.
    deadlines: BinaryHeap<Reverse<(Instant, u64, u64)>>,

    last_id: u64,

    /// Set after somebody set the time of a clock.
    is_clock_changed: bool,

    is_shutdown: bool,
}

impl State {
    /// Make the thread check an alarm as soon as possible.
    fn check_soon(&mut self, id: u64) {
        if let Some(entry) = self.entries.get_mut(&id) {
            entry.version += 1;
            let key = (Instant::now(), id, entry.version);
            self.push(key);
        }
    }

    /// Check every alarm whose clock may have changed.
    fn check_all_soon(&mut self) {
        let ids: Vec<_> = self
            .entries
            .iter()
            .filter(|(_, entry)| matches!(entry.clock.clock_type(), ClockType::RosTime))
            .map(|(id, _)| *id)
            .collect();

        for id in ids {
            self.check_soon(id);
        }
    }

    /// Record the result of a check, unless the alarm changed in the meantime.
    fn schedule(&mut self, id: u64, version: u64, next: Next) {
        if self.entries.get(&id).is_none_or(|e| e.version != version) {
            return;
        }

        match next {
            Next::At(deadline) => self.push((deadline, id, version)),
            Next::WhenChanged => {}
            Next::Never => {
                self.entries.remove(&id);
            }
        }
    }

    fn push(&mut self, key: (Instant, u64, u64)) {
        // Resetting a timer over and over leaves obsolete deadlines behind.
        if self.deadlines.len() > 2 * self.entries.len() + 16 {
            let entries = &self.entries;
            self.deadlines.retain(|Reverse((_, id, version))| {
                entries.get(id).is_some_and(|e| e.version == *version)
            });
        }

        self.deadlines.push(Reverse(key));
    }

    /// Take the next alarm that has reached its deadline.
    fn pop_due(&mut self, now: Instant) -> Option<(u64, Entry)> {
        while let Some(Reverse((deadline, id, version))) = self.deadlines.peek().copied() {
            let entry = self.entries.get(&id).filter(|e| e.version == version);
            if entry.is_some() && deadline > now {
                return None;
            }

            let entry = entry.cloned();
            self.deadlines.pop();
            if let Some(entry) = entry {
                return Some((id, entry));
            }
        }

        None
    }

    fn next_deadline(&self) -> Option<Instant> {
        self.deadlines
            .peek()
            .map(|Reverse((deadline, ..))| *deadline)
    }
}

/// An alarm that the scheduler knows about.
#[derive(Clone)]
struct Entry {
    kind: Arc<AlarmKind>,
    clock: Clock,
    /// Weak, because the entity owns the source and may be dropped at any time.
    source: Weak<Source>,
    /// Changes whenever a deadline that was computed before is obsolete.
    version: u64,
}

impl Entry {
    /// Signal the pump if the alarm is due, and find out when to check again.
    fn check(&self) -> Next {
        let Some(source) = self.source.upgrade() else {
            return Next::Never;
        };

        let status = match &*self.kind {
            AlarmKind::Timer(timer) => TimerStatus::read(&timer.lock().unwrap()),
            AlarmKind::Deadline(next) => Ok(next().map(|deadline| TimerStatus {
                remaining: deadline.saturating_sub(self.clock.now().nsec),
                period: None,
            })),
        };

        let status = match status {
            Ok(Some(status)) => status,
            // A canceled timer, or no deadline at the moment.
            Ok(None) => return Next::WhenChanged,
            Err(_) => return Next::At(Instant::now() + RETRY_AFTER_ERROR),
        };

        let is_overridden = self.clock.is_overridden();
        if status.period == Some(0) {
            source.set_always_due();
        }

        if status.remaining <= 0 {
            if is_overridden {
                // The clock may stand still from now on, so this could be the last
                // check. Do not skip it, even if the callback is running.
                source.signal(1);
            } else {
                source.signal_if_idle();
            }
        }

        if is_overridden {
            return Next::WhenChanged;
        }

        let wait = match status.wait() {
            Some(wait) if matches!(self.clock.clock_type(), ClockType::SteadyTime) => wait,
            Some(wait) => wait.min(SYSTEM_CLOCK_POLL),
            None => return Next::WhenChanged,
        };

        Next::At(Instant::now() + wait)
    }
}

/// When an alarm has to be checked again.
enum Next {
    At(Instant),
    /// Only after its owner or its clock reports a change.
    WhenChanged,
    /// The entity is gone.
    Never,
}

struct TimerStatus {
    /// Nanoseconds until the deadline, negative if it is in the past.
    remaining: i64,
    /// `None` if there is only one deadline.
    period: Option<i64>,
}

impl TimerStatus {
    /// Returns `None` if the timer is canceled.
    fn read(timer: &rcl_timer_t) -> Result<Option<Self>, RclrsError> {
        let mut is_canceled = false;
        let mut remaining = 0;
        let mut period = 0;
        // SAFETY: The timer is locked and was initialized. If it was finalized since then,
        // rcl notices and returns an error. The outputs outlive the calls.
        unsafe {
            rcl_timer_is_canceled(timer, &mut is_canceled).ok()?;
            if is_canceled {
                return Ok(None);
            }

            rcl_timer_get_time_until_next_call(timer, &mut remaining).ok()?;
            rcl_timer_get_period(timer, &mut period).ok()?;
        }

        Ok(Some(Self {
            remaining,
            period: Some(period),
        }))
    }

    /// How long to wait for the next deadline that is still in the future. Periods that
    /// were missed are skipped. Returns `None` if there is no such deadline.
    fn wait(&self) -> Option<Duration> {
        if self.remaining > 0 {
            return Some(Duration::from_nanos(self.remaining as u64));
        }

        // A timer without a period is always due. Its pump keeps running it.
        let period = self.period.filter(|period| *period > 0)?;
        let late = self.remaining.checked_neg().unwrap_or(i64::MAX);

        Some(Duration::from_nanos((period - late % period) as u64))
    }
}

/// By default Windows only wakes a sleeping thread every 15.6 ms. Ask for 1 ms while the
/// timer thread runs.
#[cfg(windows)]
struct WindowsTimerResolution {
    is_active: bool,
}

#[cfg(windows)]
impl WindowsTimerResolution {
    fn raise() -> Self {
        extern "system" {
            fn timeBeginPeriod(u_period: u32) -> u32;
        }

        // SAFETY: This only takes a number.
        let is_active = unsafe { timeBeginPeriod(1) } == 0;

        Self { is_active }
    }
}

#[cfg(windows)]
impl Drop for WindowsTimerResolution {
    fn drop(&mut self) {
        if self.is_active {
            extern "system" {
                fn timeEndPeriod(u_period: u32) -> u32;
            }

            // SAFETY: This belongs to the successful call of `timeBeginPeriod`.
            unsafe { timeEndPeriod(1) };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn next_deadline_is_a_multiple_of_the_period() {
        let cases = [
            (30, 100, Some(30)),
            (0, 100, Some(100)),
            (-30, 100, Some(70)),
            (-100, 100, Some(100)),
            (-12345, 100, Some(55)),
            (i64::MIN, 100, Some(93)),
            (5, 0, Some(5)),
            (-1, 0, None),
        ];

        for (remaining, period, expected) in cases {
            let status = TimerStatus {
                remaining,
                period: Some(period),
            };
            let wait = status.wait();
            let expected = expected.map(Duration::from_nanos);
            assert_eq!(wait, expected, "{remaining} {period}");
        }
    }

    #[test]
    fn obsolete_deadlines_do_not_accumulate() {
        let mut state = State::default();
        for id in 0..10 {
            let entry = Entry {
                kind: Arc::new(AlarmKind::Deadline(Box::new(|| None))),
                clock: Clock::steady(),
                source: Weak::new(),
                version: 0,
            };
            state.entries.insert(id, entry);
        }

        for i in 0..10_000 {
            state.check_soon(i % 10);
        }

        assert!(state.deadlines.len() < 50, "{}", state.deadlines.len());
        let due = std::iter::from_fn(|| state.pop_due(Instant::now()));
        assert_eq!(due.count(), 10);
    }
}
