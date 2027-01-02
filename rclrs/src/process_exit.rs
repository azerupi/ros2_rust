//! Process-exit synchronization gate for middleware FFI calls.
//!
//! ROS 2 middleware libraries (notably Fast DDS's `DomainParticipantFactory`
//! and related singletons, `rmw_implementation`'s `dlclose` on `g_rmw_lib`,
//! and `spdlog`'s global registry) register C++ static destructors via
//! `__cxa_atexit` that tear down global middleware state when `main()` returns
//! or `exit()` is called. Because background threads keep running during
//! `exit()`, any Rust thread calling into `rcl`/`rmw`/`rcutils` logging during
//! that window hits use-after-free and `SIGSEGV`.
//!
//! This module provides a wait-free atomic gate around middleware FFI calls:
//! - On the hot path, entering and leaving an FFI call costs two atomic
//!   operations on `STATE` with no locks.
//! - At process exit, our exit hook flips `EXITING_BIT`, wakes every active
//!   [`WaitSet`][crate::WaitSet] via an internal guard condition so threads
//!   blocked in `rcl_wait` return promptly, and waits until all in-flight FFI
//!   calls finish before allowing C/C++ static destructors to run. There is
//!   intentionally no timeout on this wait: returning early while a blocking
//!   call (such as a reliable `KEEP_ALL` `rcl_publish` hitting
//!   `max_blocking_time`) is still inside middleware code would reintroduce
//!   use-after-free. The only exception is an `exit` from inside of an FFI
//!   call, see [`EXIT_INSIDE_CALL`].
//! - Once all calls have finished, the hook stops the threads of the middleware,
//!   which the gate cannot do. They handle messages of other processes, such as
//!   a node that joins. If one arrives while the static destructors run, they
//!   use static data that is already destroyed, or even run code of a library
//!   that `rmw_implementation` has already unloaded. See
//!   [`stop_middleware_threads`].
//! - The gate can also keep other threads out for a moment while the process goes
//!   on, for changes to global data that middleware calls read without a lock.
//!   See [`enter_exclusive`].
//! - On Linux (glibc) and macOS, the hook is registered on the main thread's
//!   TLS destructor list from an initializer section (`.init_array` /
//!   `__DATA,__mod_init_func`), because libc runs exiting-thread TLS
//!   destructors strictly before all `atexit`/`__cxa_atexit` handlers
//!   regardless of when middleware statics were lazily constructed.
//! - A bounded set of `Once`-gated `atexit` registrations acts as the primary
//!   hook on Windows (where EXE `atexit` runs strictly before `ExitProcess`
//!   and DLL `DLL_PROCESS_DETACH` destructors) and as a best-effort fallback
//!   on Unix when a non-main thread calls `std::process::exit()` or `rclrs` is
//!   `dlopen`ed from a worker thread (best-effort because statics lazily
//!   constructed after the last fallback registration can still run first on
//!   the LIFO `atexit` stack).
//! - Once exit has started, background threads park on non-`Drop` FFI calls
//!   (and `Drop` impls skip `rcl_*_fini`), while the exiting thread itself
//!   never parks: fallible calls return [`RclReturnCode::AlreadyShutdown`],
//!   and infallible getters (`topic_name`, `domain_id`, `qos`, `count`,
//!   `get_status`, `GuardCondition::new`) return safe default/empty fallbacks.

use std::{
    cell::Cell,
    ffi::CStr,
    marker::PhantomData,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Condvar, Mutex, Once, Weak,
    },
    time::{Duration, Instant},
};

use crate::{
    rcl_bindings::*, ContextHandle, NodeHandle, RclReturnCode, RclrsError, ToResult,
    ENTITY_LIFECYCLE_MUTEX,
};

const EXITING_BIT: usize = 1 << (usize::BITS - 1);
const PAUSED_BIT: usize = 1 << (usize::BITS - 2);
const IN_FLIGHT_MASK: usize = !(EXITING_BIT | PAUSED_BIT);

/// The lower bits count in-flight middleware FFI calls.
/// The MSB (`EXITING_BIT`) is set once process exit has started, and the bit
/// below it (`PAUSED_BIT`) while an [`ExclusiveMiddlewareGuard`] exists.
static STATE: AtomicUsize = AtomicUsize::new(0);

/// Ensures only one thread executes the exit quiesce sequence.
static EXIT_INITIATED: AtomicBool = AtomicBool::new(false);

/// Set once `quiesce_for_exit` has woken all wait sets and observed zero
/// in-flight FFI calls.
static QUIESCED: AtomicBool = AtomicBool::new(false);

/// Set when a thread calls `exit` while it is inside of an FFI call.
///
/// Middleware can do that itself. Fast DDS calls `exit(1)` if the domain ID is
/// too high, in the middle of `rcl_node_init`. Such a call never returns, so
/// the locks that `rclrs` holds around it (such as `ENTITY_LIFECYCLE_MUTEX`)
/// are never released. Other in-flight calls may wait for these locks forever,
/// so the exiting thread must not wait forever for those calls.
static EXIT_INSIDE_CALL: AtomicBool = AtomicBool::new(false);

/// How long to wait for other in-flight FFI calls if [`EXIT_INSIDE_CALL`] is set.
///
/// This is long enough for calls that do not wait for a lock. `rcl_wait` is
/// woken up, and `rcl_publish` blocks for 100 ms by default.
const EXIT_INSIDE_CALL_TIMEOUT: Duration = Duration::from_secs(1);

/// Non-zero OS thread identifier of the thread running `quiesce_for_exit`.
///
/// We deliberately use the OS thread ID rather than `std::thread::current().id()`
/// because our exit hook runs during libc TLS teardown, after Rust's own
/// `thread_local!` storage for the exiting thread has already been destroyed.
static EXITING_THREAD_ID: AtomicUsize = AtomicUsize::new(0);

/// Cold-path lock and condition variable used only during process exit and
/// while other calls are paused.
static QUIESCE_LOCK: Mutex<()> = Mutex::new(());
static QUIESCE_CV: Condvar = Condvar::new();

/// Active wait-set wake-up guard conditions triggered when process exit begins
/// or other calls are paused.
static ACTIVE_WAIT_SETS: Mutex<Vec<Weak<ExitWakeup>>> = Mutex::new(Vec::new());

/// Nodes that have been initialized and not yet finalized.
///
/// Whoever removes a node from this list has to finalize it. That is normally
/// the `Drop` impl of [`NodeHandle`], and `quiesce_for_exit` for the nodes that
/// are left at process exit. The list owns its entries, because a `NodeHandle`
/// that is dropped after exit has started leaves the finalizing to the hook.
static LIVE_NODES: Mutex<Vec<LiveNode>> = Mutex::new(Vec::new());

/// Contexts that have been initialized and not yet finalized.
///
/// Works like [`LIVE_NODES`]. A context is normally removed by the `Drop` impl
/// of [`LiveContext`][crate::context::LiveContext], and by `quiesce_for_exit`
/// if it is left at process exit.
static LIVE_CONTEXTS: Mutex<Vec<Arc<Mutex<rcl_context_t>>>> = Mutex::new(Vec::new());

thread_local! {
    /// Re-entrancy depth of active [`MiddlewareGuard`]s on the current thread.
    ///
    /// Because `Cell<usize>` has no destructor and is `const`-initialized, this
    /// TLS slot never allocates, never registers a TLS destructor, and remains
    /// accessible even during libc TLS teardown and `atexit`.
    ///
    /// Re-entrancy is critical: if a thread already holds an outer
    /// `MiddlewareGuard` (pinning `in_flight >= 1`, so `quiesce_for_exit` is
    /// waiting on it and middleware statics have NOT run yet) and calls a
    /// nested guarded helper (e.g. `Context::new` -> `LoggingLifecycle::new`,
    /// `NodeOptions::build` -> `ServiceState::create`, or `log_error!` inside
    /// a guarded block), the inner `enter()` must NOT block or park while the
    /// outer guard is held, as doing so would deadlock `quiesce_for_exit`.
    static NESTED_DEPTH: Cell<usize> = const { Cell::new(0) };
}

/// RAII guard representing one in-flight middleware FFI call.
///
/// While at least one `MiddlewareGuard` is alive, `quiesce_for_exit` will wait
/// before returning control to libc/C++ static destructors.
///
/// Never hold a `MiddlewareGuard` across user callbacks or long-lived user
/// objects: a callback calling `std::process::exit()` on the same thread would
/// self-deadlock waiting for its own guard to drop.
pub(crate) struct MiddlewareGuard {
    is_outer: bool,
    // Prevent sending across threads because `NESTED_DEPTH` is thread-local.
    _not_send: PhantomData<*const ()>,
}

impl Drop for MiddlewareGuard {
    #[inline]
    fn drop(&mut self) {
        NESTED_DEPTH.with(|depth| {
            let current = depth.get();
            debug_assert!(current > 0);
            depth.set(current - 1);
        });
        if self.is_outer {
            release_one();
        }
    }
}

/// RAII guard that keeps every other thread out of middleware FFI calls.
///
/// Like any [`MiddlewareGuard`], it also counts as an in-flight call itself.
pub(crate) struct ExclusiveMiddlewareGuard {
    /// `false` if the current thread was already inside of an FFI call.
    is_exclusive: bool,
    /// Released after the `Drop` impl has ended the pause.
    _guard: MiddlewareGuard,
    /// The wait sets that were woken up for the pause. These can be the last
    /// references, so they are dropped at the very end. Finalizing a guard
    /// condition and maybe its context takes locks and other middleware calls.
    woken_wait_sets: Vec<Arc<ExitWakeup>>,
}

impl Drop for ExclusiveMiddlewareGuard {
    fn drop(&mut self) {
        if self.is_exclusive {
            STATE.fetch_and(!PAUSED_BIT, Ordering::SeqCst);
            let _lock = QUIESCE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
            QUIESCE_CV.notify_all();
        }
    }
}

#[inline]
fn release_one() {
    let prev = STATE.fetch_sub(1, Ordering::SeqCst);
    // At exit the last call has to wake up the waiting thread. During a pause it
    // is the second to last, because the pausing thread is in a call too.
    let is_awaited = (prev & EXITING_BIT != 0 && prev & IN_FLIGHT_MASK == 1)
        || (prev & PAUSED_BIT != 0 && prev & IN_FLIGHT_MASK == 2);
    if is_awaited {
        keep_exit_hook_linked();
        let _lock = QUIESCE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        QUIESCE_CV.notify_all();
    }
}

/// Returns `true` once process exit has started.
#[inline]
pub(crate) fn is_exiting() -> bool {
    STATE.load(Ordering::Acquire) & EXITING_BIT != 0
}

/// Attempt to enter a middleware FFI section.
///
/// Returns `None` once process exit has started without parking the calling
/// thread. Waits while another thread has an [`ExclusiveMiddlewareGuard`], which
/// is only a short time. Intended for `Drop` implementations (which should skip
/// `rcl_*_fini` during exit) and [`Context::ok`][crate::Context::ok].
#[inline]
pub(crate) fn try_enter() -> Option<MiddlewareGuard> {
    let already_inside = NESTED_DEPTH.with(|depth| {
        let current = depth.get();
        if current > 0 {
            depth.set(current + 1);
            true
        } else {
            false
        }
    });
    if already_inside {
        return Some(MiddlewareGuard {
            is_outer: false,
            _not_send: PhantomData,
        });
    }

    loop {
        let state = STATE.load(Ordering::Acquire);
        if state & EXITING_BIT != 0 {
            return None;
        }
        if state & PAUSED_BIT != 0 {
            wait_while_paused();
            continue;
        }

        let prev = STATE.fetch_add(1, Ordering::SeqCst);
        if prev & (EXITING_BIT | PAUSED_BIT) == 0 {
            debug_assert!(
                prev < IN_FLIGHT_MASK,
                "in-flight middleware call counter overflow"
            );
            break;
        }
        release_one();
    }

    NESTED_DEPTH.with(|depth| depth.set(1));
    Some(MiddlewareGuard {
        is_outer: true,
        _not_send: PhantomData,
    })
}

/// Enter a middleware FFI section, and keep every other thread out of them.
///
/// This is for functions that change global data which other middleware calls
/// read without a lock, such as the logger levels of `rcutils`. New calls wait
/// until the guard is dropped, and this function waits for the calls that are
/// already in flight. Threads that are blocked in `rcl_wait` are woken up for
/// that, and [`WaitSet::wait`][crate::WaitSet::wait] goes back to waiting
/// afterwards.
///
/// The threads of the middleware itself do not use the gate, so this does not
/// stop them.
///
/// Call this before locking anything, because a call in flight may wait for the
/// same lock. If the current thread is already inside of an FFI call, other
/// threads are not kept out. Two threads in that situation would wait for each
/// other forever.
///
/// Once process exit has started, this behaves like [`enter_or_park`].
pub(crate) fn enter_exclusive() -> Option<ExclusiveMiddlewareGuard> {
    if NESTED_DEPTH.with(|depth| depth.get() > 0) {
        return try_enter().map(|guard| ExclusiveMiddlewareGuard {
            is_exclusive: false,
            _guard: guard,
            woken_wait_sets: Vec::new(),
        });
    }

    // Start the pause and count this thread in a single step. That way two
    // threads that want to pause never wait for each other.
    let mut state = STATE.load(Ordering::Acquire);
    loop {
        if state & EXITING_BIT != 0 {
            park_if_not_exiting_thread();
            return None;
        }
        if state & PAUSED_BIT != 0 {
            wait_while_paused();
            state = STATE.load(Ordering::Acquire);
            continue;
        }

        let paused = (state | PAUSED_BIT) + 1;
        match STATE.compare_exchange_weak(state, paused, Ordering::SeqCst, Ordering::Acquire) {
            Ok(_) => break,
            Err(actual) => state = actual,
        }
    }
    NESTED_DEPTH.with(|depth| depth.set(1));
    let mut guard = ExclusiveMiddlewareGuard {
        is_exclusive: true,
        _guard: MiddlewareGuard {
            is_outer: true,
            _not_send: PhantomData,
        },
        woken_wait_sets: Vec::new(),
    };

    if state & IN_FLIGHT_MASK > 0 {
        guard.woken_wait_sets = wake_wait_sets();

        let mut lock = QUIESCE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        while STATE.load(Ordering::SeqCst) & IN_FLIGHT_MASK > 1 {
            lock = QUIESCE_CV.wait(lock).unwrap_or_else(|e| e.into_inner());
        }
    }
    Some(guard)
}

/// Blocks while another thread has an [`ExclusiveMiddlewareGuard`].
#[cold]
fn wait_while_paused() {
    let mut lock = QUIESCE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    while STATE.load(Ordering::SeqCst) & PAUSED_BIT != 0 {
        lock = QUIESCE_CV.wait(lock).unwrap_or_else(|e| e.into_inner());
    }
}

/// Enter a fallible middleware FFI section.
///
/// Once process exit has started:
/// - Background threads park indefinitely so they cannot race with C++ static
///   destructors, burn CPU in tight loops, or trigger spurious `.unwrap()`
///   panics / `SIGABRT` under `panic = "abort"` during normal shutdown.
/// - The exiting thread itself never parks (e.g., if called from a later
///   `atexit` handler or C++ destructor) and receives
///   [`RclReturnCode::AlreadyShutdown`].
#[inline]
pub(crate) fn enter() -> Result<MiddlewareGuard, RclrsError> {
    if let Some(guard) = try_enter() {
        return Ok(guard);
    }
    park_if_not_exiting_thread();
    Err(exiting_error())
}

/// Enter an infallible non-`Drop` middleware FFI section.
///
/// Background threads park once process exit has started; the exiting thread
/// itself receives `None` so it can return a safe fallback without deadlocking.
#[inline]
pub(crate) fn enter_or_park() -> Option<MiddlewareGuard> {
    if let Some(guard) = try_enter() {
        return Some(guard);
    }
    park_if_not_exiting_thread();
    None
}

/// Park forever if called from a thread other than the exiting thread.
#[cold]
pub(crate) fn park_if_not_exiting_thread() {
    if current_os_thread_id() != EXITING_THREAD_ID.load(Ordering::Acquire) {
        loop {
            // Use `sleep` instead of `thread::park` so this does not touch
            // Rust's thread-local storage if a background thread is already
            // tearing down its own TLS.
            std::thread::sleep(Duration::from_secs(3600));
        }
    }
}

/// Error returned on the exiting thread if a fallible middleware operation is
/// invoked after process exit has begun.
#[cold]
pub(crate) fn exiting_error() -> RclrsError {
    RclrsError::RclError {
        code: RclReturnCode::AlreadyShutdown,
        msg: None,
    }
}

/// Internal guard condition owned by each [`WaitSet`][crate::WaitSet] so
/// `quiesce_for_exit` and [`enter_exclusive`] can immediately wake threads
/// blocked in `rcl_wait`.
pub(crate) struct ExitWakeup {
    /// Boxed so the `rcl_guard_condition_t` address stored in `rcl_wait_set_t`
    /// remains stable for the lifetime of the `WaitSet`.
    guard_condition: Mutex<Option<Box<rcl_guard_condition_t>>>,
    /// Keeps `rcl_context_t` alive at least as long as `guard_condition`.
    #[allow(dead_code)]
    context_handle: Arc<ContextHandle>,
}

impl ExitWakeup {
    /// Creates and registers a new wake-up guard condition for a `WaitSet`.
    ///
    /// Caller must hold a [`MiddlewareGuard`].
    pub(crate) fn new(context_handle: &Arc<ContextHandle>) -> Result<Arc<Self>, RclrsError> {
        let mut guard_condition = Box::new(unsafe {
            // SAFETY: Getting a zero-initialized value is always safe.
            rcl_get_zero_initialized_guard_condition()
        });
        {
            let mut rcl_context = context_handle.rcl_context.lock().unwrap();
            let _lifecycle_lock = ENTITY_LIFECYCLE_MUTEX.lock().unwrap();
            unsafe {
                // SAFETY: The context is valid, the guard condition is
                // zero-initialized, and `ENTITY_LIFECYCLE_MUTEX` is held.
                rcl_guard_condition_init(
                    &mut *guard_condition,
                    &mut *rcl_context,
                    rcl_guard_condition_get_default_options(),
                )
                .ok()?;
            }
        }

        let wakeup = Arc::new(Self {
            guard_condition: Mutex::new(Some(guard_condition)),
            context_handle: Arc::clone(context_handle),
        });

        let mut list = ACTIVE_WAIT_SETS.lock().unwrap_or_else(|e| e.into_inner());
        list.retain(|weak| weak.strong_count() > 0);
        list.push(Arc::downgrade(&wakeup));

        Ok(wakeup)
    }

    /// Registers this internal guard condition with `rcl_wait_set`.
    ///
    /// Caller must hold a [`MiddlewareGuard`] and ensure `self` outlives
    /// `rcl_wait_set`.
    pub(crate) fn add_to_wait_set(
        &self,
        rcl_wait_set: &mut rcl_wait_set_t,
    ) -> Result<(), RclrsError> {
        let guard = self.guard_condition.lock().unwrap();
        if let Some(gc) = guard.as_deref() {
            let mut index = 0;
            unsafe {
                // SAFETY: `gc` is heap-allocated inside a `Box` and owned by
                // this `ExitWakeup`, which outlives `rcl_wait_set`.
                rcl_wait_set_add_guard_condition(rcl_wait_set, gc, &mut index).ok()?;
            }
        }
        Ok(())
    }

    /// Returns whether this guard condition ended the last `rcl_wait`.
    ///
    /// `rcl_wait_set` must be the wait set that this was added to. This has to be
    /// the first guard condition that was added.
    pub(crate) fn has_ended_wait(&self, rcl_wait_set: &rcl_wait_set_t) -> bool {
        // SAFETY: `guard_conditions` is an array with at least one element, the
        // one of `self`. `rcl_wait` sets it to null if it was not triggered.
        unsafe { !(*rcl_wait_set.guard_conditions).is_null() }
    }

    fn trigger(&self) {
        let mut guard = self
            .guard_condition
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(gc) = guard.as_deref_mut() {
            unsafe {
                // SAFETY: Called before middleware destructors run, while
                // `Arc<ExitWakeup>` keeps both the guard condition and its
                // `ContextHandle` alive.
                let _ = rcl_trigger_guard_condition(gc);
            }
        }
    }
}

impl Drop for ExitWakeup {
    fn drop(&mut self) {
        let Some(_gate) = try_enter() else {
            return;
        };
        let mut guard = self
            .guard_condition
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(mut gc) = guard.take() {
            let _lifecycle_lock = ENTITY_LIFECYCLE_MUTEX
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            unsafe {
                // SAFETY: `gc` was initialized by `rcl_guard_condition_init`
                // and `context_handle` is dropped after this `Drop` impl.
                rcl_guard_condition_fini(&mut *gc);
            }
        }
    }
}

/// Everything that is needed to finalize a node without its [`NodeHandle`].
pub(crate) struct LiveNode {
    rcl_node: Arc<Mutex<rcl_node_t>>,
    #[cfg(not(ros_distro = "humble"))]
    rosout_initialized: Arc<AtomicBool>,
    /// Keeps `rcl_context_t` alive until the node is finalized.
    context_handle: Arc<ContextHandle>,
}

impl LiveNode {
    /// The node of `handle` must be initialized.
    pub(crate) fn new(handle: &NodeHandle) -> Self {
        Self {
            rcl_node: Arc::clone(&handle.rcl_node),
            #[cfg(not(ros_distro = "humble"))]
            rosout_initialized: Arc::clone(&handle.rosout_initialized),
            context_handle: Arc::clone(&handle.context_handle),
        }
    }

    /// Finalizes the node.
    ///
    /// Caller must hold a [`MiddlewareGuard`], or be the exit hook after all
    /// in-flight middleware calls have finished.
    pub(crate) fn finalize(&self) {
        // A poisoned lock does not matter here, the node has to go either way.
        let _context_lock = self
            .context_handle
            .rcl_context
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut rcl_node = self.rcl_node.lock().unwrap_or_else(|e| e.into_inner());
        let _lifecycle_lock = ENTITY_LIFECYCLE_MUTEX
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        // The rosout publisher must be finalized before the node. On Humble,
        // rcl does this by itself.
        #[cfg(not(ros_distro = "humble"))]
        if self.rosout_initialized.load(Ordering::Acquire) {
            // SAFETY: The node is initialized and has a rosout publisher. The
            // entity lifecycle mutex protects the global state of the rmw.
            unsafe { rcl_logging_rosout_fini_publisher_for_node(&mut *rcl_node) };
        }

        // SAFETY: The node is initialized, and it is finalized only once because
        // `self` was taken out of `LIVE_NODES`. The entity lifecycle mutex
        // protects the global state of the rmw.
        unsafe { rcl_node_fini(&mut *rcl_node) };
    }
}

/// Registers an initialized node, so that it is finalized at process exit if it
/// is still alive.
///
/// Caller must hold a [`MiddlewareGuard`].
pub(crate) fn register_live_node(node: LiveNode) {
    LIVE_NODES
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push(node);
}

/// Takes a node out of the list of live nodes. The caller has to finalize it.
pub(crate) fn take_live_node(rcl_node: &Arc<Mutex<rcl_node_t>>) -> Option<LiveNode> {
    let mut nodes = LIVE_NODES.lock().unwrap_or_else(|e| e.into_inner());
    let index = nodes
        .iter()
        .position(|node| Arc::ptr_eq(&node.rcl_node, rcl_node))?;
    Some(nodes.swap_remove(index))
}

/// Registers an initialized context, so that it is shut down at process exit if
/// it is still alive.
///
/// Caller must hold a [`MiddlewareGuard`].
pub(crate) fn register_live_context(rcl_context: Arc<Mutex<rcl_context_t>>) {
    LIVE_CONTEXTS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push(rcl_context);
}

/// Removes a context from the list of live contexts. The caller has to finalize
/// it.
///
/// Caller must hold a [`MiddlewareGuard`].
pub(crate) fn unregister_live_context(rcl_context: &Arc<Mutex<rcl_context_t>>) {
    LIVE_CONTEXTS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .retain(|context| !Arc::ptr_eq(context, rcl_context));
}

/// Stops the threads that the middleware runs for the nodes and contexts that
/// are still alive at process exit.
///
/// How to do that depends on the middleware:
///
/// - With DDS, the threads belong to the participant, which represents the
///   process on the network. Creating the first node of a context creates it,
///   and finalizing the last one destroys it.
/// - With Zenoh, they belong to the session. It is opened with the context, even
///   if that never gets a node, and only `rcl_shutdown` closes it.
///
/// Must only be called by the exit hook, after all in-flight middleware calls
/// have finished. Publishers and other entities may still exist. Nothing uses
/// them anymore, because the gate is closed.
fn stop_middleware_threads() {
    let nodes = std::mem::take(&mut *LIVE_NODES.lock().unwrap_or_else(|e| e.into_inner()));
    let contexts = std::mem::take(&mut *LIVE_CONTEXTS.lock().unwrap_or_else(|e| e.into_inner()));
    if contexts.is_empty() {
        return;
    }

    let rmw_identifier = rmw_identifier();

    // On Windows, the exit hook can run while the process holds the lock that a
    // new thread needs to start, so waiting for a thread could block forever.
    if cfg!(windows) {
        if rmw_identifier.starts_with(b"rmw_fastrtps") {
            nodes.iter().for_each(LiveNode::finalize);
        }
        return;
    }

    // The thread-local data of the exiting thread can already be destroyed.
    // Zenoh needs it and aborts the process without it, so use a new thread.
    let thread = std::thread::Builder::new().spawn(move || {
        if rmw_identifier == b"rmw_zenoh_cpp" {
            contexts.iter().for_each(shut_down_context);
        } else {
            nodes.iter().for_each(LiveNode::finalize);
        }
    });

    // Without a thread there is nothing left to try. Exiting still works most of
    // the time.
    if let Ok(thread) = thread {
        let _ = thread.join();
    }
}

/// Returns the name of the middleware in use, or an empty string.
fn rmw_identifier() -> &'static [u8] {
    // SAFETY: No preconditions for this function.
    let identifier = unsafe { rmw_get_implementation_identifier() };
    if identifier.is_null() {
        return b"";
    }
    // SAFETY: A non-null identifier is a static null-terminated string.
    unsafe { CStr::from_ptr(identifier) }.to_bytes()
}

/// Shuts down a context, without finalizing it.
///
/// Must only be called for the exit hook, see [`stop_middleware_threads`].
fn shut_down_context(rcl_context: &Arc<Mutex<rcl_context_t>>) {
    let mut rcl_context = rcl_context.lock().unwrap_or_else(|e| e.into_inner());
    let _lifecycle_lock = ENTITY_LIFECYCLE_MUTEX
        .lock()
        .unwrap_or_else(|e| e.into_inner());

    // SAFETY: The context is initialized. The entity lifecycle mutex protects
    // the global state of the rmw.
    unsafe {
        if rcl_context_is_valid(&*rcl_context) {
            rcl_shutdown(&mut *rcl_context);
        }
    }
}

/// Registers an idempotent `atexit` handler once for the given call-site `Once`.
///
/// Called after key one-time middleware initialization points (first context,
/// node, publisher, subscription, client, service, action server/client) so
/// that even if a *non-main* thread calls `std::process::exit()` (bypassing
/// the main thread's TLS destructor on Unix), our `atexit` handler sits above
/// the middleware's lazily-registered `__cxa_atexit` destructors on the LIFO
/// stack. On Windows, EXE `atexit` already runs strictly before `ExitProcess`
/// and all DLL static destructors.
///
/// This cannot cover an exit from a non-main thread while the first node is
/// still being created. The middleware registers its destructors during that
/// call, so they are above every handler that exists at that point.
pub(crate) fn register_atexit_fallback(once: &'static Once) {
    once.call_once(|| {
        keep_exit_hook_linked();
        unsafe {
            let _ = atexit(on_atexit);
        }
    });
}

fn quiesce_for_exit() {
    let this_thread = current_os_thread_id();
    let is_inside_call = NESTED_DEPTH.with(|depth| depth.get() > 0);
    if is_inside_call {
        EXIT_INSIDE_CALL.store(true, Ordering::SeqCst);
    }

    if EXIT_INITIATED.swap(true, Ordering::AcqRel) {
        if EXITING_THREAD_ID.load(Ordering::Acquire) == this_thread {
            return;
        }
        if is_inside_call {
            give_up_call();
        }
        let mut lock = QUIESCE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        while !QUIESCED.load(Ordering::Acquire) {
            lock = QUIESCE_CV.wait(lock).unwrap_or_else(|e| e.into_inner());
        }
        return;
    }

    // Store our OS thread ID before setting EXITING_BIT so any thread observing
    // EXITING_BIT via SeqCst also observes EXITING_THREAD_ID.
    EXITING_THREAD_ID.store(this_thread, Ordering::Release);

    // Block all future middleware FFI entries. SeqCst pairs with `try_enter`
    // and `ExitWakeup::new` so every WaitSet that entered `rcl_wait` before
    // seeing EXITING_BIT is guaranteed to be in `ACTIVE_WAIT_SETS`.
    STATE.fetch_or(EXITING_BIT, Ordering::SeqCst);

    // If one of these is the last reference, dropping it would take
    // `ENTITY_LIFECYCLE_MUTEX`, which this thread may already hold.
    std::mem::forget(wake_wait_sets());

    if is_inside_call {
        give_up_call();
    }

    // Wait until every other thread's in-flight middleware FFI call has
    // returned, or for a limited time if some of them may never return. That
    // can also turn out while waiting, if another thread calls `exit` too.
    let mut deadline = None;
    let mut lock = QUIESCE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    while STATE.load(Ordering::SeqCst) & IN_FLIGHT_MASK > 0 {
        if !EXIT_INSIDE_CALL.load(Ordering::SeqCst) {
            lock = QUIESCE_CV.wait(lock).unwrap_or_else(|e| e.into_inner());
            continue;
        }

        let now = Instant::now();
        let deadline = *deadline.get_or_insert(now + EXIT_INSIDE_CALL_TIMEOUT);
        if now >= deadline {
            break;
        }

        let waited = QUIESCE_CV.wait_timeout(lock, deadline - now);
        lock = waited.unwrap_or_else(|e| e.into_inner()).0;
    }
    drop(lock);

    // A call that never returns may be using the nodes and contexts or hold
    // their locks, so they have to be left alone.
    if !EXIT_INSIDE_CALL.load(Ordering::SeqCst) {
        stop_middleware_threads();
    }

    let _lock = QUIESCE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    QUIESCED.store(true, Ordering::Release);
    QUIESCE_CV.notify_all();
}

/// Wakes up every thread that is blocked in `rcl_wait`.
///
/// This also ends the next `rcl_wait` of wait sets that are not waiting right
/// now, because a guard condition stays triggered until something waits for it.
///
/// Returns the references that were needed for that, so that the caller can
/// decide when it is safe to drop them.
fn wake_wait_sets() -> Vec<Arc<ExitWakeup>> {
    // Take a snapshot, so that `ACTIVE_WAIT_SETS` is not locked across FFI calls.
    let wakeups: Vec<Arc<ExitWakeup>> = {
        let mut list = ACTIVE_WAIT_SETS.lock().unwrap_or_else(|e| e.into_inner());
        let mut strong = Vec::with_capacity(list.len());
        list.retain(|weak| {
            if let Some(arc) = weak.upgrade() {
                strong.push(arc);
                true
            } else {
                false
            }
        });
        strong
    };
    for wakeup in &wakeups {
        wakeup.trigger();
    }
    wakeups
}

/// Stops counting the FFI call that the current thread is inside of.
///
/// Only for a thread that has called `exit`. It never returns to that call, so
/// its [`MiddlewareGuard`] is never dropped and nobody should wait for it.
fn give_up_call() {
    STATE.fetch_sub(1, Ordering::SeqCst);

    // Always notify, because the waiting thread also has to see
    // `EXIT_INSIDE_CALL`.
    let _lock = QUIESCE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    QUIESCE_CV.notify_all();
}

unsafe extern "C" fn on_atexit() {
    quiesce_for_exit();
}

#[cfg(any(all(target_os = "linux", target_env = "gnu"), target_os = "macos"))]
unsafe extern "C" fn on_main_thread_tls_exit(_: *mut std::ffi::c_void) {
    quiesce_for_exit();
}

// ============================================================================
// Platform-specific OS thread ID and pre-`atexit` main-thread TLS hook
// ============================================================================

#[cfg(all(target_os = "linux", target_env = "gnu"))]
mod platform {
    use super::on_main_thread_tls_exit;
    use std::{ffi::c_void, os::raw::c_int};

    extern "C" {
        fn __cxa_thread_atexit_impl(
            func: unsafe extern "C" fn(*mut c_void),
            obj: *mut c_void,
            dso_symbol: *mut c_void,
        ) -> c_int;
        fn getpid() -> i32;
        fn gettid() -> i32;
        fn pthread_self() -> usize;
        pub(super) fn atexit(func: unsafe extern "C" fn()) -> c_int;
    }

    pub(super) fn current_os_thread_id() -> usize {
        // SAFETY: `pthread_self` has no preconditions and never fails.
        let id = unsafe { pthread_self() };
        if id == 0 {
            1
        } else {
            id
        }
    }

    unsafe extern "C" fn register_main_thread_exit_hook() {
        // On Linux the main thread always has tid == pid. Skip registration if
        // `rclrs` was `dlopen`ed from a worker thread so that thread exiting
        // does not prematurely trigger process-exit quiescing.
        unsafe {
            if gettid() == getpid() {
                // Pass our own function pointer as `dso_symbol` so glibc pins this
                // DSO if `rclrs` is inside a dynamically loaded shared library.
                let _ = __cxa_thread_atexit_impl(
                    on_main_thread_tls_exit,
                    std::ptr::null_mut(),
                    on_main_thread_tls_exit as *mut c_void,
                );
            }
        }
    }

    #[used]
    #[link_section = ".init_array"]
    static INIT_EXIT_HOOK: unsafe extern "C" fn() = register_main_thread_exit_hook;

    pub(super) fn keep_exit_hook_linked() {
        let _ = std::hint::black_box(&INIT_EXIT_HOOK);
    }
}

#[cfg(target_os = "macos")]
mod platform {
    use super::on_main_thread_tls_exit;
    use std::{ffi::c_void, os::raw::c_int};

    extern "C" {
        fn _tlv_atexit(dtor: unsafe extern "C" fn(*mut c_void), arg: *mut c_void);
        fn pthread_main_np() -> c_int;
        fn pthread_self() -> usize;
        pub(super) fn atexit(func: unsafe extern "C" fn()) -> c_int;
    }

    pub(super) fn current_os_thread_id() -> usize {
        let id = unsafe { pthread_self() };
        if id == 0 {
            1
        } else {
            id
        }
    }

    unsafe extern "C" fn register_main_thread_exit_hook() {
        unsafe {
            if pthread_main_np() != 0 {
                _tlv_atexit(on_main_thread_tls_exit, std::ptr::null_mut());
            }
        }
    }

    #[used]
    #[link_section = "__DATA,__mod_init_func"]
    static INIT_EXIT_HOOK: unsafe extern "C" fn() = register_main_thread_exit_hook;

    pub(super) fn keep_exit_hook_linked() {
        let _ = std::hint::black_box(&INIT_EXIT_HOOK);
    }
}

#[cfg(target_os = "windows")]
mod platform {
    use std::os::raw::c_int;

    extern "C" {
        pub(super) fn atexit(func: unsafe extern "C" fn()) -> c_int;
    }

    extern "system" {
        fn GetCurrentThreadId() -> u32;
    }

    pub(super) fn current_os_thread_id() -> usize {
        let id = unsafe { GetCurrentThreadId() } as usize;
        if id == 0 {
            1
        } else {
            id
        }
    }

    pub(super) fn keep_exit_hook_linked() {}
}

#[cfg(all(
    unix,
    not(all(target_os = "linux", target_env = "gnu")),
    not(target_os = "macos")
))]
mod platform {
    use std::os::raw::c_int;

    extern "C" {
        fn pthread_self() -> usize;
        pub(super) fn atexit(func: unsafe extern "C" fn()) -> c_int;
    }

    pub(super) fn current_os_thread_id() -> usize {
        let id = unsafe { pthread_self() };
        if id == 0 {
            1
        } else {
            id
        }
    }

    pub(super) fn keep_exit_hook_linked() {}
}

use platform::{atexit, current_os_thread_id, keep_exit_hook_linked};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::*;
    use ros_env::example_interfaces::msg::Empty;
    use std::{
        process::{Command, Stdio},
        thread,
    };

    const CHILD_ENV: &str = "RCLRS_EXIT_UNIT_TEST_CHILD";
    const EXIT_CODE: i32 = 42;

    /// Runs the test with this name again in its own process, which has to end by itself with
    /// [`EXIT_CODE`]. Returns `false` in that process, so that it can go on with the scenario.
    fn exits_in_child_process(test_name: &str) -> bool {
        if std::env::var_os(CHILD_ENV).is_some() {
            return false;
        }

        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test_name])
            .env(CHILD_ENV, "1")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();

        let start = Instant::now();
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if start.elapsed() > Duration::from_secs(20) {
                child.kill().unwrap();
                child.wait().unwrap();
                panic!("the process did not exit");
            }
            thread::sleep(Duration::from_millis(10));
        };

        assert_eq!(status.code(), Some(EXIT_CODE), "{status}");
        true
    }

    /// Starts a thread that is inside of a middleware call most of the time.
    fn create_publishers_in_background() {
        let executor = Context::default().create_basic_executor();
        let node = executor.create_node("exit_inside_call").unwrap();

        thread::spawn(move || {
            let _executor = executor;
            loop {
                let _ = node.create_publisher::<Empty>("exit_inside_call");
            }
        });
    }

    /// Fast DDS calls `exit` itself if the domain ID is too high, while `rclrs` creates a node and
    /// holds its lifecycle lock. The other thread waits for that lock inside of its own call.
    #[test]
    fn exit_inside_call_while_others_wait_for_its_lock() {
        let name = "process_exit::tests::exit_inside_call_while_others_wait_for_its_lock";
        if exits_in_child_process(name) {
            return;
        }

        create_publishers_in_background();
        let _gate = enter().unwrap();
        let _lifecycle_lock = ENTITY_LIFECYCLE_MUTEX.lock().unwrap();
        thread::sleep(Duration::from_millis(50));

        std::process::exit(EXIT_CODE);
    }

    /// Same as above, but another thread has already started to end the process, and waits for the
    /// call to return.
    #[test]
    fn exit_inside_call_while_process_exits() {
        let name = "process_exit::tests::exit_inside_call_while_process_exits";
        if exits_in_child_process(name) {
            return;
        }

        create_publishers_in_background();
        let (sender, receiver) = std::sync::mpsc::channel();
        thread::spawn(move || {
            let _gate = enter().unwrap();
            let _lifecycle_lock = ENTITY_LIFECYCLE_MUTEX.lock().unwrap();
            sender.send(()).unwrap();
            while !is_exiting() {
                thread::yield_now();
            }

            // Not `exit`, because it is undefined what happens if two threads call it. This is what
            // it would run.
            quiesce_for_exit();
            loop {
                thread::park();
            }
        });
        receiver.recv().unwrap();
        thread::sleep(Duration::from_millis(50));

        std::process::exit(EXIT_CODE);
    }
}
