//! Tracks the `rcl` objects of the process and who is using them.

use crate::report::{config, emit, report, violation};
use std::{
    backtrace::Backtrace,
    cell::Cell,
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicI32, AtomicU64, Ordering},
        Arc, LazyLock, Mutex, MutexGuard, Once,
    },
    time::Duration,
};

/// The kinds of `rcl` objects that are tracked.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Kind {
    Context,
    Clock,
    Node,
    Publisher,
    Subscription,
    Client,
    Service,
    GuardCondition,
    Timer,
    WaitSet,
    ActionServer,
    ActionClient,
}

/// How a call uses a resource. Two calls conflict when they overlap on different threads, use
/// the same resource, and at least one of them writes.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Access {
    Read,
    Write,
}
pub use Access::{Read, Write};

/// Something that only some combinations of threads may use at the same time.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum Resource {
    /// The existence of an object. Finalizing writes it, every other use reads it.
    Object(u64),
    /// The mutable state of an object, for functions documented as not thread-safe.
    State(u64),
    /// An `rcutils_hash_map_t`, by address. The logger levels and the `/rosout` publishers are
    /// global hash maps.
    HashMap(usize),
    /// The lazy initialization of a global.
    FirstUse(&'static str),
}

struct Object {
    id: u64,
    kind: Kind,
    /// The objects that this one points to.
    depends_on: Vec<u64>,
    /// Created by `rcl` itself as a part of another object.
    internal: bool,
    created: Backtrace,
}

struct User {
    token: u64,
    thread: i32,
    function: &'static str,
    access: Access,
    /// Where the call comes from. Only known for calls that finalize an object.
    stack: Option<Arc<Backtrace>>,
    /// Set by another thread that found a conflict with this call.
    conflict: Option<String>,
}

#[derive(Default)]
struct State {
    /// The live objects. Objects are identified by their `impl` pointer because Rust moves the
    /// outer struct. Clocks are the exception, since `rcl` keeps the address of the struct.
    objects: HashMap<(Kind, usize), Object>,
    /// Where objects that no longer exist were finalized.
    finalized: HashMap<(Kind, usize), Arc<Backtrace>>,
    users: HashMap<Resource, Vec<User>>,
    /// The entities that were added to each wait set, by the address of their struct.
    wait_sets: HashMap<u64, HashMap<usize, (Kind, usize, u64)>>,
    /// The wait sets that were waited on and not cleared since.
    waited: HashSet<u64>,
    next: u64,
}

static STATE: LazyLock<Mutex<State>> = LazyLock::new(Default::default);

/// The number of hooked calls so far, which also identifies each call.
static TOKEN: AtomicU64 = AtomicU64::new(0);

/// The thread that ends the process, or 0 while the process does not exit.
static EXITING: AtomicI32 = AtomicI32::new(0);

thread_local! {
    /// How many hooked functions this thread is currently inside of.
    static DEPTH: Cell<u32> = const { Cell::new(0) };
    /// How many of those create or finalize an object. Those work on incomplete objects.
    static LIFECYCLE_DEPTH: Cell<u32> = const { Cell::new(0) };
    static RANDOM: Cell<u64> = const { Cell::new(0) };
}

fn state() -> MutexGuard<'static, State> {
    STATE.lock().unwrap_or_else(|e| e.into_inner())
}

fn thread() -> i32 {
    // SAFETY: gettid has no preconditions.
    unsafe { libc::gettid() }
}

/// Reads the key of an object from a pointer to its `rcl` struct. Returns `None` for null
/// pointers and for zero-initialized structs, which `rcl` rejects itself.
pub fn key(kind: Kind, object: usize) -> Option<usize> {
    if object == 0 || kind == Kind::Clock {
        return (object != 0).then_some(object);
    }
    // The position of the impl pointer, in words. Nodes and guard conditions start with a pointer
    // to their context, contexts with their arguments, and wait sets with six pairs of an array
    // and its size.
    let offset = match kind {
        Kind::Context | Kind::Node | Kind::GuardCondition => 1,
        Kind::WaitSet => 12,
        _ => 0,
    };
    // SAFETY: The caller is about to pass this pointer to rcl, which reads the same field.
    let pointer = unsafe { *(object as *const usize).add(offset) };
    (pointer != 0).then_some(pointer)
}

/// A call into `rcl` that is in progress.
pub struct Call {
    function: &'static str,
    token: u64,
    resources: Vec<Resource>,
    stack: Option<Arc<Backtrace>>,
    is_lifecycle: bool,
}

impl Call {
    pub fn new(function: &'static str) -> Self {
        // The thread that exits may call rcl. It also runs the exit handlers of ROS itself, such as
        // the one that unloads the logging library since Lyrical.
        let exiting = EXITING.load(Ordering::Relaxed);
        let is_background = exiting != 0 && exiting != thread();
        // Creating a clock only fills in a struct, it uses nothing that exit tears down.
        let is_harmless = function == "rcl_clock_init";
        if is_background && !is_harmless && DEPTH.get() == 0 {
            violation(
                &format!("{function} called on a background thread while the process exits"),
                &[("call", &Backtrace::force_capture())],
            );
        }

        crate::crash::install();

        // Registered before any other exit handler, so the summary comes last.
        static SUMMARY: Once = Once::new();
        extern "C" fn summary() {
            crate::report::summary(TOKEN.load(Ordering::Relaxed), state().next);
        }
        // SAFETY: The handler does not unwind.
        SUMMARY.call_once(|| unsafe {
            libc::atexit(summary);
        });

        DEPTH.set(DEPTH.get() + 1);
        Self {
            function,
            token: TOKEN.fetch_add(1, Ordering::Relaxed),
            resources: Vec::new(),
            stack: None,
            is_lifecycle: false,
        }
    }

    /// Marks this call as one that creates an object.
    pub fn init(mut self) -> Self {
        self.enter_lifecycle();
        self
    }

    fn enter_lifecycle(&mut self) {
        self.is_lifecycle = true;
        LIFECYCLE_DEPTH.set(LIFECYCLE_DEPTH.get() + 1);
    }

    /// Records that this call uses an object, which must still exist.
    pub fn uses(mut self, kind: Kind, object: usize) -> Self {
        if let Some(id) = self.live(kind, object) {
            self.acquire(Resource::Object(id), Read);
        }
        self
    }

    /// Records that this call changes an object in a way that is not thread-safe.
    pub fn changes(mut self, kind: Kind, object: usize) -> Self {
        if let Some(id) = self.live(kind, object) {
            self.acquire(Resource::Object(id), Read);
            self.acquire(Resource::State(id), Write);
        }
        self
    }

    pub fn resource(mut self, resource: Resource, access: Access) -> Self {
        self.acquire(resource, access);
        self
    }

    /// Records that this call finalizes an object, which nothing may point to anymore.
    pub fn finalizes(mut self, kind: Kind, object: usize) -> Self {
        let Some(key) = key(kind, object) else {
            return self;
        };
        let stack = Arc::new(Backtrace::force_capture());
        self.stack = Some(Arc::clone(&stack));
        let mut state = state();

        // Forget the object before it is freed. Its address can be reused by another thread as
        // soon as rcl frees it.
        let Some(removed) = state.objects.remove(&(kind, key)) else {
            return self;
        };
        let dependents = state.objects.values().filter(|other| {
            // The parts of a node or context are finalized together with it. Nobody does that
            // for the users of a clock.
            other.depends_on.contains(&removed.id) && (!other.internal || kind == Kind::Clock)
        });
        for other in dependents {
            // rclrs finalizes its nodes on purpose at exit, to stop the threads of the rmw. That
            // is fine as long as nothing uses the nodes afterwards, which is still checked.
            if kind == Kind::Node && is_exit_cleanup(&stack) {
                break;
            }
            violation(
                &format!("{kind:?} finalized while a {:?} still uses it", other.kind),
                &[("finalized", &stack), ("user created", &other.created)],
            );
        }
        state.finalized.insert((kind, key), stack);
        state.wait_sets.remove(&removed.id);
        state.waited.remove(&removed.id);
        drop(state);

        self.acquire(Resource::Object(removed.id), Write);
        self.enter_lifecycle();
        self
    }

    /// Records that a wait set is cleared.
    pub fn clears(self, wait_set: usize) -> Self {
        if let Some(id) = self.live(Kind::WaitSet, wait_set) {
            let mut state = state();
            state.waited.remove(&id);
            state.wait_sets.remove(&id);
        }
        self.changes(Kind::WaitSet, wait_set)
    }

    /// Checks the entities of a wait set before waiting on them.
    pub fn waits(mut self, wait_set: usize) -> Self {
        let Some(id) = self.live(Kind::WaitSet, wait_set) else {
            return self;
        };
        self.acquire(Resource::Object(id), Read);
        self.acquire(Resource::State(id), Write);

        // Collect the entities first, because acquiring locks the state again.
        let mut entities = Vec::new();
        let mut state = state();
        if !state.waited.insert(id) {
            violation(
                "rcl_wait on a wait set that was not cleared since the last wait",
                &[("wait", &Backtrace::force_capture())],
            );
        }
        let added = state.wait_sets.get(&id);
        for group in 0..5 {
            // SAFETY: The struct starts with pairs of an array and its size, and the wait set
            // is valid because it is live.
            let (array, size) = unsafe {
                let fields = (wait_set as *const usize).add(group * 2);
                (*fields as *const usize, *fields.add(1))
            };
            for index in 0..size {
                // SAFETY: The array has `size` elements.
                let entity = unsafe { *array.add(index) };
                let Some((kind, key, entity_id)) = added.and_then(|a| a.get(&entity)) else {
                    continue;
                };
                match state.objects.get(&(*kind, *key)) {
                    Some(object) if object.id == *entity_id => entities.push(object.id),
                    _ => violation(
                        &format!("rcl_wait on a {kind:?} that was already finalized"),
                        &[("wait", &Backtrace::force_capture())],
                    ),
                }
            }
        }
        drop(state);

        for entity in entities {
            self.acquire(Resource::Object(entity), Read);
        }
        self
    }

    /// Chooses whether this call returns an error instead of running, and which one.
    ///
    /// Only calls that come straight from `rclrs` fail. What `rcl` does with errors of its own
    /// functions is not tested here.
    pub fn fault(&self) -> Option<usize> {
        let config = config();
        if config.fail_percent == 0 || DEPTH.get() != 1 {
            return None;
        }
        let is_chosen = if config.fail_only.is_empty() {
            can_fail(self.function)
        } else {
            config.fail_only.iter().any(|name| name == self.function)
        };
        if !is_chosen || (random() >> 8) % 100 >= config.fail_percent {
            return None;
        }

        // This one returns a pointer, which is null if it fails.
        if self.function == "rcl_action_accept_new_goal" {
            emit(&format!("injected: {} returns null\n", self.function));
            return Some(0);
        }

        // RCL_RET_ERROR and RCL_RET_BAD_ALLOC, which every function can return.
        let mut errors = vec![1, 10];
        // There was nothing to take after all. The rmw may wake up for nothing. The one for
        // actions is 4201 since Kilted.
        errors.extend(match self.function {
            "rcl_take" | "rcl_take_serialized_message" | "rcl_take_loaned_message" => Some(401),
            "rcl_take_response" | "rcl_take_response_with_info" => Some(501),
            "rcl_take_request" | "rcl_take_request_with_info" => Some(601),
            name if name.starts_with("rcl_action_take_") => Some(2201),
            _ => None,
        });
        let error = errors[(random() >> 8) as usize % errors.len()];
        emit(&format!("injected: {} returns {error}\n", self.function));
        Some(error)
    }

    /// Runs the real function, after a random delay that gives other threads time to conflict.
    pub fn run(&self, real: impl FnOnce() -> usize) -> usize {
        // Without resources there is nothing that another thread could conflict with.
        if !self.resources.is_empty() {
            delay();
        }
        real()
    }

    fn live(&self, kind: Kind, object: usize) -> Option<u64> {
        let key = key(kind, object)?;
        let state = state();
        if let Some(object) = state.objects.get(&(kind, key)) {
            return Some(object.id);
        }
        if LIFECYCLE_DEPTH.get() == 0 {
            if let Some(finalized) = state.finalized.get(&(kind, key)) {
                violation(
                    &format!("{} uses a finalized {kind:?}", self.function),
                    &[
                        ("use", &Backtrace::force_capture()),
                        ("finalized", finalized),
                    ],
                );
            }
        }
        None
    }

    fn acquire(&mut self, resource: Resource, access: Access) {
        let me = thread();
        let mut state = state();
        let users = state.users.entry(resource).or_default();
        for user in users.iter_mut() {
            if user.thread != me && (access == Write || user.access == Write) {
                // Sort the names so that both orders count as the same violation.
                let mut names = [self.function, user.function];
                names.sort();
                let what = match resource {
                    Resource::Object(_) => "an object being finalized",
                    Resource::State(_) => "the state of an object",
                    Resource::HashMap(_) => "a hash map",
                    Resource::FirstUse(what) => what,
                };
                let title = format!("{} and {} overlap on {what}", names[0], names[1]);
                // Do not abort yet, so that the other thread can add its stack.
                report(&title, &[("this thread", &Backtrace::force_capture())]);
                user.conflict = Some(title);
            }
        }
        users.push(User {
            token: self.token,
            thread: me,
            function: self.function,
            access,
            stack: self.stack.clone(),
            conflict: None,
        });
        self.resources.push(resource);
    }
}

impl Drop for Call {
    fn drop(&mut self) {
        let mut conflicts = Vec::new();
        {
            let mut state = state();
            for resource in &self.resources {
                let Some(users) = state.users.get_mut(resource) else {
                    continue;
                };
                users.retain_mut(|user| {
                    if user.token == self.token {
                        conflicts.extend(user.conflict.take());
                    }
                    user.token != self.token
                });
                if users.is_empty() {
                    state.users.remove(resource);
                }
            }
        }

        // The other thread could only print its own stack, so add the one of this thread.
        for title in conflicts {
            report(
                &format!("other side of: {title}"),
                &[("other thread", &Backtrace::force_capture())],
            );
            if config().abort {
                std::process::abort();
            }
        }

        DEPTH.set(DEPTH.get() - 1);
        if self.is_lifecycle {
            LIFECYCLE_DEPTH.set(LIFECYCLE_DEPTH.get() - 1);
        }
    }
}

/// Starts to track an object that was just initialized.
pub fn created(kind: Kind, object: usize, depends_on: &[(Kind, usize)]) {
    track(kind, object, depends_on, DEPTH.get() > 1);
}

/// Starts to track an object that `rcl` created as a part of another one.
pub fn created_internal(kind: Kind, object: usize, depends_on: &[(Kind, usize)]) {
    track(kind, object, depends_on, true);
}

fn track(kind: Kind, object: usize, depends_on: &[(Kind, usize)], internal: bool) {
    let Some(new_key) = key(kind, object) else {
        return;
    };
    let mut state = state();
    state.next += 1;
    let id = state.next;
    let depends_on = depends_on
        .iter()
        .filter_map(|(kind, object)| {
            let key = key(*kind, *object)?;
            state.objects.get(&(*kind, key)).map(|o| o.id)
        })
        .collect();
    state.finalized.remove(&(kind, new_key));
    state.objects.insert(
        (kind, new_key),
        Object {
            id,
            kind,
            depends_on,
            internal,
            created: Backtrace::force_capture(),
        },
    );
}

/// Remembers which entity a wait set points to.
pub fn added_to_wait_set(wait_set: usize, kind: Kind, entity: usize) {
    let (Some(wait_set), Some(entity_key)) = (key(Kind::WaitSet, wait_set), key(kind, entity))
    else {
        return;
    };
    let mut state = state();
    let ids = (
        state.objects.get(&(Kind::WaitSet, wait_set)).map(|o| o.id),
        state.objects.get(&(kind, entity_key)).map(|o| o.id),
    );
    if let (Some(wait_set), Some(id)) = ids {
        let entities = state.wait_sets.entry(wait_set).or_default();
        entities.insert(entity, (kind, entity_key, id));
    }
}

/// Whether a call comes from the exit hook of `rclrs`. That hook runs on the thread that exits, but
/// stops the threads of the rmw from a thread of its own.
fn is_exit_cleanup(stack: &Backtrace) -> bool {
    let stack = stack.to_string();
    [
        "__run_exit_handlers",
        "process_exit::stop_middleware_threads",
    ]
    .iter()
    .any(|function| stack.contains(function))
}

/// Registers the exit handler. This must run after the rmw registered its own, because exit
/// handlers run in reverse order and the hazard starts when the rmw tears itself down.
pub fn watch_exit() {
    static ONCE: Once = Once::new();
    extern "C" fn on_exit() {
        EXITING.store(thread(), Ordering::Relaxed);

        // Calls that are already running are as dangerous as the ones that start from now on.
        let me = thread();
        let mut running = Vec::new();
        for user in state().users.values_mut().flatten() {
            if user.thread != me {
                let title = format!(
                    "{} still runs on a background thread while the process exits",
                    user.function
                );
                // Makes the other thread print its stack when the call returns.
                user.conflict = Some(title.clone());
                running.push((title, user.stack.clone()));
            }
        }
        for (title, stack) in &running {
            let stack = stack.as_deref().map(|stack| ("running call", stack));
            report(title, stack.as_slice());
        }
        if config().abort && !running.is_empty() {
            std::process::abort();
        }

        // Give the other threads time to start a call, or to print their stack.
        if config().delay_percent > 0 {
            std::thread::sleep(Duration::from_millis(if running.is_empty() {
                20
            } else {
                500
            }));
        }
    }
    ONCE.call_once(|| {
        // SAFETY: The handler does not unwind.
        unsafe { libc::atexit(on_exit) };
    });
}

/// Whether a function can fail although its arguments are valid, and the program can go on.
fn can_fail(function: &str) -> bool {
    // These only check their arguments. Skipping the ones that release something also leaves
    // objects behind that the caller can do nothing about.
    let only_checks_arguments = [
        "_fini",
        "_fini_publisher_for_node",
        "_remove_jump_callback",
        "_ros_time_override",
        "_wait_set_clear",
    ];
    let prefixes = [
        "rcl_return_loaned_message",
        // Fail if the wait set is full, which is the result of a failed resize.
        "rcl_wait_set_add_",
        "rcutils_",
    ];
    // rclrs panics if these fail, because its functions that use them do not return a result.
    let panics = [
        "rcl_init_options_init",
        "rcl_init",
        "rcl_clock_init",
        "rcl_wait_set_init",
    ];
    !only_checks_arguments
        .iter()
        .any(|end| function.ends_with(end))
        && !prefixes.iter().any(|start| function.starts_with(start))
        && !panics.contains(&function)
}

/// A random number. Every thread has its own sequence.
fn random() -> u64 {
    let mut x = RANDOM.get();
    if x == 0 {
        static THREADS: AtomicU64 = AtomicU64::new(1);
        let thread = THREADS.fetch_add(1, Ordering::Relaxed);
        x = (config().seed.wrapping_add(thread)).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    }
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    RANDOM.set(x);
    x
}

fn delay() {
    let config = config();
    if config.delay_percent == 0 {
        return;
    }
    let x = random();
    if (x >> 8) % 100 < config.delay_percent {
        let us = (x >> 20) % config.delay_max_us.max(1);
        std::thread::sleep(Duration::from_micros(us));
    }
}
