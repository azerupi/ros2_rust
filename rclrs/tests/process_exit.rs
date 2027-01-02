use std::{
    io::Read,
    process::{Command, Stdio},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use futures::future::BoxFuture;
use rclrs::*;
use ros_env::example_interfaces::msg::Empty;

const CHILD_ENV: &str = "RCLRS_EXIT_TEST_CHILD";
const CHILD_TIMEOUT: Duration = Duration::from_secs(10);

fn is_child() -> bool {
    std::env::var_os(CHILD_ENV).is_some()
}

fn run_child_scenario(
    test_name: &str,
    iterations: usize,
    expected_code: i32,
    run_on_main_thread: bool,
) {
    let exe = std::env::current_exe().expect("failed to locate test binary");

    for iter in 0..iterations {
        let mut cmd = Command::new(&exe);
        cmd.env(CHILD_ENV, "1")
            .args(["--exact", test_name, "--nocapture"]);
        if run_on_main_thread {
            // `--test-threads=1` instructs libtest to run the test body
            // directly on the process's OS main thread rather than spawning a
            // worker thread.
            cmd.arg("--test-threads=1");
        }
        let mut child = cmd
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("failed to spawn child test process");

        // Drain stdout and stderr concurrently so a verbose child (e.g. tight
        // logging loop) cannot deadlock on a full OS pipe buffer.
        let mut child_stdout = child.stdout.take().unwrap();
        let mut child_stderr = child.stderr.take().unwrap();
        let stdout_reader = std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = child_stdout.read_to_end(&mut buf);
            buf
        });
        let stderr_reader = std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = child_stderr.read_to_end(&mut buf);
            buf
        });

        let start = Instant::now();
        let status = loop {
            match child.try_wait().expect("failed to poll child process") {
                Some(status) => break status,
                None if start.elapsed() > CHILD_TIMEOUT => {
                    let _ = child.kill();
                    let _ = child.wait();
                    let stdout_bytes = stdout_reader.join().unwrap_or_default();
                    let stderr_bytes = stderr_reader.join().unwrap_or_default();
                    panic!(
                        "child process hung on exit (test={test_name}, iter={iter}/{iterations})\n\
                         stdout:\n{}\nstderr:\n{}",
                        String::from_utf8_lossy(&stdout_bytes),
                        String::from_utf8_lossy(&stderr_bytes),
                    );
                }
                None => std::thread::sleep(Duration::from_millis(10)),
            }
        };

        let stdout_bytes = stdout_reader.join().unwrap_or_default();
        let stderr_bytes = stderr_reader.join().unwrap_or_default();
        let stderr = String::from_utf8_lossy(&stderr_bytes);
        let stdout = String::from_utf8_lossy(&stdout_bytes);

        assert_eq!(
            status.code(),
            Some(expected_code),
            "unexpected exit status on {test_name} iter {iter}/{iterations}: {status}\n\
             stdout:\n{stdout}\nstderr:\n{stderr}",
        );
        assert!(
            !stderr.contains("panicked at"),
            "background thread panicked during exit on {test_name} iter {iter}/{iterations}:\n\
             stderr:\n{stderr}",
        );
    }
}

/// Regression test for issue #747: publishing in a detached background thread
/// while `main` returns and triggers middleware exit-time teardown.
#[test]
fn exit_while_publishing_in_background_thread() {
    if !is_child() {
        run_child_scenario("exit_while_publishing_in_background_thread", 15, 0, true);
        return;
    }

    let executor = Context::default().create_basic_executor();
    let node = executor.create_node("exit_race_publish").unwrap();
    let publisher = node.create_publisher::<Empty>("exit_race_publish").unwrap();

    std::thread::spawn(move || loop {
        publisher.publish(Empty::default()).unwrap();
    });

    std::thread::sleep(Duration::from_millis(50));
}

/// Regression test for issue #747: creating and dropping publishers in a
/// detached background thread while `main` returns.
#[test]
fn exit_while_creating_and_dropping_publishers_in_background_thread() {
    if !is_child() {
        run_child_scenario(
            "exit_while_creating_and_dropping_publishers_in_background_thread",
            15,
            0,
            true,
        );
        return;
    }

    let executor = Context::default().create_basic_executor();
    let node = executor.create_node("exit_race_create_drop_pub").unwrap();

    std::thread::spawn(move || loop {
        let publisher = node
            .create_publisher::<Empty>("exit_race_create_drop_pub")
            .unwrap();
        drop(publisher);
    });

    std::thread::sleep(Duration::from_millis(50));
}

/// Ensures exit does not hang or crash when a background thread is blocked
/// indefinitely inside `Executor::spin(SpinOptions::default())`.
#[test]
fn exit_while_executor_spinning_in_background_thread() {
    if !is_child() {
        run_child_scenario(
            "exit_while_executor_spinning_in_background_thread",
            5,
            0,
            true,
        );
        return;
    }

    let mut executor = Context::default().create_basic_executor();
    let _node = executor.create_node("exit_race_spin").unwrap();

    std::thread::spawn(move || {
        let _ = executor.spin(SpinOptions::default());
    });

    std::thread::sleep(Duration::from_millis(50));
}

/// Minimal `ExecutorRuntime` that hands received `Waitable`s to a raw `WaitSet`
/// so we can test `WaitSet::wait(None, ...)` directly without `BasicExecutorRuntime`.
struct RawWaitSetRuntime {
    waitables: Arc<Mutex<Vec<Waitable>>>,
}

struct RawWaitSetChannel {
    waitables: Arc<Mutex<Vec<Waitable>>>,
}

impl ExecutorChannel for RawWaitSetChannel {
    fn create_worker(&self, _options: ExecutorWorkerOptions) -> Arc<dyn WorkerChannel> {
        Arc::new(RawWorkerChannel {
            waitables: Arc::clone(&self.waitables),
        })
    }

    fn wake_all_wait_sets(&self) {}
}

struct RawWorkerChannel {
    waitables: Arc<Mutex<Vec<Waitable>>>,
}

impl WorkerChannel for RawWorkerChannel {
    fn add_async_task(&self, _f: BoxFuture<'static, ()>) {}

    fn add_to_wait_set(&self, new_entity: Waitable) {
        self.waitables.lock().unwrap().push(new_entity);
    }

    fn send_payload_task(&self, _f: PayloadTask) {}

    fn add_activity_listener(&self, _listener: WeakActivityListener) {}
}

impl ExecutorRuntime for RawWaitSetRuntime {
    fn channel(&self) -> Arc<dyn ExecutorChannel> {
        Arc::new(RawWaitSetChannel {
            waitables: Arc::clone(&self.waitables),
        })
    }

    fn spin(&mut self, _conditions: SpinConditions) -> Vec<RclrsError> {
        Vec::new()
    }

    fn spin_async(
        self: Box<Self>,
        _conditions: SpinConditions,
    ) -> BoxFuture<'static, (Box<dyn ExecutorRuntime>, Vec<RclrsError>)> {
        Box::pin(async move { (self as Box<dyn ExecutorRuntime>, Vec::new()) })
    }
}

/// Ensures exit does not hang or crash when a background thread is blocked
/// indefinitely inside a standalone `WaitSet::wait(None, ...)` without
/// `BasicExecutorRuntime`.
#[test]
fn exit_while_wait_set_waiting_indefinitely_in_background_thread() {
    if !is_child() {
        run_child_scenario(
            "exit_while_wait_set_waiting_indefinitely_in_background_thread",
            5,
            0,
            true,
        );
        return;
    }

    let context = Context::default();
    let waitables = Arc::new(Mutex::new(Vec::new()));
    let executor = context.create_executor(RawWaitSetRuntime {
        waitables: Arc::clone(&waitables),
    });
    let node = executor.create_node("exit_race_raw_wait_set").unwrap();
    let _sub = node
        .create_subscription("exit_race_raw_wait_set", |_msg: Empty| {})
        .unwrap();

    let mut wait_set = WaitSet::new(&context).unwrap();
    let collected: Vec<Waitable> = waitables.lock().unwrap().drain(..).collect();
    wait_set.add(collected).unwrap();

    std::thread::spawn(move || {
        let _keep_alive = (executor, node, _sub);
        let _ = wait_set.wait(None, |_, _| Ok(()));
    });

    std::thread::sleep(Duration::from_millis(50));
}

/// Ensures the exit hook runs before middleware destructors even when the OS
/// main thread never calls any `rclrs` APIs itself.
#[test]
fn exit_when_main_never_touched_rclrs() {
    if !is_child() {
        run_child_scenario("exit_when_main_never_touched_rclrs", 10, 0, true);
        return;
    }

    std::thread::spawn(|| {
        let executor = Context::default().create_basic_executor();
        let node = executor.create_node("exit_race_bg_only").unwrap();
        loop {
            let publisher = node.create_publisher::<Empty>("exit_race_bg_only").unwrap();
            let _ = publisher.publish(Empty::default());
            drop(publisher);
        }
    });

    std::thread::sleep(Duration::from_millis(100));
}

/// Ensures `std::process::exit(code)` called from a background thread neither
/// crashes nor loses the non-zero exit code.
#[test]
fn exit_from_background_thread_preserves_exit_code() {
    if !is_child() {
        run_child_scenario(
            "exit_from_background_thread_preserves_exit_code",
            10,
            42,
            true,
        );
        return;
    }

    let executor = Context::default().create_basic_executor();
    let node = executor.create_node("exit_race_bg_exit").unwrap();

    std::thread::spawn(move || loop {
        let publisher = node.create_publisher::<Empty>("exit_race_bg_exit").unwrap();
        let _ = publisher.publish(Empty::default());
        drop(publisher);
    });

    std::thread::spawn(|| {
        std::thread::sleep(Duration::from_millis(50));
        std::process::exit(42);
    });

    std::thread::sleep(Duration::from_secs(5));
}

/// Ensures logging in a background thread during process exit does not race
/// with `spdlog` / `rcl_logging` exit-time teardown.
#[test]
fn exit_while_logging_in_background_thread() {
    if !is_child() {
        run_child_scenario("exit_while_logging_in_background_thread", 10, 0, true);
        return;
    }

    let executor = Context::default().create_basic_executor();
    let node = executor.create_node("exit_race_logging").unwrap();

    std::thread::spawn(move || loop {
        log_info!(node.logger(), "background log during exit");
    });

    std::thread::sleep(Duration::from_millis(50));
}

/// Ensures calling `std::process::exit` directly inside a `WaitSet::wait`
/// callback on the OS main thread neither self-deadlocks (because
/// `WaitSet::wait` drops its guard before invoking callbacks) nor races with a
/// publishing background thread.
#[test]
fn exit_from_callback_while_background_thread_publishes() {
    if !is_child() {
        run_child_scenario(
            "exit_from_callback_while_background_thread_publishes",
            5,
            0,
            true,
        );
        return;
    }

    let context = Context::default();
    let waitables = Arc::new(Mutex::new(Vec::new()));
    let executor = context.create_executor(RawWaitSetRuntime {
        waitables: Arc::clone(&waitables),
    });
    let node = executor.create_node("exit_race_callback").unwrap();
    let publisher = node
        .create_publisher::<Empty>("exit_race_callback")
        .unwrap();

    std::thread::spawn(move || loop {
        publisher.publish(Empty::default()).unwrap();
    });

    let _timer = node
        .create_timer_oneshot(Duration::from_millis(30), || {
            std::process::exit(0);
        })
        .unwrap();

    let mut wait_set = WaitSet::new(&context).unwrap();
    let collected: Vec<Waitable> = waitables.lock().unwrap().drain(..).collect();
    wait_set.add(collected).unwrap();

    let mut payload = ();
    loop {
        let _ = wait_set.wait(None, |ready, primitive| unsafe {
            primitive.execute(ready, &mut payload)
        });
    }
}

/// Ensures `ClockSource::set_ros_time_override` (which dispatches jump
/// callbacks that trigger timer `rmw` guard conditions) does not race with
/// middleware teardown at exit.
#[test]
fn exit_while_updating_clock_override_in_background_thread() {
    if !is_child() {
        run_child_scenario(
            "exit_while_updating_clock_override_in_background_thread",
            10,
            0,
            true,
        );
        return;
    }

    let executor = Context::default().create_basic_executor();
    let node = executor.create_node("exit_race_clock_override").unwrap();
    let (clock, source) = Clock::with_source();
    let _timer = node
        .create_timer_repeating(
            TimerOptions::new(Duration::from_millis(10)).clock(&clock),
            || {},
        )
        .unwrap();

    std::thread::spawn(move || {
        let mut ns = 0i64;
        loop {
            ns = ns.wrapping_add(1_000_000);
            source.set_ros_time_override(ns);
        }
    });

    std::thread::sleep(Duration::from_millis(50));
}

/// A node that is still alive when `main` returns must not crash the process,
/// even if no thread uses it anymore.
///
/// Fast DDS 3 has a discovery thread that reads a static list of network
/// interfaces whenever another process joins. Several children run at the same
/// time, so that there is always one that joins while another one exits.
#[test]
fn exit_with_live_node_while_other_processes_join() {
    const TEST_NAME: &str = "exit_with_live_node_while_other_processes_join";

    if !is_child() {
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| run_child_scenario(TEST_NAME, 20, 0, true));
            }
        });
        return;
    }

    let executor = Context::default().create_basic_executor();
    let node = executor
        .create_node(&format!("exit_live_node_{}", std::process::id()))
        .unwrap();
    std::mem::forget((executor, node));

    // Spread the exits, so that they do not all happen before the next start.
    std::thread::sleep(Duration::from_millis(
        50 + u64::from(std::process::id() % 50),
    ));
}

/// A context that is still alive when `main` returns must not crash the process,
/// even if it never had a node.
///
/// DDS middlewares start with the first node, but Zenoh already opens its
/// session for the context. From then on its threads handle the messages that
/// tell which nodes and publishers other processes have.
#[test]
fn exit_with_context_without_node_while_other_processes_join() {
    const TEST_NAME: &str = "exit_with_context_without_node_while_other_processes_join";

    if !is_child() {
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| run_child_scenario(TEST_NAME, 20, 0, true));
            }
        });
        return;
    }

    std::mem::forget(Context::default());

    // A node in a second context gives the other processes something to handle.
    // It is dropped normally, so only the first context is left at exit.
    let executor = Context::default().create_basic_executor();
    let node = executor
        .create_node(&format!("exit_context_{}", std::process::id()))
        .unwrap();
    drop((node, executor));
}

/// Nodes that are created and dropped in a background thread while `main`
/// returns are finalized exactly once, either by that thread or at exit.
#[test]
fn exit_while_creating_and_dropping_nodes_in_background_thread() {
    if !is_child() {
        run_child_scenario(
            "exit_while_creating_and_dropping_nodes_in_background_thread",
            15,
            0,
            true,
        );
        return;
    }

    let executor = Context::default().create_basic_executor();
    let _keeps_the_participant = executor.create_node("exit_race_node_keep").unwrap();
    let commands = Arc::clone(executor.commands());
    std::thread::spawn(move || loop {
        commands.create_node("exit_race_node_churn").unwrap();
    });

    std::thread::sleep(Duration::from_millis(50));
}

/// A node can fail to be created after the middleware has started, for example
/// when `/rosout` is remapped to a name that is too long. The exit hook must be
/// in place then as well.
///
/// The main thread has its own exit hook, so only an exit from another thread
/// shows whether the `atexit` handler was registered in time.
#[test]
fn exit_from_background_thread_while_node_creation_fails() {
    if !is_child() {
        run_child_scenario(
            "exit_from_background_thread_while_node_creation_fails",
            15,
            0,
            true,
        );
        return;
    }

    let arguments = [
        "--ros-args".to_owned(),
        "-r".to_owned(),
        format!("/rosout:=/{}", "a".repeat(300)),
    ];
    let executor = Context::default().create_basic_executor();

    // Fails before it reaches the middleware, so this one is too early to
    // register the handler for the nodes below.
    assert!(executor.create_node("invalid name").is_err());

    // Starts the middleware, and then fails.
    let create_failing_node =
        || executor.create_node("exit_race_failing_node".arguments(&arguments));
    assert!(create_failing_node().is_err());

    std::thread::spawn(|| {
        std::thread::sleep(Duration::from_millis(100));
        std::process::exit(0);
    });
    loop {
        let _ = create_failing_node();
    }
}
