//! Small programs that trigger known bugs through the public API, to test the checker.
//!
//! There is no unsafe code here, so every report is a bug in `rclrs` or below it.
#![forbid(unsafe_code)]

use rclrs::*;
use ros_env::example_interfaces::{self, action::Fibonacci};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Barrier,
    },
    thread,
    time::Duration,
};

fn main() {
    let name = std::env::args().nth(1).unwrap_or_default();
    match name.as_str() {
        "first_contexts" => first_contexts(),
        "first_logging" => first_logging(),
        "level_while_spinning" => level_while_spinning(),
        "exit_while_publishing" => exit_while_publishing(),
        "goal_outlives_node" => goal_outlives_node(),
        "receiver_into_server" => receiver_into_server(),
        "well_behaved" => well_behaved(),
        _ => panic!("unknown scenario {name:?}"),
    }
}

/// Issue #749: the first contexts of the process are created at the same time.
fn first_contexts() {
    let barrier = Barrier::new(4);
    thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                barrier.wait();
                Context::default()
            });
        }
    });
}

/// Issue #748: arguments are parsed while the first context is created.
fn first_logging() {
    let barrier = Barrier::new(2);
    thread::scope(|scope| {
        scope.spawn(|| {
            barrier.wait();
            Context::default()
        });
        scope.spawn(|| {
            barrier.wait();
            extract_non_ros_args(["program".to_owned()]).unwrap()
        });
    });
}

/// Issue #750: a log level changes while an executor spins.
fn level_while_spinning() {
    let mut executor = Context::default().create_basic_executor();
    let node = executor.create_node("level_while_spinning").unwrap();
    let _timer = node
        .create_timer_repeating(Duration::from_millis(1), || {})
        .unwrap();
    let is_done = AtomicBool::new(false);
    thread::scope(|scope| {
        scope.spawn(|| {
            let mut i = 0;
            while !is_done.load(Ordering::Relaxed) {
                let logger = Logger::new(format!("scenario.{i}")).unwrap();
                logger.set_level(LogSeverity::Info).unwrap();
                i += 1;
                thread::sleep(Duration::from_micros(100));
            }
        });
        executor.spin(SpinOptions::new().timeout(Duration::from_millis(500)));
        is_done.store(true, Ordering::Relaxed);
    });
}

/// Issue #747: main returns while another thread publishes.
fn exit_while_publishing() {
    let mut executor = Context::default().create_basic_executor();
    let node = executor.create_node("exit_while_publishing").unwrap();
    let publisher = node
        .create_publisher::<example_interfaces::msg::String>("exit_while_publishing")
        .unwrap();
    executor.spin(SpinOptions::spin_once().timeout(Duration::from_millis(1)));
    thread::spawn(move || {
        // Keep everything alive, as a detached thread of an application would.
        let _keep = (executor, node);
        loop {
            let _ = publisher.publish(example_interfaces::msg::String::default());
        }
    });
    thread::sleep(Duration::from_millis(50));
}

/// PR #651: a goal is dropped after the node of its action server. Fixed, so only a build
/// without that fix gives a report.
fn goal_outlives_node() {
    let mut executor = Context::default().create_basic_executor();
    let node = executor.create_node("goal_outlives_node").unwrap();
    let mut receiver = node
        .create_goal_receiver::<Fibonacci>("goal_outlives_node")
        .unwrap();
    let client = node
        .create_action_client::<Fibonacci>("goal_outlives_node")
        .unwrap();

    let ready = client.notify_on_server_ready();
    executor.spin(
        SpinOptions::new()
            .until_promise_resolved(ready)
            .timeout(Duration::from_secs(5)),
    );
    let _request = client.request_goal(Default::default());
    let mut goal = None;
    for _ in 0..100 {
        executor.spin(SpinOptions::spin_once().timeout(Duration::from_millis(20)));
        goal = receiver.try_recv().ok();
        if goal.is_some() {
            break;
        }
    }
    let goal = goal.expect("no goal arrived").accept().execute();

    drop((receiver, client, _request, node, executor));
    drop(goal);
}

/// A hang, which the checker does not report: a goal receiver with a waiting goal becomes an
/// action server. The callback for that goal runs while the server is locked, so the executor
/// gets stuck as soon as the next goal arrives.
fn receiver_into_server() {
    let mut executor = Context::default().create_basic_executor();
    let node = executor.create_node("receiver_into_server").unwrap();
    let receiver = node
        .create_goal_receiver::<Fibonacci>("receiver_into_server")
        .unwrap();
    let client = node
        .create_action_client::<Fibonacci>("receiver_into_server")
        .unwrap();

    let ready = client.notify_on_server_ready();
    executor.spin(
        SpinOptions::new()
            .until_promise_resolved(ready)
            .timeout(Duration::from_secs(5)),
    );
    let _first = client.request_goal(Default::default());
    executor.spin(SpinOptions::new().timeout(Duration::from_millis(200)));
    assert!(!receiver.is_empty(), "no goal arrived");

    // Waits for something that needs the executor, here only for the end of a short spin.
    let second = std::sync::Mutex::new(Some((executor, client)));
    let _server = receiver.into_action_server(move |goal| {
        if let Some((mut executor, client)) = second.lock().unwrap().take() {
            let _second = client.request_goal(Default::default());
            println!("the callback waits for the executor");
            executor.spin(SpinOptions::new().timeout(Duration::from_millis(200)));
            println!("the callback continues");
        }
        async move { goal.reject() }
    });
    println!("done");
}

/// Uses the same features without a known bug. The checker must stay silent.
fn well_behaved() {
    let mut executor = Context::default().create_basic_executor();
    let node = executor.create_node("well_behaved").unwrap();
    let publisher = node
        .create_publisher::<example_interfaces::msg::String>("well_behaved")
        .unwrap();
    let _subscription = node
        .create_subscription::<example_interfaces::msg::String, _>(
            "well_behaved",
            |_: example_interfaces::msg::String| {},
        )
        .unwrap();
    let _timer = node
        .create_timer_repeating(Duration::from_millis(1), move || {
            publisher
                .publish(example_interfaces::msg::String::default())
                .unwrap();
        })
        .unwrap();
    executor.spin(SpinOptions::new().timeout(Duration::from_millis(500)));
}
