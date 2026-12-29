//! Tests for what the Tokio executor promises about when and where callbacks run. They
//! publish within one process, so a message is available as soon as `publish` returns.

use std::{
    panic::{catch_unwind, AssertUnwindSafe},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc, Arc, Mutex,
    },
    time::{Duration, Instant},
};

use ros_env::test_msgs::{msg::BasicTypes, msg::Empty, srv};

use crate::{test_helpers::next_test_domain_id, *};

/// Long enough for anything that should happen, so it only matters when a test fails.
const LIMIT: Duration = Duration::from_secs(10);

fn executor() -> Executor {
    context().create_tokio_executor()
}

fn executor_with_threads(threads: usize) -> Executor {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()
        .unwrap();

    context().create_tokio_executor_with_runtime(runtime)
}

fn executor_with_current() -> Executor {
    context().create_tokio_executor_on_current_runtime()
}

fn context() -> Context {
    let options = InitOptions::default().with_domain_id(Some(next_test_domain_id()));

    Context::new([], options).unwrap()
}

fn node(executor: &Executor, name: &str) -> Node {
    executor
        .create_node(name.start_parameter_services(false))
        .unwrap()
}

fn message(number: i64) -> BasicTypes {
    BasicTypes {
        int64_value: number,
        ..Default::default()
    }
}

/// Spin until the condition is true. This is a single spin, because a callback that waits
/// for another one would keep a shorter spin from ending.
fn spin_until(executor: &mut Executor, condition: impl Fn() -> bool + Sync) {
    let (sender, promise) = futures::channel::oneshot::channel();
    std::thread::scope(|scope| {
        let condition = &condition;
        scope.spawn(move || {
            let deadline = Instant::now() + LIMIT;
            while !condition() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_micros(500));
            }
            let _ = sender.send(());
        });

        let options = SpinOptions::new().until_promise_resolved(promise);
        assert_eq!(executor.spin(options), []);
    });
    assert!(condition(), "the condition never became true");
}

fn catch_spin(executor: &mut Executor) -> Option<String> {
    let result = catch_unwind(AssertUnwindSafe(|| {
        executor.spin(SpinOptions::new().timeout(LIMIT))
    }));

    result
        .err()
        .map(|panic| panic.downcast_ref::<&str>().unwrap().to_string())
}

/// Messages arrive in order and without gaps while the executor is under load, for sync
/// and async callbacks of nodes and for workers.
#[test]
fn order_is_kept_under_load() {
    const COUNT: i64 = 20_000;

    let mut executor = executor_with_threads(4);
    let node = node(&executor, "order_under_load");
    let topic = "order".reliable().keep_all();
    let received: [Arc<Mutex<Vec<i64>>>; 3] = Default::default();

    let numbers = Arc::clone(&received[0]);
    let _sync = node.create_subscription(topic, move |msg: BasicTypes| {
        numbers.lock().unwrap().push(msg.int64_value);
    });

    let numbers = Arc::clone(&received[1]);
    let _async = node.create_async_subscription(topic, move |msg: BasicTypes| {
        let numbers = Arc::clone(&numbers);
        async move {
            if msg.int64_value % 1000 == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            numbers.lock().unwrap().push(msg.int64_value);
        }
    });

    let worker = node.create_worker(Arc::clone(&received[2]));
    let _worker = worker.create_subscription(
        topic,
        |numbers: &mut Arc<Mutex<Vec<i64>>>, msg: BasicTypes| {
            numbers.lock().unwrap().push(msg.int64_value);
        },
    );

    let publisher = node.create_publisher::<BasicTypes>(topic).unwrap();
    let thread = std::thread::spawn(move || {
        for number in 0..COUNT {
            publisher.publish(message(number)).unwrap();
        }
    });

    spin_until(&mut executor, || {
        received
            .iter()
            .all(|numbers| numbers.lock().unwrap().len() >= COUNT as usize)
    });
    thread.join().unwrap();

    for numbers in &received {
        assert!(numbers.lock().unwrap().iter().copied().eq(0..COUNT));
    }
}

/// An async subscription callback finishes before the next one starts. While it runs, the
/// history setting of the subscription decides which messages are kept.
#[test]
fn async_subscription_callback_does_not_overlap() {
    let mut executor = executor();
    let node = node(&executor, "async_no_overlap");
    let topic = "latest_only".reliable().keep_last(1);

    let is_running = Arc::new(AtomicBool::new(false));
    let received: Arc<Mutex<Vec<i64>>> = Default::default();
    let received_cb = Arc::clone(&received);
    let _subscription = node.create_async_subscription(topic, move |msg: BasicTypes| {
        let is_running = Arc::clone(&is_running);
        let received = Arc::clone(&received_cb);
        async move {
            assert!(!is_running.swap(true, Ordering::SeqCst));
            tokio::time::sleep(Duration::from_millis(50)).await;
            received.lock().unwrap().push(msg.int64_value);
            is_running.store(false, Ordering::SeqCst);
        }
    });

    let publisher = node.create_publisher(topic).unwrap();
    let start = Instant::now();
    let _timer = node
        .create_timer_repeating(Duration::from_millis(1), move || {
            let number = start.elapsed().as_millis() as i64;
            publisher.publish(message(number)).unwrap();
        })
        .unwrap();

    executor.spin(SpinOptions::new().timeout(Duration::from_millis(500)));

    let received = received.lock().unwrap();
    assert!((3..=11).contains(&received.len()), "{received:?}");
    // Every message is recent instead of coming from a growing backlog.
    let last = *received.last().unwrap();
    assert!(last > 300, "{received:?}");
}

/// A callback may wait for the callback of another entity of the same node.
#[test]
fn node_entities_run_in_parallel() {
    let mut executor = executor_with_threads(2);
    let node = node(&executor, "node_parallel");
    let (sender, receiver) = mpsc::channel();
    let done = Arc::new(AtomicBool::new(false));

    let done_cb = Arc::clone(&done);
    let _waits = node
        .create_timer_oneshot(Duration::from_millis(1), move || {
            receiver.recv_timeout(LIMIT).unwrap();
            done_cb.store(true, Ordering::Release);
        })
        .unwrap();
    let _sends = node
        .create_timer_oneshot(Duration::from_millis(20), move || {
            sender.send(()).unwrap();
        })
        .unwrap();

    spin_until(&mut executor, || done.load(Ordering::Acquire));
}

/// A subscription callback can await a response from a service of the same node.
#[test]
fn async_callback_can_await_the_same_node() {
    let mut executor = executor_with_threads(1);
    let node = node(&executor, "await_same_node");
    let _service = node.create_service::<srv::Empty, _>("same_node", |_: srv::Empty_Request| {
        srv::Empty_Response::default()
    });
    let client = node.create_client::<srv::Empty>("same_node").unwrap();
    let done = Arc::new(AtomicBool::new(false));

    let done_cb = Arc::clone(&done);
    let _subscription = node.create_async_subscription("trigger", move |_: Empty| {
        let done = Arc::clone(&done_cb);
        let response: Promise<srv::Empty_Response> =
            client.call(srv::Empty_Request::default()).unwrap();
        async move {
            response.await.unwrap();
            done.store(true, Ordering::Release);
        }
    });

    let publisher = node.create_publisher("trigger").unwrap();
    publisher.publish(Empty::default()).unwrap();
    spin_until(&mut executor, || done.load(Ordering::Acquire));
}

/// The receivers of a message start right away on other threads, even if the callback
/// that published it keeps its own thread busy.
#[test]
fn receivers_do_not_wait_for_the_publishing_callback() {
    const ROUNDS: usize = 20;
    const RECEIVERS: usize = 3;

    let mut executor = executor_with_threads(RECEIVERS + 1);
    let node = node(&executor, "no_stall");
    let received = Arc::new(AtomicUsize::new(0));

    let mut entities: Vec<Box<dyn std::any::Any>> = Vec::new();
    let mut publishers = Vec::new();
    for i in 0..RECEIVERS {
        let topic = format!("receiver_{i}");
        let worker = node.create_worker(Arc::clone(&received));
        let subscription = worker
            .create_subscription(&topic, |received: &mut Arc<AtomicUsize>, _: Empty| {
                received.fetch_add(1, Ordering::SeqCst);
            })
            .unwrap();
        entities.push(Box::new((worker, subscription)));
        publishers.push(node.create_publisher(&topic).unwrap());
    }

    let rounds = Arc::new(AtomicUsize::new(0));
    let rounds_cb = Arc::clone(&rounds);
    let _timer = node
        .create_timer_repeating(Duration::from_millis(5), move || {
            let expected = received.load(Ordering::SeqCst) + RECEIVERS;
            for publisher in &publishers {
                publisher.publish(Empty::default()).unwrap();
            }

            // Keep this thread busy, like a long computation would.
            let deadline = Instant::now() + Duration::from_secs(2);
            while received.load(Ordering::SeqCst) < expected {
                assert!(Instant::now() < deadline, "a receiver is stuck");
                std::hint::spin_loop();
            }
            rounds_cb.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();

    spin_until(&mut executor, || rounds.load(Ordering::SeqCst) >= ROUNDS);
}

/// Threads that are all busy still share the work evenly. Three endless chains cannot be
/// split over two threads, so one of them would run twice as fast as the others if they
/// stayed where they are.
#[test]
fn busy_chains_get_equal_shares() {
    const CHAINS: usize = 3;

    let mut executor = executor_with_threads(2);
    let node = node(&executor, "equal_shares");
    let counts: Arc<[AtomicUsize; CHAINS]> = Default::default();
    let mut keep = Vec::new();

    for i in 0..CHAINS {
        let topics = [format!("ping_{i}"), format!("pong_{i}")];
        for (from, to) in [(0, 1), (1, 0)] {
            let publisher = node
                .create_publisher::<BasicTypes>(topics[to].as_str().reliable())
                .unwrap();

            let counts = Arc::clone(&counts);
            let worker = node.create_worker(());
            let subscription = worker
                .create_subscription(topics[from].as_str().reliable(), move |msg: BasicTypes| {
                    counts[i].fetch_add(1, Ordering::Relaxed);
                    publisher.publish(msg).unwrap();
                })
                .unwrap();
            keep.push((worker, subscription));
        }

        let start = node
            .create_publisher::<BasicTypes>(topics[0].as_str().reliable())
            .unwrap();
        start.publish(message(0)).unwrap();
    }

    executor.spin(SpinOptions::new().timeout(Duration::from_millis(500)));

    let counts: Vec<_> = counts.iter().map(|n| n.load(Ordering::Relaxed)).collect();
    let (min, max) = (counts.iter().min().unwrap(), counts.iter().max().unwrap());
    assert!(*min > 100, "{counts:?}");
    assert!(max * 2 < min * 3, "unequal shares: {counts:?}");
}

/// One slow async request does not hold up the next one.
#[test]
fn async_service_handles_requests_in_parallel() {
    let mut executor = executor_with_threads(1);
    let node = node(&executor, "parallel_requests");
    let running = Arc::new(tokio::sync::Barrier::new(3));
    let _service =
        node.create_async_service::<srv::Empty, _>("barrier", move |_: srv::Empty_Request| {
            let running = Arc::clone(&running);
            async move {
                running.wait().await;
                srv::Empty_Response::default()
            }
        });

    let client = node.create_client::<srv::Empty>("barrier").unwrap();
    let responses: Vec<Promise<srv::Empty_Response>> = (0..3)
        .map(|_| client.call(srv::Empty_Request::default()).unwrap())
        .collect();
    let all = executor.commands().run(async move {
        futures::future::try_join_all(responses).await.unwrap();
    });
    let errors = executor.spin(
        SpinOptions::new()
            .until_promise_resolved(all)
            .timeout(LIMIT),
    );
    assert_eq!(errors, []);
}

/// `spin_once` returns although new work keeps arriving faster than it is handled.
#[test]
fn spin_once_ends_under_constant_load() {
    let mut executor = executor();
    let node = node(&executor, "spin_once_load");
    let publisher = node.create_publisher("feedback_loop").unwrap();
    let count = Arc::new(AtomicUsize::new(0));

    let count_cb = Arc::clone(&count);
    let publisher_cb = Arc::clone(&publisher);
    let _subscription = node.create_subscription("feedback_loop", move |_: Empty| {
        count_cb.fetch_add(1, Ordering::Relaxed);
        for _ in 0..2 {
            publisher_cb.publish(Empty::default()).unwrap();
        }
    });
    publisher.publish(Empty::default()).unwrap();

    for i in 1..=50 {
        let errors = executor.spin(SpinOptions::spin_once().timeout(LIMIT));
        assert_eq!(errors, []);
        let count = count.load(Ordering::Relaxed);
        assert!(
            count >= i && count <= i * 65,
            "{count} callbacks in {i} passes"
        );
    }
}

/// Without any work, `spin_once` waits for its timeout, and it wakes up for new work.
#[test]
fn spin_once_waits_for_work() {
    let mut executor = executor();
    let node = node(&executor, "spin_once_wait");
    let start = Instant::now();
    let errors = executor.spin(SpinOptions::spin_once().timeout(Duration::from_millis(50)));
    assert!(errors.iter().all(|err| err.is_timeout()) && errors.len() == 1);
    assert!(start.elapsed() >= Duration::from_millis(50));

    let count = Arc::new(AtomicUsize::new(0));
    let count_cb = Arc::clone(&count);
    let _timer = node.create_timer_oneshot(Duration::from_millis(50), move || {
        count_cb.fetch_add(1, Ordering::Relaxed);
    });
    let errors = executor.spin(SpinOptions::spin_once().timeout(LIMIT));
    assert_eq!(errors, []);
    assert_eq!(count.load(Ordering::Relaxed), 1);
}

/// An async callback that never finishes does not keep `spin` or `spin_once` from
/// returning.
#[test]
fn suspended_callback_does_not_block_spin() {
    let mut executor = executor();
    let node = node(&executor, "suspended");
    let started = Arc::new(AtomicUsize::new(0));
    let started_cb = Arc::clone(&started);
    let _subscription = node.create_async_subscription("suspend", move |_: Empty| {
        started_cb.fetch_add(1, Ordering::SeqCst);
        std::future::pending()
    });
    let publisher = node.create_publisher("suspend").unwrap();
    publisher.publish(Empty::default()).unwrap();
    publisher.publish(Empty::default()).unwrap();

    for _ in 0..3 {
        let start = Instant::now();
        executor.spin(SpinOptions::spin_once().timeout(Duration::from_millis(20)));
        executor.spin(SpinOptions::new().timeout(Duration::from_millis(20)));
        assert!(start.elapsed() < LIMIT / 2);
    }
    assert_eq!(started.load(Ordering::SeqCst), 1);
}

/// A message that is already there when the subscription is created is delivered without
/// waiting for the next one.
#[test]
fn latched_messages_are_delivered() {
    let mut executor = executor();
    let node = node(&executor, "latched");
    let topic = "latched".transient_local().reliable().keep_last(100);
    let publisher = node.create_publisher(topic).unwrap();
    for number in 0..100 {
        publisher.publish(message(number)).unwrap();
    }

    let received: Arc<Mutex<Vec<i64>>> = Default::default();
    let received_cb = Arc::clone(&received);
    let _subscription = node.create_subscription(topic, move |msg: BasicTypes| {
        received_cb.lock().unwrap().push(msg.int64_value);
    });

    spin_until(&mut executor, || received.lock().unwrap().len() >= 100);
    assert!(received.lock().unwrap().iter().copied().eq(0..100));
}

/// A callback can drop its own subscription. It never runs again, and what it captured
/// is dropped once it returns.
#[test]
fn subscription_can_be_dropped_by_its_own_callback() {
    let mut executor = executor();
    let node = node(&executor, "drop_self");
    let slot: Arc<Mutex<Option<Subscription<Empty>>>> = Default::default();
    let captured = Arc::new(AtomicUsize::new(0));

    let (slot_cb, captured_cb) = (Arc::clone(&slot), Arc::clone(&captured));
    let subscription = node
        .create_subscription("drop_self", move |_: Empty| {
            slot_cb.lock().unwrap().take();
            captured_cb.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();
    *slot.lock().unwrap() = Some(subscription);

    let publisher = node.create_publisher("drop_self").unwrap();
    for _ in 0..5 {
        publisher.publish(Empty::default()).unwrap();
    }

    spin_until(&mut executor, || Arc::strong_count(&captured) == 1);
    assert_eq!(captured.load(Ordering::SeqCst), 1);
}

/// Dropping an entity cleans it up right away, without help of a spin.
#[test]
fn dropped_entities_are_cleaned_up_without_spinning() {
    let executor = executor();
    let node = node(&executor, "drop_idle");
    let captured = Arc::new(());

    let clone = Arc::clone(&captured);
    let subscription = node.create_subscription("drop_idle", move |_: Empty| {
        let _ = &clone;
    });
    let clone = Arc::clone(&captured);
    let timer = node.create_timer_repeating(Duration::from_millis(1), move || {
        let _ = &clone;
    });
    let clone = Arc::clone(&captured);
    let service =
        node.create_service::<srv::Empty, _>("drop_idle", move |_: srv::Empty_Request| {
            let _ = &clone;
            srv::Empty_Response::default()
        });
    assert_eq!(Arc::strong_count(&captured), 4);

    drop((subscription, timer, service));
    assert_eq!(Arc::strong_count(&captured), 1);
}

/// Entities can outlive their executor, and creating more of them is harmless.
#[test]
fn entities_can_outlive_the_executor() {
    let mut executor = executor();
    let node = node(&executor, "outlive");
    let worker = node.create_worker(0_usize);
    let publisher = node.create_publisher("outlive").unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let count_cb = Arc::clone(&count);
    let subscription = node.create_subscription("outlive", move |_: Empty| {
        count_cb.fetch_add(1, Ordering::Relaxed);
    });
    let timer = node
        .create_timer_repeating(Duration::from_millis(1), || {})
        .unwrap();
    publisher.publish(Empty::default()).unwrap();
    spin_until(&mut executor, || count.load(Ordering::Relaxed) == 1);

    drop(executor);
    publisher.publish(Empty::default()).unwrap();
    timer.reset().unwrap();
    let _late = worker.create_subscription("outlive", |_: &mut usize, _: Empty| {});
    let _late = node.create_subscription("outlive", |_: Empty| {});
    let _late = node.create_timer_repeating(Duration::from_millis(1), || {});
    publisher.publish(Empty::default()).unwrap();
    drop((subscription, timer));
    assert_eq!(count.load(Ordering::Relaxed), 1);
}

/// Entities come and go on other threads while they receive messages.
#[test]
fn entities_can_be_created_and_dropped_while_spinning() {
    let mut executor = executor_with_threads(4);
    let node = node(&executor, "churn");
    let is_done = Arc::new(AtomicBool::new(false));

    let publisher = node.create_publisher("churn").unwrap();
    let is_done_cb = Arc::clone(&is_done);
    let publishing = std::thread::spawn(move || {
        while !is_done_cb.load(Ordering::Relaxed) {
            publisher.publish(Empty::default()).unwrap();

            // Without a pause this thread starves the ones that drop subscriptions, since they
            // need the same mutex of Fast DDS.
            std::thread::sleep(Duration::from_micros(20));
        }
    });

    let threads: Vec<_> = (0..3)
        .map(|_| {
            let node = Arc::clone(&node);
            std::thread::spawn(move || {
                for _ in 0..100 {
                    let worker = node.create_worker(0_usize);
                    let _a = worker.create_subscription("churn", |n: &mut usize, _: Empty| *n += 1);
                    let _b = worker
                        .create_timer_repeating(Duration::from_micros(50), |n: &mut usize| *n += 1);
                    let _c = node.create_subscription("churn", |_: Empty| {});
                    let _d = node.create_timer_repeating(Duration::from_micros(50), || {});
                    std::thread::sleep(Duration::from_micros(200));
                }
            })
        })
        .collect();

    spin_until(&mut executor, || threads.iter().all(|t| t.is_finished()));
    is_done.store(true, Ordering::Relaxed);
    publishing.join().unwrap();
    for thread in threads {
        thread.join().unwrap();
    }
}

/// Many short spins neither lose a message nor run a callback in between.
#[test]
fn nothing_runs_between_spins() {
    const COUNT: usize = 5_000;

    let mut executor = executor_with_threads(4);
    let node = node(&executor, "between_spins");
    let is_spinning = Arc::new(AtomicBool::new(false));
    let count = Arc::new(AtomicUsize::new(0));
    let mut subscriptions = Vec::new();
    for _ in 0..4 {
        let is_spinning = Arc::clone(&is_spinning);
        let count = Arc::clone(&count);
        subscriptions.push(node.create_subscription(
            "between_spins".keep_all().reliable(),
            move |_: Empty| {
                assert!(is_spinning.load(Ordering::SeqCst), "ran outside of a spin");
                count.fetch_add(1, Ordering::SeqCst);
            },
        ));
    }

    let publisher = node
        .create_publisher("between_spins".keep_all().reliable())
        .unwrap();
    let publishing = std::thread::spawn(move || {
        for _ in 0..COUNT {
            publisher.publish(Empty::default()).unwrap();
        }
    });

    let deadline = Instant::now() + LIMIT;
    let mut spins = 0_u64;
    while count.load(Ordering::SeqCst) < 4 * COUNT {
        assert!(Instant::now() < deadline, "{count:?} after {spins} spins");
        spins += 1;
        is_spinning.store(true, Ordering::SeqCst);
        if spins % 2 == 0 {
            executor.spin(SpinOptions::spin_once().timeout(Duration::from_micros(100)));
        } else {
            executor.spin(SpinOptions::new().timeout(Duration::from_micros(100)));
        }
        is_spinning.store(false, Ordering::SeqCst);
        std::hint::spin_loop();
    }
    publishing.join().unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 4 * COUNT);
}

/// The payload of a worker is only used by one callback at a time.
#[test]
fn worker_callbacks_are_exclusive() {
    let mut executor = executor_with_threads(4);
    let node = node(&executor, "exclusive");
    let worker = node.create_worker(());
    let is_running = Arc::new(AtomicBool::new(false));
    let count = Arc::new(AtomicUsize::new(0));
    let run = {
        let count = Arc::clone(&count);
        move || {
            assert!(!is_running.swap(true, Ordering::SeqCst));
            std::thread::sleep(Duration::from_micros(20));
            count.fetch_add(1, Ordering::SeqCst);
            is_running.store(false, Ordering::SeqCst);
        }
    };

    let mut entities: Vec<Box<dyn std::any::Any>> = Vec::new();
    for _ in 0..4 {
        let run_timer = run.clone();
        let timer = worker
            .create_timer_repeating(Duration::from_micros(100), move |_: &mut ()| run_timer());
        let run_message = run.clone();
        let subscription =
            worker.create_subscription("exclusive", move |_: &mut (), _: Empty| run_message());
        entities.push(Box::new((timer, subscription)));
    }

    let publisher = node.create_publisher("exclusive").unwrap();
    let _timer = node.create_timer_repeating(Duration::from_micros(100), move || {
        publisher.publish(Empty::default()).unwrap();
    });

    spin_until(&mut executor, || count.load(Ordering::SeqCst) > 1000);
}

/// Panics of async callbacks come out of spin as well, before and after they were
/// suspended.
#[test]
fn panic_of_async_callback_continues_out_of_spin() {
    let mut executor = executor();
    let node = node(&executor, "async_panic");
    let topic = "async_panic".reliable().keep_all();
    let _subscription = node.create_async_subscription(topic, |msg: BasicTypes| async move {
        if msg.int64_value == 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("subscription");
    });
    let _service = node
        .create_async_service::<srv::Empty, _>("async_panic", |_: srv::Empty_Request| async move {
            panic!("service")
        });

    let publisher = node.create_publisher(topic).unwrap();
    for number in 0..2 {
        publisher.publish(message(number)).unwrap();
        assert_eq!(catch_spin(&mut executor).as_deref(), Some("subscription"));
    }

    let client = node.create_client::<srv::Empty>("async_panic").unwrap();
    let _response: Promise<srv::Empty_Response> =
        client.call(srv::Empty_Request::default()).unwrap();
    assert_eq!(catch_spin(&mut executor).as_deref(), Some("service"));
}

/// Timers follow a clock that is set by hand, also when it jumps.
#[test]
fn timers_follow_simulated_time() {
    let mut executor = executor();
    let node = node(&executor, "sim_time");
    let (clock, source) = Clock::with_source();
    let count = Arc::new(AtomicUsize::new(0));
    let count_cb = Arc::clone(&count);
    let _timer = node.create_timer_repeating(Duration::from_secs(10).clock(&clock), move || {
        count_cb.fetch_add(1, Ordering::Relaxed);
    });

    let spin = |executor: &mut Executor| {
        executor.spin(SpinOptions::new().timeout(Duration::from_millis(20)));
        count.swap(0, Ordering::Relaxed)
    };
    let seconds = |s: i64| s * 1_000_000_000;

    assert_eq!(spin(&mut executor), 0);
    source.set_ros_time_override(seconds(9));
    assert_eq!(spin(&mut executor), 0);
    source.set_ros_time_override(seconds(10));
    assert_eq!(spin(&mut executor), 1);
    // Several missed periods only count once.
    source.set_ros_time_override(seconds(55));
    assert_eq!(spin(&mut executor), 1);
    source.set_ros_time_override(seconds(59));
    assert_eq!(spin(&mut executor), 0);
    source.set_ros_time_override(seconds(60));
    assert_eq!(spin(&mut executor), 1);
}

/// A timer without a period runs again and again, without starving anything else, until
/// it is canceled.
#[test]
fn timer_with_zero_period() {
    let mut executor = executor_with_threads(1);
    let node = node(&executor, "zero_period");
    let zero = Arc::new(AtomicUsize::new(0));
    let other = Arc::new(AtomicUsize::new(0));
    let zero_cb = Arc::clone(&zero);
    let timer = node
        .create_timer_repeating(Duration::ZERO, move || {
            zero_cb.fetch_add(1, Ordering::Relaxed);
        })
        .unwrap();
    let other_cb = Arc::clone(&other);
    let _other = node.create_timer_repeating(Duration::from_millis(1), move || {
        other_cb.fetch_add(1, Ordering::Relaxed);
    });

    let options = || SpinOptions::new().timeout(Duration::from_millis(100));
    executor.spin(options());
    assert!(zero.load(Ordering::Relaxed) > 100);
    assert!(other.load(Ordering::Relaxed) > 20);

    timer.cancel().unwrap();
    executor.spin(options());
    let before = zero.load(Ordering::Relaxed);
    executor.spin(options());
    assert_eq!(zero.load(Ordering::Relaxed), before);

    timer.reset().unwrap();
    executor.spin(options());
    assert!(zero.load(Ordering::Relaxed) > before);
}

/// `spin_async` works without a Tokio context, also with a runtime that has no threads
/// of its own.
#[test]
fn spin_async_works_outside_of_tokio() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    for mut executor in [
        context().create_tokio_executor(),
        context().create_tokio_executor_with_runtime(runtime),
    ] {
        let node = node(&executor, "spin_async_outside");
        let count = Arc::new(AtomicUsize::new(0));
        let count_cb = Arc::clone(&count);
        let _timer = node.create_timer_repeating(Duration::from_millis(1), move || {
            count_cb.fetch_add(1, Ordering::Relaxed);
        });

        for i in 1..=2 {
            let options = SpinOptions::new().timeout(Duration::from_millis(50));
            let errors;
            (executor, errors) = futures::executor::block_on(executor.spin_async(options));
            assert!(errors.iter().all(|err| err.is_timeout()), "{errors:?}");
            assert!(count.load(Ordering::Relaxed) >= 5 * i);
        }
    }
}

/// Dropping the future of `spin_async` drops the executor inside it, which stops all
/// callbacks.
#[tokio::test(flavor = "multi_thread")]
async fn dropped_spin_async_stops_the_executor() {
    let current_thread = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    for executor in [
        context().create_tokio_executor_on_current_runtime(),
        context().create_tokio_executor(),
        context().create_tokio_executor_with_runtime(current_thread),
    ] {
        let node = node(&executor, "spin_async_dropped");
        let count = Arc::new(AtomicUsize::new(0));
        let count_cb = Arc::clone(&count);
        let _timer = node.create_timer_repeating(Duration::from_millis(1), move || {
            count_cb.fetch_add(1, Ordering::Relaxed);
        });

        let spin = executor.spin_async(SpinOptions::new());
        let result = tokio::time::timeout(Duration::from_millis(50), spin).await;
        assert!(result.is_err());

        tokio::time::sleep(Duration::from_millis(20)).await;
        let before = count.load(Ordering::Relaxed);
        assert!(before > 0);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(count.load(Ordering::Relaxed), before);
    }
}

/// A callback can end the spin that it runs in.
#[test]
fn halt_from_a_callback_ends_the_spin() {
    let mut executor = executor();
    let node = node(&executor, "halt_in_callback");
    let commands = Arc::clone(executor.commands());
    let _timer = node.create_timer_repeating(Duration::from_millis(1), move || {
        commands.halt_spinning();
    });

    let start = Instant::now();
    assert_eq!(executor.spin(SpinOptions::new()), []);
    assert!(start.elapsed() < LIMIT / 2);
}

/// Spin with the blocking function until one message has arrived.
fn receive_one_message(mut executor: Executor) {
    let node = node(&executor, "blocking_spin");
    let commands = Arc::clone(executor.commands());
    let count = Arc::new(AtomicUsize::new(0));
    let count_cb = Arc::clone(&count);
    let _subscription = node
        .create_subscription("blocking_spin", move |_: Empty| {
            count_cb.fetch_add(1, Ordering::SeqCst);
            commands.halt_spinning();
        })
        .unwrap();
    let publisher = node.create_publisher("blocking_spin").unwrap();
    publisher.publish(Empty::default()).unwrap();

    assert_eq!(executor.spin(SpinOptions::new().timeout(LIMIT)), []);
    assert_eq!(count.load(Ordering::SeqCst), 1);
}

/// Tokio provides `spawn_blocking` for code that blocks, so spin has to work there.
#[tokio::test(flavor = "multi_thread")]
async fn blocking_spin_works_in_spawn_blocking() {
    let executor = executor_with_current();
    tokio::task::spawn_blocking(move || receive_one_message(executor))
        .await
        .unwrap();
}

/// Having entered a runtime does not make the current thread asynchronous.
#[test]
fn blocking_spin_works_with_an_entered_runtime() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();

    receive_one_message(executor_with_current());
    receive_one_message(executor_with_threads(2));
}

/// The user can follow the advice of [`RclrsError::WorkerPoisoned`] right away, also on a
/// runtime that does not run any task between two spins.
#[test]
fn dropping_a_poisoned_worker_takes_effect_immediately() {
    let current_thread = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    for mut executor in [
        executor_with_threads(2),
        context().create_tokio_executor_with_runtime(current_thread),
    ] {
        let node = node(&executor, "poisoned_worker");
        let worker = node.create_worker(());
        let timer = worker
            .create_timer_repeating(Duration::from_millis(1), || {
                panic!("expected panic of this test");
            })
            .unwrap();

        assert!(catch_spin(&mut executor).is_some());
        let options = || SpinOptions::new().timeout(Duration::from_millis(1));
        assert_eq!(executor.spin(options()), [RclrsError::WorkerPoisoned]);

        drop(timer);
        drop(worker);
        assert_ne!(executor.spin(options()), [RclrsError::WorkerPoisoned]);
    }
}

/// A panic belongs to the spin in which it happened, also if it comes from the first poll
/// of an async callback.
#[test]
fn spin_once_reports_panics_of_async_callbacks() {
    let mut executor = executor_with_threads(4);
    let node = node(&executor, "spin_once_panic");
    let _service = node
        .create_async_service::<srv::Empty, _>("panics", |_: srv::Empty_Request| async {
            panic!("expected panic of this test");
        })
        .unwrap();
    let client = node.create_client::<srv::Empty>("panics").unwrap();

    // Thousands of expected messages would hide everything else.
    let print = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        if info.payload().downcast_ref() != Some(&"expected panic of this test") {
            print(info);
        }
    }));

    let mut missed = 0;
    for _ in 0..3000 {
        let _response: Promise<srv::Empty_Response> =
            client.call(srv::Empty_Request::default()).unwrap();
        let result = catch_unwind(AssertUnwindSafe(|| {
            executor.spin(SpinOptions::spin_once().timeout(LIMIT))
        }));
        missed += usize::from(result.is_ok());
    }

    assert_eq!(missed, 0);
}

/// Dropping entities and workers between two spins leaves nothing behind that waits for
/// the next one.
#[test]
fn dropped_pumps_finish_without_spinning() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let metrics = runtime.handle().metrics();
    let executor = context().create_tokio_executor_with_runtime(runtime);
    let node = node(&executor, "dropped_pumps");
    let tasks_before = metrics.num_alive_tasks();
    let payload = Arc::new(());

    for _ in 0..10 {
        let subscription = node.create_subscription("unused", |_: Empty| {}).unwrap();
        let worker = node.create_worker(Arc::clone(&payload));
        let on_worker = worker.create_subscription("unused", |_: Empty| {}).unwrap();
        // Give the pumps time to find out that they may not run.
        std::thread::sleep(Duration::from_millis(1));
        drop((subscription, on_worker, worker));
    }

    let deadline = Instant::now() + LIMIT;
    while metrics.num_alive_tasks() > tasks_before || Arc::strong_count(&payload) > 1 {
        assert!(Instant::now() < deadline, "pumps are still there");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// A blocking spin warns about an adopted runtime that nobody runs, because it would wait
/// forever.
#[test]
fn runtime_that_nobody_runs_is_noticed() {
    let build = || {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
    };
    let is_driven = |runtime: &tokio::runtime::Runtime, limit| {
        super::TokioExecutorRuntime::with_handle(runtime.handle().clone()).is_driven(limit)
    };

    assert!(!is_driven(&build(), Duration::from_millis(20)));

    let runtime = build();
    std::thread::scope(|scope| {
        let (stop, stopped) = futures::channel::oneshot::channel::<()>();
        let runtime = &runtime;
        scope.spawn(move || runtime.block_on(stopped));
        assert!(is_driven(runtime, LIMIT));
        drop(stop);
    });
}
