//! Tests for what the Tokio executor promises about when and where callbacks run. They
//! publish within one process, so a message is available as soon as `publish` returns.

use std::{
    any::Any,
    panic::{catch_unwind, AssertUnwindSafe},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Barrier, Mutex,
    },
    thread,
    time::{Duration, Instant},
};

use futures::FutureExt;
use ros_env::test_msgs::{
    msg::{BasicTypes, Empty},
    srv::{self, Empty_Request, Empty_Response},
};
use tokio::runtime::{Handle, Runtime};

use super::{pump::close_and_drain, TokioExecutorRuntime};
use crate::{test_helpers::isolated_context, *};

/// Long enough for anything that should happen, so it only matters when a test fails.
const LIMIT: Duration = Duration::from_secs(10);

pub(crate) fn executor_with_threads(threads: usize) -> Executor {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()
        .unwrap();

    isolated_context().create_tokio_executor_with_runtime(runtime)
}

fn current_thread_runtime() -> Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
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
    thread::scope(|scope| {
        let condition = &condition;
        scope.spawn(move || {
            let deadline = Instant::now() + LIMIT;
            while !condition() && Instant::now() < deadline {
                thread::sleep(Duration::from_micros(500));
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
        .map(|panic| panic.downcast_ref::<String>().unwrap().clone())
}

/// Every message arrives, in order and also under load.
#[test]
fn messages_arrive_in_order() {
    const COUNT: i64 = 20_000;

    let mut executor = executor_with_threads(4);
    let node = node(&executor, "order");
    let topic = "order".reliable().keep_all();
    let publisher = node.create_publisher(topic).unwrap();

    let received: [Arc<Mutex<Vec<i64>>>; 3] = Default::default();
    let numbers = Arc::clone(&received[0]);
    let _of_node = node.create_subscription(topic, move |msg: BasicTypes| {
        numbers.lock().unwrap().push(msg.int64_value);
    });
    let numbers = Arc::clone(&received[1]);
    let _of_worker = node
        .create_worker(())
        .create_subscription(topic, move |msg: BasicTypes| {
            numbers.lock().unwrap().push(msg.int64_value);
        });

    let numbers = Arc::clone(&received[2]);
    let _async = node.create_async_subscription(topic, move |msg: BasicTypes| {
        let numbers = Arc::clone(&numbers);
        async move {
            if msg.int64_value % 1000 == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            numbers.lock().unwrap().push(msg.int64_value);
        }
    });

    while publisher.get_subscription_count().unwrap() < received.len() {
        thread::sleep(Duration::from_millis(1));
    }

    thread::scope(|scope| {
        scope.spawn(|| {
            for number in 0..COUNT {
                publisher.publish(message(number)).unwrap();
            }
        });
        spin_until(&mut executor, || {
            let has_all =
                |numbers: &Arc<Mutex<Vec<_>>>| numbers.lock().unwrap().len() >= COUNT as _;
            received.iter().all(has_all)
        });
    });

    for numbers in &received {
        assert!(numbers.lock().unwrap().iter().copied().eq(0..COUNT));
    }
}

/// Messages from before the subscription can arrive before its callback is registered with
/// the middleware, so nothing reports them.
#[test]
fn messages_from_before_the_subscription_arrive() {
    // Zenoh keeps at most 42 messages for late subscriptions.
    const COUNT: i64 = 40;

    let mut executor = executor_with_threads(4);
    let node = node(&executor, "latched");
    let topic = "latched".transient_local().reliable().keep_all();
    let publisher = node.create_publisher(topic).unwrap();
    for number in 0..COUNT {
        publisher.publish(message(number)).unwrap();
    }

    let received: Arc<Mutex<Vec<i64>>> = Default::default();
    let numbers = Arc::clone(&received);
    let _subscription = node.create_subscription(topic, move |msg: BasicTypes| {
        numbers.lock().unwrap().push(msg.int64_value);
    });

    spin_until(&mut executor, || {
        received.lock().unwrap().len() >= COUNT as _
    });
    assert!(received.lock().unwrap().iter().copied().eq(0..COUNT));
}

/// Different workers run in parallel, and what belongs to one worker does not. Listeners see
/// the changes that tasks make.
#[test]
fn only_different_workers_run_in_parallel() {
    const COUNT: usize = 500;

    let mut executor = executor_with_threads(4);
    let node = node(&executor, "exclusive");
    let both_run = Arc::new(Barrier::new(2));
    let all_done = [(), ()].map(|_| {
        let worker = node.create_worker(0_usize);
        let is_running = Arc::new(AtomicBool::new(false));
        for _ in 0..COUNT {
            let both_run = Arc::clone(&both_run);
            let is_running = Arc::clone(&is_running);
            drop(worker.run(move |count| {
                assert!(!is_running.swap(true, Ordering::SeqCst));
                if *count == 0 {
                    both_run.wait();
                }
                *count += 1;
                thread::sleep(Duration::from_micros(1));
                is_running.store(false, Ordering::SeqCst);
            }));
        }

        worker.listen_until(|count| (*count == COUNT).then_some(()))
    });

    for done in all_done {
        let options = SpinOptions::new().timeout(LIMIT);
        assert_eq!(executor.spin(options.until_promise_resolved(done)), []);
    }
}

/// While an async subscription callback runs, the history setting of the subscription
/// decides which messages are kept. So the callback gets recent messages instead of a
/// growing backlog. Neither that nor a callback that never finishes holds up a spin.
#[test]
fn async_subscription_callbacks_apply_the_history_setting() {
    let mut executor = executor_with_threads(2);
    let node = node(&executor, "history");
    let received: Arc<Mutex<Vec<i64>>> = Default::default();
    let received_cb = Arc::clone(&received);
    let (finish, may_finish) = tokio::sync::watch::channel(false);
    let topic = "history".reliable().keep_last(1);
    let _subscription = node.create_async_subscription(topic, move |msg: BasicTypes| {
        received_cb.lock().unwrap().push(msg.int64_value);
        let mut may_finish = may_finish.clone();
        async move {
            may_finish.wait_for(|may_finish| *may_finish).await.unwrap();
        }
    });
    let publisher = node.create_publisher(topic).unwrap();

    publisher.publish(message(0)).unwrap();
    spin_until(&mut executor, || received.lock().unwrap().len() == 1);
    for number in 1..=10 {
        publisher.publish(message(number)).unwrap();
        executor.spin(SpinOptions::new().timeout(Duration::from_millis(2)));
    }
    assert_eq!(*received.lock().unwrap(), [0]);

    finish.send(true).unwrap();
    spin_until(&mut executor, || received.lock().unwrap().len() == 2);
    assert_eq!(*received.lock().unwrap(), [0, 10]);
}

/// One slow async request does not hold up the next one, not even with a single thread.
#[test]
fn async_requests_run_in_parallel() {
    let mut executor = executor_with_threads(1);
    let node = node(&executor, "parallel_requests");
    let all_run = Arc::new(tokio::sync::Barrier::new(3));
    let _service =
        node.create_async_service::<srv::Empty, _>("barrier", move |_: Empty_Request| {
            let all_run = Arc::clone(&all_run);
            async move {
                all_run.wait().await;
                Empty_Response::default()
            }
        });

    let client = node.create_client::<srv::Empty>("barrier").unwrap();
    let responses: Vec<Promise<Empty_Response>> = (0..3)
        .map(|_| client.call(Empty_Request::default()).unwrap())
        .collect();
    let all = executor.commands().run(async move {
        futures::future::try_join_all(responses).await.unwrap();
    });
    let options = SpinOptions::new().timeout(LIMIT);
    assert_eq!(executor.spin(options.until_promise_resolved(all)), []);
}

/// No message stays behind in the mailbox of a pump that goes away, or its promise would never
/// finish.
#[test]
fn closed_mailboxes_are_empty() {
    for round in 0..5_000 {
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let message = Arc::new(());
        let sent = Arc::clone(&message);
        let start = Barrier::new(2);
        thread::scope(|scope| {
            scope.spawn(|| {
                start.wait();
                for _ in 0..round % 50 {
                    std::hint::spin_loop();
                }
                close_and_drain(&mut receiver);
                drop(receiver);
            });
            start.wait();
            let _ = sender.send(sent);
        });

        assert_eq!(Arc::strong_count(&message), 1, "lost in round {round}");
    }
}

/// The future of `spin_async` does not have to run on Tokio.
#[test]
fn spin_async_works_outside_of_tokio() {
    for mut executor in [
        isolated_context().create_tokio_executor(),
        isolated_context().create_tokio_executor_with_runtime(current_thread_runtime()),
    ] {
        let worker = node(&executor, "spin_async").create_worker(());
        for _ in 0..2 {
            let options = SpinOptions::new().timeout(LIMIT);
            let spin = executor.spin_async(options.until_promise_resolved(worker.run(|_| ())));
            let errors;
            (executor, errors) = futures::executor::block_on(spin);
            assert_eq!(errors, []);
        }
    }
}

/// Dropping the future of `spin_async` drops the executor. Nothing of it stays behind on a
/// runtime that it shares, although there still are entities.
#[test]
fn dropping_spin_async_stops_the_executor() {
    type Create = fn(Context) -> Executor;

    let create_shared =
        |context: Context| context.create_tokio_executor_with_handle(Handle::current());
    let create_own = |context: Context| context.create_tokio_executor();
    let create_on_current_thread =
        |context: Context| context.create_tokio_executor_with_runtime(current_thread_runtime());
    let current_thread = current_thread_runtime();
    let multi_thread = Runtime::new().unwrap();

    let cases: [(_, Create); 4] = [
        (&current_thread, create_shared),
        (&multi_thread, create_shared),
        (&multi_thread, create_own),
        (&multi_thread, create_on_current_thread),
    ];
    for (runtime, create) in cases {
        runtime.block_on(async {
            let executor = create(isolated_context());
            let node = node(&executor, "spin_async_dropped");
            let worker = node.create_worker(());
            let count = Arc::new(AtomicUsize::new(0));
            let count_cb = Arc::clone(&count);
            let _timer = worker.create_timer_repeating(Duration::from_millis(1), move || {
                count_cb.fetch_add(1, Ordering::Relaxed);
            });

            // Async callbacks that never finish do not stay behind either.
            let started = Arc::new(AtomicUsize::new(0));
            let started_cb = Arc::clone(&started);
            let _subscription = node.create_async_subscription("never_ends", move |_: Empty| {
                started_cb.fetch_add(1, Ordering::Relaxed);
                std::future::pending()
            });
            let started_cb = Arc::clone(&started);
            let _service = node.create_async_service::<srv::Empty, _>(
                "never_ends",
                move |_: Empty_Request| {
                    started_cb.fetch_add(1, Ordering::Relaxed);
                    std::future::pending::<Empty_Response>()
                },
            );
            let publisher = node.create_publisher("never_ends").unwrap();
            let client = node.create_client::<srv::Empty>("never_ends").unwrap();
            while publisher.get_subscription_count().unwrap() == 0
                || !client.service_is_ready().unwrap()
            {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            publisher.publish(Empty::default()).unwrap();
            let _response: Promise<Empty_Response> = client.call(Empty_Request::default()).unwrap();

            let spin = executor.spin_async(SpinOptions::new());
            let result = tokio::time::timeout(Duration::from_millis(50), spin).await;
            assert!(result.is_err());
            assert!(count.load(Ordering::Relaxed) > 0);
            assert_eq!(started.load(Ordering::Relaxed), 2);

            // The node has a task that watches the graph, which ends together with the node.
            let deadline = Instant::now() + LIMIT;
            while Handle::current().metrics().num_alive_tasks() > 1 {
                assert!(Instant::now() < deadline, "there still are tasks");
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            assert!(worker.run(|_| ()).await.is_err());
        });
    }
}

/// The blocking spin works wherever Tokio allows it, and returns an error elsewhere.
#[test]
fn blocking_spin_in_a_runtime() {
    let runtime = Runtime::new().unwrap();
    let handle = runtime.handle();
    let spin = |mut executor: Executor| {
        let done = executor.commands().run(async {});

        executor.spin(
            SpinOptions::new()
                .until_promise_resolved(done)
                .timeout(LIMIT),
        )
    };
    let shared = || isolated_context().create_tokio_executor_with_handle(handle.clone());

    assert_eq!(spin(shared()), []);
    let _guard = runtime.enter();
    assert_eq!(spin(shared()), []);
    assert_eq!(spin(executor_with_threads(1)), []);
    let on_current_thread =
        isolated_context().create_tokio_executor_with_runtime(current_thread_runtime());
    assert_eq!(spin(on_current_thread), []);
    runtime.block_on(async {
        let executor = shared();
        let errors = tokio::task::spawn_blocking(move || spin(executor)).await;
        assert_eq!(errors.unwrap(), []);

        assert_eq!(spin(shared()), [RclrsError::BlockingSpinInAsyncContext]);
    });
}

/// The blocking spin warns about a runtime that nobody runs, because it would wait forever.
#[test]
fn runtime_that_nobody_runs_is_noticed() {
    let runtime = current_thread_runtime();
    let executor = TokioExecutorRuntime::with_handle(runtime.handle().clone());

    assert!(!executor.is_driven(Duration::from_millis(20)));
    thread::scope(|scope| {
        let (stop, stopped) = futures::channel::oneshot::channel::<()>();
        let runtime = &runtime;
        scope.spawn(move || runtime.block_on(stopped));
        assert!(executor.is_driven(LIMIT));
        drop(stop);
    });
}

/// Many short spins neither lose a message nor run a callback in between.
#[test]
fn nothing_runs_between_spins() {
    const COUNT: usize = 5_000;

    let mut executor = executor_with_threads(4);
    let node = node(&executor, "between_spins");
    let topic = "between_spins".reliable().keep_all();
    let is_spinning = Arc::new(AtomicBool::new(false));
    let count = Arc::new(AtomicUsize::new(0));
    let mut subscriptions: Vec<Box<dyn Any>> = Vec::new();
    for _ in 0..4 {
        let is_spinning = Arc::clone(&is_spinning);
        let count = Arc::clone(&count);
        let worker = node.create_worker(());
        subscriptions.push(Box::new(worker.create_subscription(
            topic,
            move |_: Empty| {
                assert!(is_spinning.load(Ordering::SeqCst), "started after a spin");
                if count.fetch_add(1, Ordering::SeqCst) % 1000 == 0 {
                    thread::sleep(Duration::from_millis(1));
                }
                assert!(is_spinning.load(Ordering::SeqCst), "the spin did not wait");
            },
        )));
    }

    let publisher = node.create_publisher(topic).unwrap();
    thread::scope(|scope| {
        scope.spawn(|| {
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
            let options = if spins % 2 == 0 {
                SpinOptions::spin_once()
            } else {
                SpinOptions::new()
            };
            executor.spin(options.timeout(Duration::from_micros(100)));
            is_spinning.store(false, Ordering::SeqCst);
            std::hint::spin_loop();
        }
    });
    assert_eq!(count.load(Ordering::SeqCst), 4 * COUNT);
}

/// `spin_once` waits until something ran, and otherwise for its timeout.
#[test]
fn spin_once_waits_for_work() {
    let mut executor = isolated_context().create_tokio_executor();
    let worker = node(&executor, "spin_once").create_worker(0);

    let start = Instant::now();
    let errors = executor.spin(SpinOptions::spin_once().timeout(Duration::from_millis(50)));
    assert!(matches!(&errors[..], [error] if error.is_timeout()));
    assert!(start.elapsed() >= Duration::from_millis(50));

    let mut result = thread::scope(|scope| {
        let result = scope.spawn(|| {
            thread::sleep(Duration::from_millis(20));

            worker.run(|_| ())
        });
        assert_eq!(executor.spin(SpinOptions::spin_once().timeout(LIMIT)), []);

        result.join().unwrap()
    });
    assert_eq!(result.try_recv(), Ok(Some(())));
}

/// `spin_once` and a spin without any time run everything that is ready, but nothing that
/// arrives later. So they end even if a callback produces more and more work, or never
/// finishes.
#[test]
fn passes_run_what_is_ready() {
    let mut executor = executor_with_threads(4);
    let node = node(&executor, "passes");
    let topic = "ready".reliable().keep_all();
    let count = Arc::new(AtomicUsize::new(0));
    let subscriptions = [(); 5].map(|_| {
        let count = Arc::clone(&count);

        node.create_subscription(topic, move |_: Empty| {
            count.fetch_add(1, Ordering::SeqCst);
        })
    });
    let _suspended = node.create_async_subscription(topic, |_: Empty| std::future::pending());

    let feedback = node.create_publisher("feedback").unwrap();
    let feedback_count = Arc::new(AtomicUsize::new(0));
    let (feedback_cb, count_cb) = (Arc::clone(&feedback), Arc::clone(&feedback_count));
    let _feedback = node.create_subscription("feedback", move |_: Empty| {
        count_cb.fetch_add(1, Ordering::SeqCst);
        for _ in 0..2 {
            feedback_cb.publish(Empty::default()).unwrap();
        }
    });
    feedback.publish(Empty::default()).unwrap();

    let publisher = node.create_publisher(topic).unwrap();
    for i in 1..=50 {
        publisher.publish(Empty::default()).unwrap();
        if i % 2 == 0 {
            assert_eq!(executor.spin(SpinOptions::spin_once()), []);
        } else {
            executor.spin(SpinOptions::new().timeout(Duration::ZERO));
        }

        assert_eq!(count.load(Ordering::SeqCst), i * subscriptions.len());
        let feedback_count = feedback_count.load(Ordering::SeqCst);
        assert!((i..=65 * i).contains(&feedback_count), "{feedback_count}");
    }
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

/// A timer without a period runs again and again, without starving anything else, until it is
/// canceled.
#[test]
fn timers_can_have_no_period() {
    let mut executor = executor_with_threads(1);
    let node = node(&executor, "zero_period");
    let counts: [Arc<AtomicUsize>; 2] = Default::default();
    let [timer, _other] = [0, 1].map(|i| {
        let count = Arc::clone(&counts[i]);
        let callback = move || {
            count.fetch_add(1, Ordering::Relaxed);
        };

        node.create_timer_repeating(Duration::from_millis(i as u64), callback)
            .unwrap()
    });
    let mut spin = || {
        executor.spin(SpinOptions::new().timeout(Duration::from_millis(100)));

        [0, 1].map(|i| counts[i].swap(0, Ordering::Relaxed))
    };

    let [zero, other] = spin();
    assert!(zero > 100 && other > 20, "{zero} {other}");
    timer.cancel().unwrap();
    assert_eq!(spin()[0], 0);
    timer.reset().unwrap();
    assert!(spin()[0] > 100);
}

/// A panic comes out of the spin in which it happens. Nothing runs with the payload of the
/// worker after that, and the executor only continues once the worker is gone.
#[test]
fn panics_poison_their_worker() {
    // This runtime cannot do anything between two spins.
    let mut executor =
        isolated_context().create_tokio_executor_with_runtime(current_thread_runtime());
    let node = node(&executor, "panics");

    for message in ["first", "second"] {
        let worker = node.create_worker(());
        let timer = worker.create_timer_repeating(Duration::from_secs(3600), || {});
        drop(worker.run(move |_| panic!("{message}")));
        assert_eq!(catch_spin(&mut executor).as_deref(), Some(message));

        let task = worker.run(|_| ());
        let mut spin = || executor.spin(SpinOptions::new().timeout(Duration::from_millis(10)));
        assert_eq!(spin(), [RclrsError::WorkerPoisoned]);
        drop(worker);
        assert_eq!(spin(), [RclrsError::WorkerPoisoned]);
        drop(timer);
        assert_ne!(spin(), [RclrsError::WorkerPoisoned]);
        assert!(task.now_or_never().is_none_or(|result| result.is_err()));
    }
}

/// Panics of node callbacks also come out of the spin, and of async ones both before and
/// after they were suspended. The executor can go on right away, since they have no payload.
#[test]
fn panics_of_callbacks_continue_out_of_spin() {
    let mut executor = isolated_context().create_tokio_executor();
    let node = node(&executor, "panics");
    let _sync = node.create_subscription("sync_panic", |_: Empty| panic!("{}", "sync"));
    let _async = node.create_async_subscription("async_panic", |message: BasicTypes| async move {
        if message.int64_value == 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("{}", "async");
    });
    let sync = node.create_publisher("sync_panic").unwrap();
    let asynchronous = node.create_publisher("async_panic").unwrap();

    for number in 0..2 {
        sync.publish(Empty::default()).unwrap();
        assert_eq!(catch_spin(&mut executor).as_deref(), Some("sync"));
        asynchronous.publish(message(number)).unwrap();
        assert_eq!(catch_spin(&mut executor).as_deref(), Some("async"));
    }
}

/// A panic also belongs to the right spin if it comes from the first poll of an async
/// callback, which runs in another task.
#[test]
fn spin_once_reports_panics_of_async_callbacks() {
    let mut executor = executor_with_threads(4);
    let node = node(&executor, "spin_once_panic");
    let _service =
        node.create_async_service::<srv::Empty, _>("spin_once_panic", |_: Empty_Request| async {
            // Unlike `panic!`, this does not print anything.
            std::panic::resume_unwind(Box::new(()))
        });
    let client = node.create_client::<srv::Empty>("spin_once_panic").unwrap();

    for _ in 0..1000 {
        let _response: Promise<Empty_Response> = client.call(Empty_Request::default()).unwrap();
        let spin = AssertUnwindSafe(|| executor.spin(SpinOptions::spin_once().timeout(LIMIT)));
        assert!(catch_unwind(spin).is_err());
    }
}

/// A callback can drop its own subscription. It never runs again, and what it captured
/// is dropped once it returns.
#[test]
fn subscription_can_be_dropped_by_its_own_callback() {
    let mut executor = isolated_context().create_tokio_executor();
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

/// Dropping entities and workers cleans them up without the help of a spin, also if they
/// have received something.
#[test]
fn dropped_entities_are_cleaned_up_without_spinning() {
    let runtime = Runtime::new().unwrap();
    let metrics = runtime.handle().metrics();
    let executor = isolated_context().create_tokio_executor_with_runtime(runtime);
    let node = node(&executor, "drop_idle");
    let publisher = node.create_publisher("drop_idle").unwrap();
    let tasks_before = metrics.num_alive_tasks();
    let payload = Arc::new(());

    for _ in 0..10 {
        let worker = node.create_worker(Arc::clone(&payload));
        let captured = Arc::new(());
        let clone = Arc::clone(&captured);
        let subscription = worker.create_subscription("drop_idle", move |_: Empty| {
            let _ = &clone;
        });
        publisher.publish(Empty::default()).unwrap();
        // Give the pump time to find out that it may not run.
        thread::sleep(Duration::from_millis(1));

        drop(subscription);
        assert_eq!(Arc::strong_count(&captured), 1);
        drop(worker);
    }

    let deadline = Instant::now() + LIMIT;
    while metrics.num_alive_tasks() > tasks_before || Arc::strong_count(&payload) > 1 {
        assert!(Instant::now() < deadline, "pumps are still there");
        thread::sleep(Duration::from_millis(1));
    }
}

/// Entities come and go on other threads while they receive messages. They can also outlive
/// their executor, and creating more of them is harmless.
#[test]
fn entities_can_come_and_go_at_any_time() {
    let mut executor = executor_with_threads(4);
    let node = node(&executor, "churn");
    let publisher = node.create_publisher("churn").unwrap();
    let is_done = AtomicBool::new(false);
    let create = || {
        let worker = node.create_worker(0_usize);
        let of_worker = worker.create_subscription("churn", |n: &mut usize, _: Empty| *n += 1);

        (
            of_worker.unwrap(),
            node.create_subscription("churn", |_: Empty| {}).unwrap(),
        )
    };

    let survivors = thread::scope(|scope| {
        scope.spawn(|| {
            while !is_done.load(Ordering::Relaxed) {
                publisher.publish(Empty::default()).unwrap();

                // Without a pause this thread starves the ones that drop subscriptions,
                // since they need the same mutex of Fast DDS.
                thread::sleep(Duration::from_micros(20));
            }
        });
        let churn = || {
            for _ in 0..100 {
                let _entities = create();
                thread::sleep(Duration::from_micros(200));
            }

            create()
        };
        let threads = [scope.spawn(churn), scope.spawn(churn), scope.spawn(churn)];
        spin_until(&mut executor, || threads.iter().all(|t| t.is_finished()));
        drop(executor);
        is_done.store(true, Ordering::Relaxed);

        threads.map(|thread| thread.join().unwrap())
    });

    let late = create();
    publisher.publish(Empty::default()).unwrap();
    drop((survivors, late));
}
