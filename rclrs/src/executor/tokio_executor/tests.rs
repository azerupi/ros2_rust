//! Tests for what the Tokio executor promises about when and where callbacks run.

use std::{
    panic::{catch_unwind, AssertUnwindSafe},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Barrier,
    },
    thread,
    time::{Duration, Instant},
};

use super::{pump::close_and_drain, TokioExecutorRuntime};
use crate::{test_helpers::isolated_context, *};

/// Long enough for anything that should happen, so it only matters when a test fails.
const LIMIT: Duration = Duration::from_secs(10);

fn executor_with_threads(threads: usize) -> Executor {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()
        .unwrap();

    isolated_context().create_executor(TokioExecutorRuntime::with_runtime(runtime))
}

fn node(executor: &Executor, name: &str) -> Node {
    executor
        .create_node(name.start_parameter_services(false))
        .unwrap()
}

fn catch_spin(executor: &mut Executor) -> Option<String> {
    let result = catch_unwind(AssertUnwindSafe(|| {
        executor.spin(SpinOptions::new().timeout(LIMIT))
    }));

    result
        .err()
        .map(|panic| panic.downcast_ref::<String>().unwrap().clone())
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

/// The future of `spin_async` does not have to run on Tokio. Dropping it early stops the
/// executor, also inside of another runtime.
#[test]
fn spin_async_works_everywhere() {
    let executor = isolated_context().create_tokio_executor();
    let worker = node(&executor, "spin_async").create_worker(());

    let options = SpinOptions::new().timeout(LIMIT);
    let spin = executor.spin_async(options.until_promise_resolved(worker.run(|_| ())));
    let (executor, errors) = futures::executor::block_on(spin);
    assert_eq!(errors, []);

    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let spin = executor.spin_async(SpinOptions::new());
        let result = tokio::time::timeout(Duration::from_millis(1), spin).await;
        assert!(result.is_err());
        assert!(worker.run(|_| ()).await.is_err());
    });
}

/// Many short spins run everything, and nothing runs in between.
#[test]
fn nothing_runs_between_spins() {
    const COUNT: usize = 5_000;

    let mut executor = executor_with_threads(4);
    let node = node(&executor, "between_spins");
    let is_spinning = Arc::new(AtomicBool::new(false));
    let count = Arc::new(AtomicUsize::new(0));
    let workers = [(); 4].map(|_| node.create_worker(()));

    thread::scope(|scope| {
        scope.spawn(|| {
            for _ in 0..COUNT {
                for worker in &workers {
                    let is_spinning = Arc::clone(&is_spinning);
                    let count = Arc::clone(&count);
                    drop(worker.run(move |_| {
                        assert!(is_spinning.load(Ordering::SeqCst), "started after a spin");
                        if count.fetch_add(1, Ordering::SeqCst) % 1000 == 0 {
                            thread::sleep(Duration::from_millis(1));
                        }
                        assert!(is_spinning.load(Ordering::SeqCst), "the spin did not wait");
                    }));
                }
            }
        });

        let deadline = Instant::now() + LIMIT;
        for spins in 0.. {
            if count.load(Ordering::SeqCst) == 4 * COUNT {
                break;
            }
            assert!(Instant::now() < deadline, "{count:?} after {spins} spins");

            is_spinning.store(true, Ordering::SeqCst);
            let options = if spins % 2 == 0 {
                SpinOptions::spin_once()
            } else {
                SpinOptions::new()
            };
            executor.spin(options.timeout(Duration::from_micros(100)));
            is_spinning.store(false, Ordering::SeqCst);
        }
    });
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

/// A panic comes out of the spin in which it happens. The executor can go on after that.
#[test]
fn panics_continue_out_of_spin() {
    let mut executor = isolated_context().create_tokio_executor();
    let worker = node(&executor, "panics").create_worker(());

    for message in ["first", "second"] {
        drop(worker.run(move |_| panic!("{message}")));
        assert_eq!(catch_spin(&mut executor).as_deref(), Some(message));
    }
}
