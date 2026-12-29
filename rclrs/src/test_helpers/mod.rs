// #[cfg(test)]

pub(crate) mod graph_helpers;
pub(crate) use self::graph_helpers::*;

pub(crate) fn assert_send<T: Send>() {}
pub(crate) fn assert_sync<T: Sync>() {}

use crate::{
    Context, Executor, ExecutorChannel, ExecutorRuntime, ExecutorWorkerOptions, InitOptions,
    PayloadTask, RclrsError, SpinConditions, SpinOptions, Waitable, WeakActivityListener,
    WorkerChannel,
};
use futures::future::BoxFuture;
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc::{channel, Receiver, Sender},
        Arc,
    },
    time::{Duration, Instant},
};

/// Spins the executor until a condition returns true or timeout is reached.
/// Returns true if condition was met, false if timed out.
pub(crate) fn spin_until_condition<F>(
    executor: &mut Executor,
    mut condition: F,
    timeout: Duration,
) -> bool
where
    F: FnMut() -> bool,
{
    let start = Instant::now();
    while !condition() {
        if start.elapsed() >= timeout {
            return false;
        }
        executor.spin(SpinOptions::spin_once().timeout(Duration::from_millis(10)));
    }
    true
}

/// Generate the tests `basic` and `tokio` for each function, in a module of the same name.
/// The function gets the [`Executor`] as its argument.
macro_rules! test_on_all_executors {
    ($($test:ident),* $(,)?) => {$(
        mod $test {
            #[test]
            fn basic() -> impl std::process::Termination {
                use $crate::CreateBasicExecutor;

                super::$test($crate::test_helpers::isolated_context().create_basic_executor())
            }

            #[cfg(feature = "tokio-executor")]
            #[test]
            fn tokio() -> impl std::process::Termination {
                // The behavior should not depend on how many cores the machine has.
                super::$test($crate::executor::executor_with_threads(4))
            }
        }
    )*};
}
pub(crate) use test_on_all_executors;

/// A context with a domain that most likely no other test uses at the same time. The same
/// test can run on several executors in parallel, and they must not hear each other.
pub(crate) fn isolated_context() -> Context {
    static NEXT: AtomicUsize = AtomicUsize::new(0);

    // The other tests use the default domain, and test_graph_empty uses 98 or 99.
    let default = std::env::var("ROS_DOMAIN_ID")
        .ok()
        .and_then(|id| id.parse().ok());
    let domain_id = loop {
        let id = 1 + NEXT.fetch_add(1, Ordering::Relaxed) % 97;
        if default != Some(id) {
            break id;
        }
    };
    let options = InitOptions::default().with_domain_id(Some(domain_id));

    Context::new([], options).unwrap()
}

/// An executor that never runs anything. It hands its waitables to the test instead.
#[derive(Clone)]
pub(crate) struct WaitableCollector {
    waitables: Sender<Waitable>,
}

impl WaitableCollector {
    pub(crate) fn new() -> (Self, Receiver<Waitable>) {
        let (waitables, receiver) = channel();

        (Self { waitables }, receiver)
    }
}

impl ExecutorRuntime for WaitableCollector {
    fn channel(&self) -> Arc<dyn ExecutorChannel> {
        Arc::new(self.clone())
    }

    fn spin(&mut self, _: SpinConditions) -> Vec<RclrsError> {
        unimplemented!()
    }

    fn spin_async(
        self: Box<Self>,
        _: SpinConditions,
    ) -> BoxFuture<'static, (Box<dyn ExecutorRuntime>, Vec<RclrsError>)> {
        unimplemented!()
    }
}

impl ExecutorChannel for WaitableCollector {
    fn create_worker(&self, _: ExecutorWorkerOptions) -> Arc<dyn WorkerChannel> {
        Arc::new(self.clone())
    }

    fn wake_all_wait_sets(&self) {}
}

impl WorkerChannel for WaitableCollector {
    fn add_async_task(&self, _: BoxFuture<'static, ()>) {}

    fn add_to_wait_set(&self, waitable: Waitable) {
        let _ = self.waitables.send(waitable);
    }

    fn send_payload_task(&self, _: PayloadTask) {}

    fn add_activity_listener(&self, _: WeakActivityListener) {}
}
