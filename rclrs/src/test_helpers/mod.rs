// #[cfg(test)]

pub(crate) mod graph_helpers;
pub(crate) use self::graph_helpers::*;

pub(crate) fn assert_send<T: Send>() {}
pub(crate) fn assert_sync<T: Sync>() {}

use crate::{
    Executor, ExecutorChannel, ExecutorRuntime, ExecutorWorkerOptions, PayloadTask, RclrsError,
    SpinConditions, SpinOptions, Waitable, WeakActivityListener, WorkerChannel,
};
use futures::future::BoxFuture;
use std::{
    sync::{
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

/// A context with a domain that most likely no other test uses at the same time.
#[cfg(feature = "tokio-executor")]
pub(crate) fn isolated_context() -> crate::Context {
    use crate::{Context, InitOptions};
    use std::sync::atomic::{AtomicUsize, Ordering};

    static NEXT: AtomicUsize = AtomicUsize::new(0);

    // 0 is the default domain, and not every number above 101 works.
    let domain_id = 1 + NEXT.fetch_add(1, Ordering::Relaxed) % 100;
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
