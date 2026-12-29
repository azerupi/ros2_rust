// #[cfg(test)]

pub(crate) mod graph_helpers;
pub(crate) use self::graph_helpers::*;

pub(crate) fn assert_send<T: Send>() {}
pub(crate) fn assert_sync<T: Sync>() {}

use crate::{Context, Executor, InitOptions, SpinOptions};
use std::{
    sync::atomic::{AtomicUsize, Ordering},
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
