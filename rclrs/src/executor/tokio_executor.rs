//! Executor on top of a Tokio runtime.
//!
//! The work is spread over [pumps][pump]: Tokio tasks that each own a payload and run
//! everything that uses it one at a time. Every [`Worker`][crate::Worker] is one pump, and
//! so is every node. Tokio decides which thread runs which pump.
//!
//! This only runs tasks so far, not the callbacks of subscriptions and other primitives.
//!
//! Callbacks only *start* while the executor is spinning, and none is running when spin
//! returns. Everything that was started with
//! [`ExecutorCommands::run`][crate::ExecutorCommands::run] is an ordinary Tokio task, which
//! also continues between two spins.
//!
//! If a callback panics, no other callback starts, and once the running ones are done
//! the panic continues out of [`Executor::spin`].

mod pump;
mod spin;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use futures::future::BoxFuture;
use tokio::runtime::{Handle, Runtime};

use pump::PumpShared;
use spin::ExecutorShared;

use super::Executor;
use crate::{
    log_error, Context, ExecutorChannel, ExecutorRuntime, ExecutorWorkerOptions, PayloadTask,
    RclPrimitiveKind, RclrsError, SpinConditions, Waitable, WeakActivityListener, WorkerChannel,
};

/// This trait allows [`Context`] to create an executor that is based on Tokio.
pub trait CreateTokioExecutor {
    /// Create an executor that runs workers in parallel, on a Tokio runtime
    /// with one thread for each CPU core.
    fn create_tokio_executor(&self) -> Executor;
}

impl CreateTokioExecutor for Context {
    fn create_tokio_executor(&self) -> Executor {
        self.create_executor(TokioExecutorRuntime::new())
    }
}

/// The runtime of the Tokio executor. Create one with [`CreateTokioExecutor`].
pub struct TokioExecutorRuntime {
    /// `None` only during the drop.
    runtime: Option<Runtime>,
    shared: Arc<ExecutorShared>,
}

impl TokioExecutorRuntime {
    fn new() -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("Failed to create Tokio runtime for rclrs executor");

        Self::with_runtime(runtime)
    }

    fn with_runtime(runtime: Runtime) -> Self {
        Self {
            shared: ExecutorShared::new(runtime.handle().clone()),
            runtime: Some(runtime),
        }
    }
}

impl ExecutorRuntime for TokioExecutorRuntime {
    fn channel(&self) -> Arc<dyn ExecutorChannel> {
        Arc::new(TokioExecutorChannel {
            shared: Arc::clone(&self.shared),
        })
    }

    fn spin(&mut self, conditions: SpinConditions) -> Vec<RclrsError> {
        let spin = Arc::clone(&self.shared).spin(conditions);

        self.shared.handle().block_on(spin).into_errors()
    }

    fn spin_async(
        self: Box<Self>,
        conditions: SpinConditions,
    ) -> BoxFuture<'static, (Box<dyn ExecutorRuntime>, Vec<RclrsError>)> {
        Box::pin(async move {
            let spin = Arc::clone(&self.shared).spin(conditions);
            // This future may run on another runtime, or on none.
            let errors = match self.shared.handle().spawn(spin).await {
                Ok(outcome) => outcome.into_errors(),
                Err(err) => std::panic::resume_unwind(err.into_panic()),
            };

            (self as Box<dyn ExecutorRuntime>, errors)
        })
    }
}

impl Drop for TokioExecutorRuntime {
    fn drop(&mut self) {
        // This also drops the pumps, because they are tasks of the runtime.
        if let Some(runtime) = self.runtime.take() {
            if Handle::try_current().is_ok() {
                // Tokio does not allow to wait for a runtime in an async context.
                runtime.shutdown_background();
            }
        }
    }
}

struct TokioExecutorChannel {
    shared: Arc<ExecutorShared>,
}

impl ExecutorChannel for TokioExecutorChannel {
    fn create_worker(&self, options: ExecutorWorkerOptions) -> Arc<dyn WorkerChannel> {
        Arc::new(TokioWorkerChannel {
            pump: PumpShared::spawn(&self.shared, options.payload),
        })
    }

    fn wake_all_wait_sets(&self) {
        self.shared.wake();
    }
}

/// The channel of a [`Worker`][crate::Worker]. Everything goes to the same pump.
struct TokioWorkerChannel {
    pump: Arc<PumpShared>,
}

impl WorkerChannel for TokioWorkerChannel {
    fn add_async_task(&self, f: BoxFuture<'static, ()>) {
        self.pump.executor().handle().spawn(f);
    }

    fn add_to_wait_set(&self, new_entity: Waitable) {
        if new_entity.kind() != RclPrimitiveKind::GuardCondition {
            log_error!(
                "rclrs.executor.tokio_executor",
                "The Tokio executor cannot run the callbacks of primitives yet",
            );
        }
    }

    fn send_payload_task(&self, f: PayloadTask) {
        self.pump.send_task(f);
    }

    fn add_activity_listener(&self, listener: WeakActivityListener) {
        self.pump.add_listener(listener);
    }
}

impl Drop for TokioWorkerChannel {
    fn drop(&mut self) {
        self.pump.seal();
    }
}
