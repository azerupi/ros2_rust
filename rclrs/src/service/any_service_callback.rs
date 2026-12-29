use rosidl_runtime_rs::Service;

use crate::{NodeServiceCallback, WorkerServiceCallback};

/// An enum capturing the various possible function signatures for service callbacks.
pub enum AnyServiceCallback<T, Payload>
where
    T: Service,
    Payload: 'static + Send,
{
    /// A callback in the Node scope
    Node(NodeServiceCallback<T>),
    /// A callback in the worker scope
    Worker(WorkerServiceCallback<T, Payload>),
}

impl<T: Service> From<NodeServiceCallback<T>> for AnyServiceCallback<T, ()> {
    fn from(value: NodeServiceCallback<T>) -> Self {
        AnyServiceCallback::Node(value)
    }
}

impl<T: Service, Payload: 'static + Send> From<WorkerServiceCallback<T, Payload>>
    for AnyServiceCallback<T, Payload>
{
    fn from(value: WorkerServiceCallback<T, Payload>) -> Self {
        AnyServiceCallback::Worker(value)
    }
}
