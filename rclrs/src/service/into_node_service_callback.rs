use rosidl_runtime_rs::Service;

use crate::{AnyServiceCallback, NodeServiceCallback, RequestId, ServiceInfo};

/// A trait to deduce regular callbacks of services.
///
/// Users of rclrs never need to use this trait directly.
///
/// Three callback signatures are supported:
/// - [`FnMut`] ( `Request` ) -> `Response`
/// - [`FnMut`] ( `Request`, [`RequestId`] ) -> `Response`
/// - [`FnMut`] ( `Request`, [`ServiceInfo`] ) -> `Response`
pub trait IntoNodeServiceCallback<T, Args>: Send + 'static
where
    T: Service,
{
    /// Converts the callback into an enum.
    ///
    /// User code never needs to call this function.
    fn into_node_service_callback(self) -> AnyServiceCallback<T, ()>;
}

impl<T, Func> IntoNodeServiceCallback<T, ()> for Func
where
    T: Service,
    Func: FnMut(T::Request) -> T::Response + Send + 'static,
{
    fn into_node_service_callback(self) -> AnyServiceCallback<T, ()> {
        NodeServiceCallback::SyncOnlyRequest(Box::new(self)).into()
    }
}

impl<T, Func> IntoNodeServiceCallback<T, RequestId> for Func
where
    T: Service,
    Func: FnMut(T::Request, RequestId) -> T::Response + Send + 'static,
{
    fn into_node_service_callback(self) -> AnyServiceCallback<T, ()> {
        NodeServiceCallback::SyncWithId(Box::new(self)).into()
    }
}

impl<T, Func> IntoNodeServiceCallback<T, ServiceInfo> for Func
where
    T: Service,
    Func: FnMut(T::Request, ServiceInfo) -> T::Response + Send + 'static,
{
    fn into_node_service_callback(self) -> AnyServiceCallback<T, ()> {
        NodeServiceCallback::SyncWithInfo(Box::new(self)).into()
    }
}
