use rosidl_runtime_rs::Service;

use crate::{
    log_error,
    rcl_bindings::{rmw_request_id_t, rmw_service_info_t},
    Execution, RclrsError, RequestId, ServiceHandle, ServiceInfo,
};

use futures::future::BoxFuture;

use std::sync::Arc;

/// An enum capturing the various possible function signatures for service callbacks.
pub enum NodeServiceCallback<T>
where
    T: Service,
{
    // Sync variants: the callback is called directly and its response is sent
    // right after it returns.
    /// A synchronous callback that only takes in the request value
    SyncOnlyRequest(Box<dyn FnMut(T::Request) -> T::Response + Send>),
    /// A synchronous callback that takes in the request value and the ID of the request
    SyncWithId(Box<dyn FnMut(T::Request, RequestId) -> T::Response + Send>),
    /// A synchronous callback that takes in the request value and all available
    /// information about the request
    SyncWithInfo(Box<dyn FnMut(T::Request, ServiceInfo) -> T::Response + Send>),
    // Async variants: the callback returns a future, and the executor decides
    // where it runs.
    /// An async callback that only takes in the request value
    AsyncOnlyRequest(Box<dyn FnMut(T::Request) -> BoxFuture<'static, T::Response> + Send>),
    /// An async callback that takes in the request value and the ID of the request
    AsyncWithId(Box<dyn FnMut(T::Request, RequestId) -> BoxFuture<'static, T::Response> + Send>),
    /// An async callback that takes in the request value and all available
    /// information about the request
    AsyncWithInfo(
        Box<dyn FnMut(T::Request, ServiceInfo) -> BoxFuture<'static, T::Response> + Send>,
    ),
}

impl<T: Service> NodeServiceCallback<T> {
    pub(super) fn execute(&mut self, handle: &Arc<ServiceHandle>) -> Result<Execution, RclrsError> {
        let request = handle.take_request_with_info::<T>();

        Execution::from_take(request.map(|(msg, info)| self.respond(handle, msg, info)))
    }

    /// Run the callback for a request that was already taken.
    pub(super) fn respond(
        &mut self,
        handle: &Arc<ServiceHandle>,
        msg: T::Request,
        info: rmw_service_info_t,
    ) -> Execution {
        let rmw_id = info.rmw_request_id();
        let id = || RequestId::from_rmw_request_id(&info.rmw_request_id());
        let service_info = || ServiceInfo::from_rmw_service_info(&info);

        let response = match self {
            Self::SyncOnlyRequest(cb) => cb(msg),
            Self::SyncWithId(cb) => cb(msg, id()),
            Self::SyncWithInfo(cb) => cb(msg, service_info()),
            Self::AsyncOnlyRequest(cb) => return respond_later::<T>(handle, rmw_id, cb(msg)),
            Self::AsyncWithId(cb) => return respond_later::<T>(handle, rmw_id, cb(msg, id())),
            Self::AsyncWithInfo(cb) => {
                return respond_later::<T>(handle, rmw_id, cb(msg, service_info()))
            }
        };
        send_response::<T>(handle, rmw_id, response);

        Execution::Ran
    }
}

/// Wait for the response of an async callback and send it.
fn respond_later<T: Service>(
    handle: &Arc<ServiceHandle>,
    rmw_request_id: rmw_request_id_t,
    response: BoxFuture<'static, T::Response>,
) -> Execution {
    let handle = Arc::clone(handle);

    Execution::Pending(Box::pin(async move {
        send_response::<T>(&handle, rmw_request_id, response.await);
    }))
}

/// Send a response. A failure is only logged, because it usually means that the
/// client is gone, which must not stop the executor.
fn send_response<T: Service>(
    handle: &Arc<ServiceHandle>,
    mut rmw_request_id: rmw_request_id_t,
    response: T::Response,
) {
    if let Err(err) = handle.send_response::<T>(&mut rmw_request_id, response) {
        let service_name = handle.service_name();
        log_error!(
            &service_name,
            "Error while sending service response for {rmw_request_id:?}: {err}",
        );
    }
}
