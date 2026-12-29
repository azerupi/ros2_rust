use std::{
    any::Any,
    boxed::Box,
    ffi::{CStr, CString},
    sync::{atomic::AtomicBool, Arc, Mutex, MutexGuard},
};

use rosidl_runtime_rs::{Message, Service as ServiceIDL};

use crate::{
    error::TakeFailedAsNone, error::ToResult, rcl_bindings::*, CallbackSlot, Clock, Execution,
    IntoPrimitiveOptions, MessageCow, Node, NodeHandle, NodeState, QoSProfile, RclPrimitive,
    RclPrimitiveHandle, RclPrimitiveKind, RclrsError, ReadyKind, Waitable, WaitableLifecycle,
    WorkScope, Worker, WorkerCommands, ENTITY_LIFECYCLE_MUTEX,
};

mod any_service_callback;
pub use any_service_callback::*;

mod node_service_callback;
pub use node_service_callback::*;

mod into_async_service_callback;
pub use into_async_service_callback::*;

mod into_node_service_callback;
pub use into_node_service_callback::*;

mod into_worker_service_callback;
pub use into_worker_service_callback::*;

mod service_info;
pub use service_info::*;

mod worker_service_callback;
pub use worker_service_callback::*;

/// Provide a service that can respond to requests sent by ROS service clients.
///
/// Create a service using [`Node::create_service`][1]
/// or [`Node::create_async_service`][2].
///
/// ROS only supports having one service provider for any given fully-qualified
/// service name. "Fully-qualified" means the namespace is also taken into account
/// for uniqueness. A clone of a `Service` will refer to the same service provider
/// instance as the original. The underlying instance is tied to [`ServiceState`]
/// which implements the [`Service`] API.
///
/// Responding to requests requires the node's executor to [spin][3].
///
/// [1]: crate::NodeState::create_service
/// [2]: crate::NodeState::create_async_service
/// [3]: crate::Executor::spin
pub type Service<T> = Arc<ServiceState<T, Node>>;

/// Provide a [`Service`] that runs on a [`Worker`].
///
/// Create a worker service using [`WorkerState::create_service`][1].
///
/// [1]: crate::WorkerState::create_service
pub type WorkerService<T, Payload> = Arc<ServiceState<T, Worker<Payload>>>;

/// The inner state of a [`Service`].
///
/// This is public so that you can choose to create a [`Weak`][1] reference to it
/// if you want to be able to refer to a [`Service`] in a non-owning way. It is
/// generally recommended to manage the `ServiceState` inside of an [`Arc`],
/// and [`Service`] is provided as a convenience alias for that.
///
/// The public API of the [`Service`] type is implemented via `ServiceState`.
///
/// [1]: std::sync::Weak
pub struct ServiceState<T, Scope>
where
    T: ServiceIDL,
    Scope: WorkScope,
{
    /// This handle is used to access the data that rcl holds for this service.
    handle: Arc<ServiceHandle>,
    /// This is the callback that will be executed each time a request arrives.
    callback: Arc<CallbackSlot<AnyServiceCallback<T, Scope::Payload>>>,
    /// Holding onto this keeps the waiter for this service alive in the wait
    /// set of the executor.
    #[allow(unused)]
    lifecycle: WaitableLifecycle,
}

impl<T, Scope> ServiceState<T, Scope>
where
    T: ServiceIDL,
    Scope: WorkScope + 'static,
{
    /// Returns the name of the service.
    ///
    /// This returns the service name after remapping, so it is not necessarily the
    /// service name which was used when creating the service.
    pub fn service_name(&self) -> String {
        self.handle.service_name()
    }

    /// Used by [`Node`][crate::Node] to create a new service
    pub(crate) fn create<'a>(
        options: impl Into<ServiceOptions<'a>>,
        callback: AnyServiceCallback<T, Scope::Payload>,
        node: &NodeState,
        commands: &Arc<WorkerCommands>,
    ) -> Result<Arc<Self>, RclrsError> {
        let ServiceOptions { name, qos } = options.into();
        let is_node_callback = matches!(callback, AnyServiceCallback::Node(_));
        let callback = Arc::new(CallbackSlot::new(callback));
        // SAFETY: Getting a zero-initialized value is always safe.
        let mut rcl_service = unsafe { rcl_get_zero_initialized_service() };
        let type_support = <T as rosidl_runtime_rs::Service>::get_type_support()
            as *const rosidl_service_type_support_t;
        let topic_c_string = CString::new(name).map_err(|err| RclrsError::StringContainsNul {
            err,
            s: name.into(),
        })?;

        // SAFETY: No preconditions for this function.
        let mut service_options = unsafe { rcl_service_get_default_options() };
        service_options.qos = qos.into();

        {
            let rcl_node = node.handle().rcl_node.lock().unwrap();
            let _lifecycle_lock = ENTITY_LIFECYCLE_MUTEX.lock().unwrap();
            unsafe {
                // SAFETY:
                // * The rcl_service is zero-initialized as mandated by this function.
                // * The rcl_node is kept alive by the NodeHandle it is a dependency of the service.
                // * The topic name and the options are copied by this function, so they can be dropped
                //   afterwards.
                // * The entity lifecycle mutex is locked to protect against the risk of global
                //   variables in the rmw implementation being unsafely modified during initialization.
                rcl_service_init(
                    &mut rcl_service,
                    &*rcl_node,
                    type_support,
                    topic_c_string.as_ptr(),
                    &service_options as *const _,
                )
                .ok()?;
            }
        }

        let handle = Arc::new(ServiceHandle {
            rcl_service: Mutex::new(rcl_service),
            node_handle: Arc::clone(node.handle()),
            clock: node.get_clock(),
            on_ready_slot: AtomicBool::new(false),
        });

        let (waitable, lifecycle) = Waitable::new(
            Box::new(ServiceExecutable::<T, Scope> {
                handle: Arc::clone(&handle),
                callback: Arc::clone(&callback),
                commands: Arc::clone(&commands),
                is_node_callback,
            }),
            Some(Arc::clone(commands.get_guard_condition())),
        );

        let service = Arc::new(Self {
            handle,
            callback,
            lifecycle,
        });
        commands.add_to_wait_set(waitable);

        Ok(service)
    }

    /// Configure service introspection for this service.
    /// Service introspection allows tools to monitor service requests and responses.
    /// Service introspection can be set to either
    ///     - Off: Disabled
    ///     - Metadata: Only metadata without any user data contents
    ///     - Contents: User data contents with metadata
    // The API for service introspection was added in Jazzy.
    #[cfg(not(ros_distro = "humble"))]
    pub fn configure_introspection(
        &self,
        introspection_state: ServiceIntrospectionState,
    ) -> Result<(), RclrsError> {
        let service = &mut *self.handle.rcl_service.lock().unwrap();
        let node = &mut *self.handle.node_handle.rcl_node.lock().unwrap();
        let clock = &self.handle.clock;
        let rcl_clock = &mut *clock.get_rcl_clock().lock().unwrap();
        let type_support = <T as rosidl_runtime_rs::Service>::get_type_support()
            as *const rosidl_service_type_support_t;

        // SAFETY: No preconditions for this function.
        let publisher_options = unsafe { rcl_publisher_get_default_options() };

        unsafe {
            rcl_service_configure_service_introspection(
                service,
                node,
                rcl_clock,
                type_support,
                publisher_options,
                introspection_state.into(),
            )
            .ok()?;
        }

        Ok(())
    }
}

impl<T: ServiceIDL> ServiceState<T, Node> {
    /// Set the callback of this service, replacing the callback that was
    /// previously set.
    ///
    /// This can be used even if the service previously used an async callback.
    ///
    /// This can only be called when the `Scope` of the [`ServiceState`] is [`Node`].
    /// If the `Scope` is [`Worker<Payload>`] then use [`Self::set_worker_callback`] instead.
    pub fn set_callback<Args>(&self, callback: impl IntoNodeServiceCallback<T, Args>) {
        let callback = callback.into_node_service_callback();
        self.callback.set(callback);
    }

    /// Set the callback of this service, replacing the callback that was
    /// previously set.
    ///
    /// This can be used even if the service previously used a non-async callback.
    ///
    /// This can only be called when the `Scope` of the [`ServiceState`] is [`Node`].
    /// If the `Scope` is [`Worker<Payload>`] then use [`Self::set_worker_callback`] instead.
    pub fn set_async_callback<Args>(&self, callback: impl IntoAsyncServiceCallback<T, Args>) {
        let callback = callback.into_async_service_callback();
        self.callback.set(callback);
    }
}

impl<T: ServiceIDL, Payload: 'static + Send + Sync> ServiceState<T, Worker<Payload>> {
    /// Set the callback of this service, replacing the callback that was
    /// previously set.
    ///
    /// This can only be called when the `Scope` of the [`ServiceState`] is [`Worker`].
    /// If the `Scope` is [`Node`] then use [`Self::set_callback`] or
    /// [`Self::set_async_callback`] instead.
    pub fn set_worker_callback<Args>(
        &self,
        callback: impl IntoWorkerServiceCallback<T, Payload, Args>,
    ) {
        let callback = callback.into_worker_service_callback();
        self.callback.set(callback);
    }
}

/// `ServiceOptions are used by [`Node::create_service`][1] to initialize a
/// [`Service`] provider.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ServiceOptions<'a> {
    /// The name for the service
    pub name: &'a str,
    /// The quality of service profile for the service.
    pub qos: QoSProfile,
}

impl<'a> ServiceOptions<'a> {
    /// Initialize a new [`ServiceOptions`] with default settings.
    pub fn new(name: &'a str) -> Self {
        Self {
            name,
            qos: QoSProfile::services_default(),
        }
    }
}

impl<'a, T: IntoPrimitiveOptions<'a>> From<T> for ServiceOptions<'a> {
    fn from(value: T) -> Self {
        let primitive = value.into_primitive_options();
        let mut options = Self::new(primitive.name);
        primitive.apply_to(&mut options.qos);
        options
    }
}

struct ServiceExecutable<T: ServiceIDL, Scope: WorkScope> {
    handle: Arc<ServiceHandle>,
    callback: Arc<CallbackSlot<AnyServiceCallback<T, Scope::Payload>>>,
    commands: Arc<WorkerCommands>,
    /// Whether the callback belongs to a node instead of a worker, which never changes.
    ///
    /// An executor with a wait set for each node should not run such a callback on the
    /// thread of that wait set. It would hold up everything else of the node, and it could
    /// never wait for something that arrives there, like the response of another service.
    is_node_callback: bool,
}

impl<T, Scope> ServiceExecutable<T, Scope>
where
    T: ServiceIDL,
    Scope: WorkScope,
{
    /// Take a request and queue the callback for it, see [`Self::is_node_callback`].
    fn execute_on_spin_thread(&self) -> Result<(), RclrsError> {
        let Some((msg, info)) = self
            .handle
            .take_request_with_info::<T>()
            .take_failed_as_none()?
        else {
            return Ok(());
        };

        let handle = Arc::clone(&self.handle);
        let slot = Arc::clone(&self.callback);
        self.commands.run_async(async move {
            let execution = slot.run_in_turn(|callback| match callback {
                AnyServiceCallback::Node(callback) => callback.respond(&handle, msg, info),
                AnyServiceCallback::Worker(_) => Execution::NoWork,
            });

            if let Some(Execution::Pending(future)) = execution.await {
                future.await;
            }
        });

        Ok(())
    }
}

impl<T, Scope> RclPrimitive for ServiceExecutable<T, Scope>
where
    T: ServiceIDL,
    Scope: WorkScope,
{
    unsafe fn execute(
        &mut self,
        ready: ReadyKind,
        payload: &mut dyn Any,
    ) -> Result<(), RclrsError> {
        if self.is_node_callback {
            ready.for_basic()?;
            return self.execute_on_spin_thread();
        }

        // SAFETY: The caller upholds the requirements, which are the same.
        if let Execution::Pending(future) = unsafe { self.try_execute(ready, payload) }? {
            self.commands.run_async(future);
        }

        Ok(())
    }

    unsafe fn try_execute(
        &mut self,
        ready: ReadyKind,
        payload: &mut dyn Any,
    ) -> Result<Execution, RclrsError> {
        ready.for_basic()?;
        let Some(mut callback) = self.callback.take() else {
            return Ok(Execution::NoWork);
        };

        callback.execute(&self.handle, payload)
    }

    fn kind(&self) -> crate::RclPrimitiveKind {
        RclPrimitiveKind::Service
    }

    fn handle(&self) -> RclPrimitiveHandle<'_> {
        RclPrimitiveHandle::Service(self.handle.lock())
    }

    fn register_on_ready(
        &self,
        on_ready: Box<dyn Fn(ReadyKind, usize) + Send + Sync>,
    ) -> Result<Option<Box<dyn crate::OnReadyHandle>>, RclrsError> {
        // A service has a single readiness path; report it as `Basic`.
        let on_ready = move |n| on_ready(ReadyKind::Basic, n);
        let registration = crate::executor::event_callback::OnReadyRegistration::new(
            Arc::clone(&self.handle),
            set_service_on_new_request,
            service_on_ready_slot,
            Box::new(on_ready),
        )?;
        Ok(Some(Box::new(registration)))
    }
}

/// Install (or, with a null callback/user_data, clear) the "on new request"
/// push callback used by the event-driven executor. Encapsulates the service
/// lock and the rcl call within this module.
pub(crate) unsafe fn set_service_on_new_request(
    handle: &ServiceHandle,
    callback: rcl_event_callback_t,
    user_data: *const std::os::raw::c_void,
) -> rcl_ret_t {
    rcl_service_set_on_new_request_callback(&*handle.lock(), callback, user_data)
}

/// The guard for the service's single "on new request" callback slot, paired
/// with [`set_service_on_new_request`] so a push registration can enforce that
/// only one callback owns the slot at a time.
fn service_on_ready_slot(handle: &ServiceHandle) -> &AtomicBool {
    &handle.on_ready_slot
}

// SAFETY: The functions accessing this type, including drop(), shouldn't care about the thread
// they are running in. Therefore, this type can be safely sent to another thread.
unsafe impl Send for rcl_service_t {}

/// Manage the lifecycle of an `rcl_service_t`, including managing its dependencies
/// on `rcl_node_t` and `rcl_context_t` by ensuring that these dependencies are
/// [dropped after][1] the `rcl_service_t`.
///
/// [1]: <https://doc.rust-lang.org/reference/destructors.html>
pub struct ServiceHandle {
    rcl_service: Mutex<rcl_service_t>,
    node_handle: Arc<NodeHandle>,
    clock: Clock,
    /// Guards the single rcl "on new request" callback slot so only one push
    /// registration can own it at a time. Selected via [`service_on_ready_slot`];
    /// see [`OnReadySlotFn`].
    ///
    /// [`OnReadySlotFn`]: crate::executor::event_callback::OnReadySlotFn
    on_ready_slot: AtomicBool,
}

impl ServiceHandle {
    fn lock(&self) -> MutexGuard<'_, rcl_service_t> {
        self.rcl_service.lock().unwrap()
    }

    fn service_name(&self) -> String {
        // SAFETY: The service handle is valid because its lifecycle is managed by an Arc.
        // The unsafe variables get converted to safe types before being returned
        unsafe {
            let raw_service_pointer = rcl_service_get_service_name(&*self.lock());
            CStr::from_ptr(raw_service_pointer)
        }
        .to_string_lossy()
        .into_owned()
    }

    /// Fetches a new request.
    ///
    /// When there is no new message, this will return a
    /// [`ServiceTakeFailed`][1].
    ///
    /// [1]: crate::RclrsError
    //
    // ```text
    // +---------------------+
    // | rclrs::take_request |
    // +----------+----------+
    //            |
    //            |
    // +----------v----------+
    // |  rcl_take_request   |
    // +----------+----------+
    //            |
    //            |
    // +----------v----------+
    // |      rmw_take       |
    // +---------------------+
    // ```
    fn take_request<T: ServiceIDL>(&self) -> Result<(T::Request, rmw_request_id_t), RclrsError> {
        let mut request_id_out = RequestId::zero_initialized_rmw();
        type RmwMsg<T> = <<T as ServiceIDL>::Request as Message>::RmwMsg;
        let mut request_out = RmwMsg::<T>::default();
        let handle = &*self.lock();
        unsafe {
            // SAFETY: The three pointers are valid and initialized
            rcl_take_request(
                handle,
                &mut request_id_out,
                &mut request_out as *mut RmwMsg<T> as *mut _,
            )
        }
        .ok()?;
        Ok((T::Request::from_rmw_message(request_out), request_id_out))
    }

    /// Same as [`Self::take_request`] but includes additional info about the service
    fn take_request_with_info<T: ServiceIDL>(
        &self,
    ) -> Result<(T::Request, rmw_service_info_t), RclrsError> {
        let mut service_info_out = ServiceInfo::zero_initialized_rmw();
        type RmwMsg<T> = <<T as ServiceIDL>::Request as Message>::RmwMsg;
        let mut request_out = RmwMsg::<T>::default();
        let handle = &*self.lock();
        unsafe {
            // SAFETY: The three pointers are valid and initialized
            rcl_take_request_with_info(
                handle,
                &mut service_info_out,
                &mut request_out as *mut RmwMsg<T> as *mut _,
            )
        }
        .ok()?;
        Ok((T::Request::from_rmw_message(request_out), service_info_out))
    }

    fn send_response<T: ServiceIDL>(
        self: &Arc<Self>,
        request_id: &mut rmw_request_id_t,
        response: T::Response,
    ) -> Result<(), RclrsError> {
        let rmw_message = <T::Response as Message>::into_rmw_message(response.into_cow());
        let handle = &*self.lock();
        unsafe {
            // SAFETY: The response type is guaranteed to match the service type by the type system.
            rcl_send_response(
                handle,
                request_id,
                rmw_message.as_ref() as *const <T::Response as Message>::RmwMsg as *mut _,
            )
        }
        .ok()
    }
}

impl Drop for ServiceHandle {
    fn drop(&mut self) {
        let rcl_service = self.rcl_service.get_mut().unwrap();
        let mut rcl_node = self.node_handle.rcl_node.lock().unwrap();
        let _lifecycle_lock = ENTITY_LIFECYCLE_MUTEX.lock().unwrap();
        // SAFETY: The entity lifecycle mutex is locked to protect against the risk of
        // global variables in the rmw implementation being unsafely modified during cleanup.
        unsafe {
            rcl_service_fini(rcl_service, &mut *rcl_node);
        }
    }
}

/// The possible service introspection configurations
// The API for service introspection was added in Jazzy.
#[cfg(not(ros_distro = "humble"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServiceIntrospectionState {
    /// Disable service introspection
    Off,
    /// Enable service introspection with metadata only
    Metadata,
    /// Enable service introspection with metadata and contents
    Contents,
}

// The API for service introspection was added in Jazzy.
#[cfg(not(ros_distro = "humble"))]
impl From<rcl_service_introspection_state_e> for ServiceIntrospectionState {
    fn from(value: rcl_service_introspection_state_e) -> Self {
        match value {
            rcl_service_introspection_state_e::RCL_SERVICE_INTROSPECTION_OFF => {
                ServiceIntrospectionState::Off
            }
            rcl_service_introspection_state_e::RCL_SERVICE_INTROSPECTION_METADATA => {
                ServiceIntrospectionState::Metadata
            }
            rcl_service_introspection_state_e::RCL_SERVICE_INTROSPECTION_CONTENTS => {
                ServiceIntrospectionState::Contents
            }
        }
    }
}

// The API for service introspection was added in Jazzy.
#[cfg(not(ros_distro = "humble"))]
impl From<ServiceIntrospectionState> for rcl_service_introspection_state_e {
    fn from(value: ServiceIntrospectionState) -> Self {
        match value {
            ServiceIntrospectionState::Off => {
                rcl_service_introspection_state_e::RCL_SERVICE_INTROSPECTION_OFF
            }
            ServiceIntrospectionState::Metadata => {
                rcl_service_introspection_state_e::RCL_SERVICE_INTROSPECTION_METADATA
            }
            ServiceIntrospectionState::Contents => {
                rcl_service_introspection_state_e::RCL_SERVICE_INTROSPECTION_CONTENTS
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_helpers::*;

    #[test]
    fn traits() {
        use ros_env::test_msgs;
        assert_send::<Service<test_msgs::srv::Arrays>>();
        assert_sync::<Service<test_msgs::srv::Arrays>>();
    }

    #[test]
    fn test_services() -> Result<(), RclrsError> {
        use crate::TopicNamesAndTypes;
        use ros_env::test_msgs::srv;

        let namespace = "/test_services_graph";
        let graph = construct_test_graph(namespace)?;
        let check_names_and_types = |names_and_types: TopicNamesAndTypes| {
            let types = names_and_types
                .get("/test_services_graph/graph_test_topic_4")
                .unwrap();
            assert!(types.contains(&"test_msgs/srv/Empty".to_string()));
        };

        let _node_1_empty_service = graph.node1.create_service::<srv::Empty, _>(
            "graph_test_topic_4",
            |_: srv::Empty_Request| srv::Empty_Response {
                structure_needs_at_least_one_member: 0,
            },
        )?;
        let _node_2_empty_client = graph
            .node2
            .create_client::<srv::Empty>("graph_test_topic_4")?;

        std::thread::sleep(std::time::Duration::from_millis(100));

        let service_names_and_types = graph.node1.get_service_names_and_types()?;
        check_names_and_types(service_names_and_types);

        let service_names_and_types = graph
            .node1
            .get_service_names_and_types_by_node(&graph.node1.name(), namespace)?;
        check_names_and_types(service_names_and_types);

        Ok(())
    }

    test_with_executors! {
        /// A synchronous callback of a node can wait for the response of another service
        /// through a client of the same node.
        fn service_callback_can_wait_for_its_node(executor, node_name) {
            use crate::{IntoNodeOptions, Promise, SpinOptions};
            use ros_env::test_msgs::srv;
            use std::time::Duration;

            let node = executor
                .create_node(node_name.start_parameter_services(false))
                .unwrap();
            let worker = node.create_worker(());
            let _inner_service = worker
                .create_service::<srv::Empty, _>("inner", |_: srv::Empty_Request| {
                    srv::Empty_Response::default()
                })
                .unwrap();
            let inner = node.create_client::<srv::Empty>("inner").unwrap();
            let _outer_service = node
                .create_service::<srv::Empty, _>("outer", move |request: srv::Empty_Request| {
                    let response: Promise<srv::Empty_Response> = inner.call(request).unwrap();
                    let (sender, receiver) = std::sync::mpsc::channel();
                    std::thread::spawn(move || {
                        let _ = sender.send(futures::executor::block_on(response));
                    });

                    receiver
                        .recv_timeout(Duration::from_secs(2))
                        .expect("the inner response never arrived")
                        .unwrap()
                })
                .unwrap();
            let outer = node.create_client::<srv::Empty>("outer").unwrap();

            let (sender, done) = futures::channel::oneshot::channel();
            let _ = executor.commands().run(async move {
                outer.notify_on_service_ready().await.unwrap();
                let _: srv::Empty_Response =
                    outer.call(srv::Empty_Request::default()).unwrap().await.unwrap();
                let _ = sender.send(());
            });
            let options = SpinOptions::new()
                .timeout(Duration::from_secs(10))
                .until_promise_resolved(done);
            assert_eq!(executor.spin(options), []);
        }
    }

    #[test]
    fn requests_are_queued_while_the_callback_runs() {
        use crate::{Context, CreateBasicExecutor, Promise};
        use ros_env::test_msgs::srv;
        use std::{sync::mpsc, thread, time::Duration};

        const LIMIT: Duration = Duration::from_secs(5);

        let context = Context::default();
        let node = context
            .create_basic_executor()
            .create_node("queued_requests")
            .unwrap();
        let (started, has_started) = mpsc::channel();
        let (finish, may_finish) = mpsc::channel();
        let service = node
            .create_service::<srv::Empty, _>("queued_requests", move |_: srv::Empty_Request| {
                started.send(()).unwrap();
                may_finish.recv_timeout(LIMIT).unwrap();
                srv::Empty_Response::default()
            })
            .unwrap();
        let client = node.create_client::<srv::Empty>("queued_requests").unwrap();
        while !client.service_is_ready().unwrap() {
            thread::sleep(Duration::from_millis(1));
        }

        let (channel, tasks) = TaskCollector::new();
        let executable = ServiceExecutable::<srv::Empty, Node> {
            handle: Arc::clone(&service.handle),
            callback: Arc::clone(&service.callback),
            commands: Arc::new(WorkerCommands::new_for_test(channel, &context)),
            is_node_callback: true,
        };
        assert_items_are_queued(executable, tasks, has_started, finish, || {
            let _response: Promise<srv::Empty_Response> =
                client.call(srv::Empty_Request::default()).unwrap();
        });
    }

    test_with_executors! {
        /// A synchronous callback can have mutable state, and it can replace itself.
        fn service_callback_can_replace_itself(executor, node_name) {
            use crate::{IntoNodeOptions, Promise, SpinOptions};
            use ros_env::test_msgs::srv;
            use std::time::Duration;

            let node = executor
                .create_node(node_name.start_parameter_services(false))
                .unwrap();
            let slot = Arc::new(Mutex::new(None::<Service<srv::BasicTypes>>));
            let respond = |number: i32| {
                let mut response = srv::BasicTypes_Response::default();
                response.int32_value = number;
                response
            };

            let slot_cb = Arc::clone(&slot);
            let mut calls = 0;
            let service = node
                .create_service::<srv::BasicTypes, _>(
                    "replace_callback",
                    move |_: srv::BasicTypes_Request| {
                        calls += 1;
                        if calls == 2 {
                            let slot = slot_cb.lock().unwrap();
                            slot.as_ref()
                                .unwrap()
                                .set_callback(move |_: srv::BasicTypes_Request| respond(-1));
                        }
                        respond(calls)
                    },
                )
                .unwrap();
            *slot.lock().unwrap() = Some(service);

            let client = node
                .create_client::<srv::BasicTypes>("replace_callback")
                .unwrap();
            for expected in [1, 2, -1, -1] {
                let response: Promise<srv::BasicTypes_Response> = client
                    .call(srv::BasicTypes_Request::default())
                    .unwrap();
                let done = executor.commands().run(async move {
                    assert_eq!(response.await.unwrap().int32_value, expected);
                });
                let options = SpinOptions::new().timeout(Duration::from_secs(10));
                let errors = executor.spin(options.until_promise_resolved(done));
                assert_eq!(errors, []);
            }
        }
    }
}
