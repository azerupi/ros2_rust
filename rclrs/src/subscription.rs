use std::{
    any::Any,
    ffi::{CStr, CString},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, MutexGuard,
    },
};

use rosidl_runtime_rs::{Message, RmwMessage};

use crate::{
    error::{TakeFailedAsNone, ToResult},
    log_error,
    qos::QoSProfile,
    rcl_bindings::*,
    CallbackSlot, Execution, IntoPrimitiveOptions, Node, NodeHandle, RclPrimitive,
    RclPrimitiveHandle, RclPrimitiveKind, RclrsError, ReadyKind, Waitable, WaitableLifecycle,
    WorkScope, Worker, WorkerCommands, ENTITY_LIFECYCLE_MUTEX,
};

mod any_subscription_callback;
pub use any_subscription_callback::*;

mod node_subscription_callback;
pub use node_subscription_callback::*;

mod into_async_subscription_callback;
pub use into_async_subscription_callback::*;

mod into_node_subscription_callback;
pub use into_node_subscription_callback::*;

mod into_worker_subscription_callback;
pub use into_worker_subscription_callback::*;

mod message_info;
pub use message_info::*;

mod readonly_loaned_message;
pub use readonly_loaned_message::*;

mod worker_subscription_callback;
pub use worker_subscription_callback::*;

/// Struct for receiving messages of type `T`.
///
/// Create a subscription using [`NodeState::create_subscription()`][1]
/// or [`NodeState::create_async_subscription`][2].
///
/// There can be multiple subscriptions for the same topic, in different nodes or the same node.
/// A clone of a `Subscription` will refer to the same subscription instance as the original.
/// The underlying instance is tied to [`SubscriptionState`] which implements the [`Subscription`] API.
///
/// Receiving messages requires the node's executor to [spin][3].
///
/// When a subscription is created, it may take some time to get "matched" with a corresponding
/// publisher.
///
/// [1]: crate::NodeState::create_subscription
/// [2]: crate::NodeState::create_async_subscription
/// [3]: crate::Executor::spin
pub type Subscription<T> = Arc<SubscriptionState<T, Node>>;

/// A [`Subscription`] that runs on a [`Worker`].
///
/// Create a worker subscription using [`WorkerState::create_subscription`][1].
///
/// [1]: crate::WorkerState::create_subscription
pub type WorkerSubscription<T, Payload> = Arc<SubscriptionState<T, Worker<Payload>>>;

/// The inner state of a [`Subscription`].
///
/// This is public so that you can choose to create a [`Weak`][1] reference to it
/// if you want to be able to refer to a [`Subscription`] in a non-owning way. It is
/// generally recommended to manage the `SubscriptionState` inside of an [`Arc`],
/// and [`Subscription`] is provided as a convenience alias for that.
///
/// The public API of the [`Subscription`] type is implemented via `SubscriptionState`.
///
/// [1]: std::sync::Weak
pub struct SubscriptionState<T, Scope>
where
    T: Message,
    Scope: WorkScope,
{
    /// This handle is used to access the data that rcl holds for this subscription.
    handle: Arc<SubscriptionHandle>,
    /// The callback, shared with the primitive in the executor so that it can be
    /// replaced here.
    callback: Arc<CallbackSlot<AnySubscriptionCallback<T, Scope::Payload>>>,
    /// See the field of the same name in [`SubscriptionExecutable`].
    takes_loan: Arc<AtomicBool>,
    /// Holding onto this keeps the waiter for this subscription alive in the
    /// wait set of the executor.
    #[allow(unused)]
    lifecycle: WaitableLifecycle,
}

impl<T, Scope> SubscriptionState<T, Scope>
where
    T: Message,
    Scope: WorkScope,
{
    /// Returns the topic name of the subscription.
    ///
    /// This returns the topic name after remapping, so it is not necessarily the
    /// topic name which was used when creating the subscription.
    pub fn topic_name(&self) -> String {
        self.handle.topic_name()
    }

    /// Access the handle for this subscription's underlying `rcl_subscription_t`.
    ///
    /// Returns the subscription handle. Only the `event_callback` tests use this
    /// accessor (production code reaches the handle through its own field), so it
    /// is compiled only under test rather than carried as dead code.
    #[cfg(test)]
    pub(crate) fn handle(&self) -> &Arc<SubscriptionHandle> {
        &self.handle
    }

    /// Returns the QoS settings of the subscription.
    pub fn qos(&self) -> QoSProfile {
        let options = unsafe {
            // SAFETY: The handle is protected by a mutex. No other
            // preconditions need to be met.
            let handle = self.handle.lock();
            let options = rcl_subscription_get_options(&*handle);
            if options.is_null() {
                None
            } else {
                Some((&(*options).qos).into())
            }
        };

        if options.is_none() {
            log_error!("Subscroption.qos", "Options returned null");
        }

        options.unwrap_or_default()
    }

    /// Used by [`Node`][crate::Node] to create a new subscription.
    pub(crate) fn create<'a>(
        options: impl Into<SubscriptionOptions<'a>>,
        callback: AnySubscriptionCallback<T, Scope::Payload>,
        node_handle: &Arc<NodeHandle>,
        commands: &Arc<WorkerCommands>,
    ) -> Result<Arc<Self>, RclrsError> {
        let SubscriptionOptions { topic, qos } = options.into();
        let is_node_callback = matches!(callback, AnySubscriptionCallback::Node(_));
        let takes_loan = Arc::new(AtomicBool::new(callback.takes_loan()));
        let callback = Arc::new(CallbackSlot::new(callback));

        // SAFETY: Getting a zero-initialized value is always safe.
        let mut rcl_subscription = unsafe { rcl_get_zero_initialized_subscription() };
        let type_support =
            <T as Message>::RmwMsg::get_type_support() as *const rosidl_message_type_support_t;
        let topic_c_string = CString::new(topic).map_err(|err| RclrsError::StringContainsNul {
            err,
            s: topic.into(),
        })?;

        // SAFETY: No preconditions for this function.
        let mut rcl_subscription_options = unsafe { rcl_subscription_get_default_options() };
        rcl_subscription_options.qos = qos.into();

        {
            let rcl_node = node_handle.rcl_node.lock().unwrap();
            let _lifecycle_lock = ENTITY_LIFECYCLE_MUTEX.lock().unwrap();
            unsafe {
                // SAFETY:
                // * The rcl_subscription is zero-initialized as mandated by this function.
                // * The rcl_node is kept alive by the NodeHandle because it is a dependency of the subscription.
                // * The topic name and the options are copied by this function, so they can be dropped afterwards.
                // * The entity lifecycle mutex is locked to protect against the risk of global
                //   variables in the rmw implementation being unsafely modified during cleanup.
                rcl_subscription_init(
                    &mut rcl_subscription,
                    &*rcl_node,
                    type_support,
                    topic_c_string.as_ptr(),
                    &rcl_subscription_options,
                )
                .ok()?;
            }
        }

        let handle = Arc::new(SubscriptionHandle {
            rcl_subscription: Mutex::new(rcl_subscription),
            node_handle: Arc::clone(node_handle),
            on_ready_slot: AtomicBool::new(false),
        });

        let (waitable, lifecycle) = Waitable::new(
            Box::new(SubscriptionExecutable {
                handle: Arc::clone(&handle),
                callback: Arc::clone(&callback),
                commands: Arc::clone(commands),
                is_node_callback,
                takes_loan: Arc::clone(&takes_loan),
            }),
            Some(Arc::clone(commands.get_guard_condition())),
        );
        commands.add_to_wait_set(waitable);

        Ok(Arc::new(Self {
            handle,
            callback,
            takes_loan,
            lifecycle,
        }))
    }
}

impl<T: Message> SubscriptionState<T, Node> {
    /// Set the callback of this subscription, replacing the callback that was
    /// previously set.
    ///
    /// This can be used even if the subscription previously used an async callback.
    ///
    /// This can only be called when the `Scope` of the [`SubscriptionState`] is [`Node`].
    /// If the `Scope` is [`Worker<Payload>`] then use [`Self::set_worker_callback`] instead.
    pub fn set_callback<Args>(&self, callback: impl IntoNodeSubscriptionCallback<T, Args>) {
        self.replace_callback(callback.into_node_subscription_callback());
    }

    /// Set the callback of this subscription, replacing the callback that was
    /// previously set.
    ///
    /// This can be used even if the subscription previously used a non-async callback.
    ///
    /// This can only be called when the `Scope` of the [`SubscriptionState`] is [`Node`].
    /// If the `Scope` is [`Worker<Payload>`] then use [`Self::set_worker_callback`] instead.
    pub fn set_async_callback<Args>(&self, callback: impl IntoAsyncSubscriptionCallback<T, Args>) {
        self.replace_callback(callback.into_async_subscription_callback());
    }

    fn replace_callback(&self, callback: AnySubscriptionCallback<T, ()>) {
        self.takes_loan
            .store(callback.takes_loan(), Ordering::Relaxed);
        self.callback.set(callback);
    }
}

impl<T: Message, Payload: 'static + Send + Sync> SubscriptionState<T, Worker<Payload>> {
    /// Set the callback of this subscription, replacing the callback that was
    /// previously set.
    ///
    /// This can only be called when the `Scope` of the [`SubscriptionState`] is [`Worker`].
    /// If the `Scope` is [`Node`] then use [`Self::set_callback`] or
    /// [`Self::set_async_callback`] instead.
    pub fn set_worker_callback<Args>(
        &self,
        callback: impl IntoWorkerSubscriptionCallback<T, Payload, Args>,
    ) {
        let callback = callback.into_worker_subscription_callback();
        self.callback.set(callback);
    }
}

/// `SubscriptionOptions` are used by [`Node::create_subscription`][1] to initialize
/// a [`Subscription`].
///
/// [1]: crate::NodeState::create_subscription
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SubscriptionOptions<'a> {
    /// The topic name for the subscription.
    pub topic: &'a str,
    /// The quality of service settings for the subscription.
    pub qos: QoSProfile,
}

impl<'a> SubscriptionOptions<'a> {
    /// Initialize a new [`SubscriptionOptions`] with default settings.
    pub fn new(topic: &'a str) -> Self {
        Self {
            topic,
            qos: QoSProfile::topics_default(),
        }
    }
}

impl<'a, T: IntoPrimitiveOptions<'a>> From<T> for SubscriptionOptions<'a> {
    fn from(value: T) -> Self {
        let primitive = value.into_primitive_options();
        let mut options = Self::new(primitive.name);
        primitive.apply_to(&mut options.qos);
        options
    }
}

struct SubscriptionExecutable<T: Message, Payload> {
    handle: Arc<SubscriptionHandle>,
    callback: Arc<CallbackSlot<AnySubscriptionCallback<T, Payload>>>,
    commands: Arc<WorkerCommands>,
    /// See the field of the same name in `ServiceExecutable`.
    is_node_callback: bool,
    /// Whether the current callback wants a loaned message. The callback itself cannot be
    /// asked while it runs. If this is out of date, the message is converted later.
    takes_loan: Arc<AtomicBool>,
}

impl<T: Message, Payload: 'static> SubscriptionExecutable<T, Payload> {
    /// Take a message and queue the callback for it, see [`Self::is_node_callback`].
    fn execute_on_spin_thread(&self) -> Result<(), RclrsError> {
        let takes_loan = self.takes_loan.load(Ordering::Relaxed);
        let taken = TakenMessage::take(&self.handle, takes_loan);
        let Some((message, info)) = taken.take_failed_as_none()? else {
            return Ok(());
        };

        let slot = Arc::clone(&self.callback);
        self.commands.run_async(async move {
            let execution = slot.run_in_turn(|callback| match callback {
                AnySubscriptionCallback::Node(callback) => callback.run(message, info),
                AnySubscriptionCallback::Worker(_) => Execution::NoWork,
            });

            if let Some(Execution::Pending(future)) = execution.await {
                future.await;
            }
        });

        Ok(())
    }
}

impl<T, Payload: 'static> RclPrimitive for SubscriptionExecutable<T, Payload>
where
    T: Message,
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

    fn kind(&self) -> RclPrimitiveKind {
        RclPrimitiveKind::Subscription
    }

    fn handle(&self) -> RclPrimitiveHandle<'_> {
        RclPrimitiveHandle::Subscription(self.handle.lock())
    }

    fn register_on_ready(
        &self,
        on_ready: Box<dyn Fn(ReadyKind, usize) + Send + Sync>,
    ) -> Result<Option<Box<dyn crate::OnReadyHandle>>, RclrsError> {
        // A subscription has a single readiness path; report it as `Basic`.
        let on_ready = move |n| on_ready(ReadyKind::Basic, n);
        let registration = crate::executor::event_callback::OnReadyRegistration::new(
            Arc::clone(&self.handle),
            set_subscription_on_new_message,
            subscription_on_ready_slot,
            Box::new(on_ready),
        )?;
        Ok(Some(Box::new(registration)))
    }
}

/// Install (or, with a null callback/user_data, clear) the "on new message"
/// push callback used by the event-driven executor. Encapsulates the
/// subscription lock and the rcl call within this module.
pub(crate) unsafe fn set_subscription_on_new_message(
    handle: &SubscriptionHandle,
    callback: rcl_event_callback_t,
    user_data: *const std::os::raw::c_void,
) -> rcl_ret_t {
    rcl_subscription_set_on_new_message_callback(&*handle.lock(), callback, user_data)
}

/// The guard for the subscription's single "on new message" callback slot,
/// paired with [`set_subscription_on_new_message`] so a push registration can
/// enforce that only one callback owns the slot at a time.
pub(crate) fn subscription_on_ready_slot(handle: &SubscriptionHandle) -> &AtomicBool {
    &handle.on_ready_slot
}

// SAFETY: The functions accessing this type, including drop(), shouldn't care about the thread
// they are running in. Therefore, this type can be safely sent to another thread.
unsafe impl Send for rcl_subscription_t {}

/// Manage the lifecycle of an `rcl_subscription_t`, including managing its dependencies
/// on `rcl_node_t` and `rcl_context_t` by ensuring that these dependencies are
/// [dropped after][1] the `rcl_subscription_t`.
///
/// [1]: <https://doc.rust-lang.org/reference/destructors.html>
pub(crate) struct SubscriptionHandle {
    pub(crate) rcl_subscription: Mutex<rcl_subscription_t>,
    pub(crate) node_handle: Arc<NodeHandle>,
    /// Guards the single rcl "on new message" callback slot so only one push
    /// registration can own it at a time. Selected via
    /// [`subscription_on_ready_slot`]; see [`OnReadySlotFn`].
    ///
    /// [`OnReadySlotFn`]: crate::executor::event_callback::OnReadySlotFn
    pub(crate) on_ready_slot: AtomicBool,
}

impl SubscriptionHandle {
    pub(crate) fn lock(&self) -> MutexGuard<'_, rcl_subscription_t> {
        self.rcl_subscription.lock().unwrap()
    }

    pub(crate) fn topic_name(&self) -> String {
        // SAFETY: The subscription handle is valid because its lifecycle is managed by an Arc.
        // The unsafe variables get converted to safe types before being returned
        unsafe {
            let raw_topic_pointer = rcl_subscription_get_topic_name(&*self.lock());
            CStr::from_ptr(raw_topic_pointer)
        }
        .to_string_lossy()
        .into_owned()
    }

    /// Fetches a new message.
    ///
    /// When there is no new message, this will return a
    /// [`SubscriptionTakeFailed`][1].
    ///
    /// [1]: crate::RclrsError
    //
    // ```text
    // +-------------+
    // | rclrs::take |
    // +------+------+
    //        |
    //        |
    // +------v------+
    // |  rcl_take   |
    // +------+------+
    //        |
    //        |
    // +------v------+
    // |  rmw_take   |
    // +-------------+
    // ```
    fn take<T: Message>(&self) -> Result<(T, MessageInfo), RclrsError> {
        let mut rmw_message = <T as Message>::RmwMsg::default();
        let message_info = Self::take_inner::<T>(self, &mut rmw_message)?;
        Ok((T::from_rmw_message(rmw_message), message_info))
    }

    /// This is a version of take() that returns a boxed message.
    ///
    /// This can be more efficient for messages containing large arrays.
    fn take_boxed<T: Message>(&self) -> Result<(Box<T>, MessageInfo), RclrsError> {
        let mut rmw_message = Box::<<T as Message>::RmwMsg>::default();
        let message_info = Self::take_inner::<T>(self, &mut *rmw_message)?;
        // TODO: This will still use the stack in general. Change signature of
        // from_rmw_message to allow placing the result in a Box directly.
        let message = Box::new(T::from_rmw_message(*rmw_message));
        Ok((message, message_info))
    }

    // Inner function, to be used by both regular and boxed versions.
    fn take_inner<T: Message>(
        &self,
        rmw_message: &mut <T as Message>::RmwMsg,
    ) -> Result<MessageInfo, RclrsError> {
        let mut message_info = unsafe { rmw_get_zero_initialized_message_info() };
        let rcl_subscription = &mut *self.lock();
        unsafe {
            // SAFETY: The first two pointers are valid/initialized, and do not need to be valid
            // beyond the function call.
            // The latter two pointers are explicitly allowed to be NULL.
            rcl_take(
                rcl_subscription,
                rmw_message as *mut <T as Message>::RmwMsg as *mut _,
                &mut message_info,
                std::ptr::null_mut(),
            )
            .ok()?
        };
        Ok(MessageInfo::from_rmw_message_info(&message_info))
    }

    /// Obtains a read-only handle to a message owned by the middleware.
    ///
    /// When there is no new message, this will return a
    /// [`SubscriptionTakeFailed`][1].
    ///
    /// This is the counterpart to [`Publisher::borrow_loaned_message()`][2]. See its documentation
    /// for more information.
    ///
    /// [1]: crate::RclrsError
    /// [2]: crate::Publisher::borrow_loaned_message
    fn take_loaned<T: Message>(
        self: &Arc<Self>,
    ) -> Result<(ReadOnlyLoanedMessage<T>, MessageInfo), RclrsError> {
        let mut msg_ptr = std::ptr::null_mut();
        let mut message_info = unsafe { rmw_get_zero_initialized_message_info() };
        unsafe {
            // SAFETY: The third argument (message_info) and fourth argument (allocation) may be null.
            // The second argument (loaned_message) contains a null ptr as expected.
            rcl_take_loaned_message(
                &*self.lock(),
                &mut msg_ptr,
                &mut message_info,
                std::ptr::null_mut(),
            )
            .ok()?;
        }
        let read_only_loaned_msg = ReadOnlyLoanedMessage {
            msg_ptr: msg_ptr as *const T::RmwMsg,
            handle: Some(Arc::clone(self)),
        };
        Ok((
            read_only_loaned_msg,
            MessageInfo::from_rmw_message_info(&message_info),
        ))
    }
}

impl Drop for SubscriptionHandle {
    fn drop(&mut self) {
        let rcl_subscription = self.rcl_subscription.get_mut().unwrap();
        let mut rcl_node = self.node_handle.rcl_node.lock().unwrap();
        let _lifecycle_lock = ENTITY_LIFECYCLE_MUTEX.lock().unwrap();
        // SAFETY: The entity lifecycle mutex is locked to protect against the risk of
        // global variables in the rmw implementation being unsafely modified during cleanup.
        unsafe {
            rcl_subscription_fini(rcl_subscription, &mut *rcl_node);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_helpers::*;
    use ros_env::test_msgs::msg;

    #[test]
    fn traits() {
        assert_send::<SubscriptionState<msg::BoundedSequences, Node>>();
        assert_sync::<SubscriptionState<msg::BoundedSequences, Node>>();
    }

    #[test]
    fn test_subscriptions() -> Result<(), RclrsError> {
        use crate::{QoSDurabilityPolicy, QoSReliabilityPolicy};

        let namespace = "/test_subscriptions_graph";
        let graph = construct_test_graph(namespace)?;

        let node_2_empty_subscription = graph
            .node2
            .create_subscription::<msg::Empty, _>("graph_test_topic_1", |_msg: msg::Empty| {})?;
        let topic1 = node_2_empty_subscription.topic_name();
        let node_2_basic_types_subscription =
            graph.node2.create_subscription::<msg::BasicTypes, _>(
                "graph_test_topic_2",
                |_msg: msg::BasicTypes| {},
            )?;
        let topic2 = node_2_basic_types_subscription.topic_name();
        let node_1_defaults_subscription = graph.node1.create_subscription::<msg::Defaults, _>(
            "graph_test_topic_3",
            |_msg: msg::Defaults| {},
        )?;
        let topic3 = node_1_defaults_subscription.topic_name();

        std::thread::sleep(std::time::Duration::from_millis(100));

        // Test count_subscriptions()
        assert_eq!(graph.node2.count_subscriptions(&topic1)?, 1);
        assert_eq!(graph.node2.count_subscriptions(&topic2)?, 1);

        // Test get_subscription_names_and_types_by_node()
        let node_1_subscription_names_and_types = graph
            .node1
            .get_subscription_names_and_types_by_node(&graph.node1.name(), namespace)?;

        let types = node_1_subscription_names_and_types.get(&topic3).unwrap();
        assert!(types.contains(&"test_msgs/msg/Defaults".to_string()));

        let node_2_subscription_names_and_types = graph
            .node2
            .get_subscription_names_and_types_by_node(&graph.node2.name(), namespace)?;

        let types = node_2_subscription_names_and_types.get(&topic1).unwrap();
        assert!(types.contains(&"test_msgs/msg/Empty".to_string()));

        let types = node_2_subscription_names_and_types.get(&topic2).unwrap();
        assert!(types.contains(&"test_msgs/msg/BasicTypes".to_string()));

        // Test get_subscriptions_info_by_topic()
        for node in [&graph.node1, &graph.node2] {
            let subscriptions_info = node.get_subscriptions_info_by_topic(&topic1)?;
            assert_eq!(subscriptions_info.len(), 1);

            let info = &subscriptions_info[0];
            assert_eq!(info.node_name, "graph_test_node_2");
            assert_eq!(info.node_namespace, namespace);
            assert_eq!(info.topic_type, "test_msgs/msg/Empty");
            assert_eq!(info.qos_profile.reliability, QoSReliabilityPolicy::Reliable);
            assert_eq!(info.qos_profile.durability, QoSDurabilityPolicy::Volatile);
        }
        Ok(())
    }

    test_with_executors! {
        fn test_node_subscription_raii(executor, node_name) {
            use crate::*;
            use std::sync::atomic::{AtomicBool, Ordering};

            let triggered = Arc::new(AtomicBool::new(false));
            let inner_triggered = Arc::clone(&triggered);
            let callback = move |_: msg::Empty| {
                inner_triggered.store(true, Ordering::Release);
            };

            let (_subscription, publisher) = {
                let node = executor
                    .create_node(node_name)
                    .unwrap();

                let qos = QoSProfile::default().keep_all().reliable();
                let subscription = node
                    .create_subscription::<msg::Empty, _>("test_topic".qos(qos), callback)
                    .unwrap();
                let publisher = node
                    .create_publisher::<msg::Empty>("test_topic".qos(qos))
                    .unwrap();

                (subscription, publisher)
            };

            publisher.publish(msg::Empty::default()).unwrap();
            let start_time = std::time::Instant::now();
            while !triggered.load(Ordering::Acquire) {
                assert!(executor.spin(SpinOptions::spin_once()).is_empty());
                assert!(start_time.elapsed() < std::time::Duration::from_secs(10));
            }
        }
    }

    test_with_executors! {
        fn test_delayed_subscription(executor, node_name) {
            use crate::*;
            use futures::{
                channel::{mpsc, oneshot},
                StreamExt,
            };
            use ros_env::example_interfaces::msg::Empty;
            use std::sync::atomic::{AtomicBool, Ordering};

            let node = executor
                .create_node(
                    node_name
                        // We need to turn off parameter services because their activity will
                        // wake up the wait set, which defeats the purpose of this test.
                        .start_parameter_services(false),
                )
                .unwrap();

            let (promise, receiver) = oneshot::channel();
            let promise = Arc::new(Mutex::new(Some(promise)));

            let success = Arc::new(AtomicBool::new(false));
            let send_success = Arc::clone(&success);

            let publisher = node.create_publisher("test_delayed_subscription").unwrap();

            let commands = Arc::clone(executor.commands());
            std::thread::spawn(move || {
                // Wait a little while so the executor can start spinning and guard
                // conditions can settle down.
                std::thread::sleep(std::time::Duration::from_millis(10));

                let _ = commands.run(async move {
                    let (sender, mut receiver) = mpsc::unbounded();
                    let _subscription = node
                        .create_subscription("test_delayed_subscription", move |_: Empty| {
                            let _ = sender.unbounded_send(());
                        })
                        .unwrap();

                    // Make sure the message doesn't get dropped due to the subscriber
                    // not being connected yet.
                    let _ = publisher.notify_on_subscriber_ready().await;

                    // Publish the message, which should trigger the executor to stop spinning
                    publisher.publish(Empty::default()).unwrap();

                    if let Some(_) = receiver.next().await {
                        send_success.store(true, Ordering::Release);
                        if let Some(promise) = promise.lock().unwrap().take() {
                            promise.send(()).unwrap();
                        }
                    }
                });
            });

            let r = executor.spin(
                SpinOptions::default()
                    .until_promise_resolved(receiver)
                    .timeout(std::time::Duration::from_secs(10)),
            );

            assert!(r.is_empty(), "{r:?}");
            let message_was_received = success.load(Ordering::Acquire);
            assert!(message_was_received);
        }
    }

    #[test]
    fn test_subscription_qos_settings() {
        use crate::*;
        use ros_env::example_interfaces::msg::Empty;

        let executor = Context::default().create_basic_executor();

        let node = executor
            .create_node(&format!("test_subscription_qos_settings_{}", line!()))
            .unwrap();

        let subscription = node
            .create_subscription("test_subscription_qos_topic".best_effort(), |_: Empty| {
                // Do nothing
            })
            .unwrap();

        let qos = subscription.qos();
        assert_eq!(qos.reliability, QoSReliabilityPolicy::BestEffort);

        let expected_qos = QoSProfile::topics_default().best_effort();
        assert_eq!(expected_qos.reliability, QoSReliabilityPolicy::BestEffort);
        let subscription = node
            .create_subscription(
                "test_subscription_qos_topic_2".qos(expected_qos),
                |_: Empty| {
                    // Do nothing
                },
            )
            .unwrap();

        let qos = subscription.qos();
        assert_eq!(expected_qos.reliability, qos.reliability);
        assert_eq!(qos.reliability, QoSReliabilityPolicy::BestEffort);

        let subscription = node
            .create_subscription(
                SubscriptionOptions {
                    topic: "test_subscription_qos_topic_3",
                    qos: expected_qos,
                },
                |_: Empty| {
                    // Do nothing
                },
            )
            .unwrap();

        let qos = subscription.qos();
        assert_eq!(expected_qos.reliability, qos.reliability);
        assert_eq!(qos.reliability, QoSReliabilityPolicy::BestEffort);
    }

    #[test]
    fn test_setting_qos_from_parameters() {
        use crate::*;
        use ros_env::example_interfaces::msg::Empty;

        let args = ["--ros-args", "-p", "qos_reliability:=best_effort"].map(ToString::to_string);

        let context = Context::new(args, InitOptions::default()).unwrap();

        let executor = context.create_basic_executor();

        let node = executor
            .create_node(&format!("test_setting_qos_from_parameters_{}", line!()))
            .unwrap();

        let qos_reliability_str = node
            .declare_parameter::<Arc<str>>("qos_reliability")
            .default("best_effort".into())
            .mandatory()
            .unwrap()
            .get();

        let mut expected_qos = QOS_PROFILE_DEFAULT;
        expected_qos.reliability = match &*qos_reliability_str {
            "reliable" => QoSReliabilityPolicy::Reliable,
            "best_effort" => QoSReliabilityPolicy::BestEffort,
            #[cfg(not(ros_distro = "humble"))]
            "best_available" => QoSReliabilityPolicy::BestAvailable,
            x => panic!("unknown reliability string: {x}"),
        };

        assert_eq!(expected_qos.reliability, QoSReliabilityPolicy::BestEffort);
        let subscription = node
            .create_subscription(
                "test_setting_qos_from_parameters_topic".qos(expected_qos),
                |_: Empty| {
                    // Do nothing
                },
            )
            .unwrap();

        let qos = subscription.qos();
        assert_eq!(expected_qos.reliability, qos.reliability);
        assert_eq!(qos.reliability, QoSReliabilityPolicy::BestEffort);
    }

    test_with_executors! {
        /// A callback can replace itself, and the new one gets the next message.
        fn subscription_callback_can_replace_itself(executor, node_name) {
            use crate::{IntoNodeOptions, SpinOptions};
            use std::{
                sync::atomic::{AtomicUsize, Ordering},
                time::{Duration, Instant},
            };

            let node = executor
                .create_node(node_name.start_parameter_services(false))
                .unwrap();
            let slot = Arc::new(Mutex::new(None::<Subscription<msg::Empty>>));
            let first = Arc::new(AtomicUsize::new(0));
            let second = Arc::new(AtomicUsize::new(0));

            let slot_cb = Arc::clone(&slot);
            let (first_cb, second_cb) = (Arc::clone(&first), Arc::clone(&second));
            let topic = "replace_callback".reliable().keep_last(10);
            let subscription = node
                .create_subscription(topic, move |_: msg::Empty| {
                    first_cb.fetch_add(1, Ordering::SeqCst);
                    let second_cb = Arc::clone(&second_cb);
                    let slot = slot_cb.lock().unwrap();
                    slot.as_ref().unwrap().set_callback(move |_: msg::Empty| {
                        second_cb.fetch_add(1, Ordering::SeqCst);
                    });
                })
                .unwrap();
            *slot.lock().unwrap() = Some(subscription);

            let publisher = node.create_publisher(topic).unwrap();
            for _ in 0..3 {
                publisher.publish(msg::Empty::default()).unwrap();
            }

            let deadline = Instant::now() + Duration::from_secs(10);
            while second.load(Ordering::SeqCst) < 2 && Instant::now() < deadline {
                executor.spin(SpinOptions::new().timeout(Duration::from_millis(20)));
            }
            assert_eq!(first.load(Ordering::SeqCst), 1);
            assert_eq!(second.load(Ordering::SeqCst), 2);
        }
    }

    #[test]
    fn messages_are_queued_while_the_callback_runs() {
        use crate::{Context, CreateBasicExecutor};
        use std::{sync::mpsc, thread, time::Duration};

        let context = Context::default();
        let node = context
            .create_basic_executor()
            .create_node("queued_node_messages")
            .unwrap();
        let (started, has_started) = mpsc::channel();
        let (finish, may_finish) = mpsc::channel();
        let subscription = node
            .create_subscription::<msg::Empty, _>("queued_node_messages", move |_: msg::Empty| {
                started.send(()).unwrap();
                may_finish.recv_timeout(Duration::from_secs(5)).unwrap();
            })
            .unwrap();
        let publisher = node
            .create_publisher::<msg::Empty>("queued_node_messages")
            .unwrap();
        while publisher.get_subscription_count().unwrap() == 0 {
            thread::sleep(Duration::from_millis(1));
        }

        let (channel, tasks) = TaskCollector::new();
        let executable = SubscriptionExecutable::<msg::Empty, ()> {
            handle: Arc::clone(&subscription.handle),
            callback: Arc::clone(&subscription.callback),
            commands: Arc::new(WorkerCommands::new_for_test(channel, &context)),
            is_node_callback: true,
            takes_loan: Arc::clone(&subscription.takes_loan),
        };
        assert_items_are_queued(executable, tasks, has_started, finish, || {
            publisher.publish(msg::Empty::default()).unwrap();
        });
    }

    test_with_executors! {
        /// Synchronous callbacks of a node can wait for the response of a service through a
        /// client of the same node.
        fn subscription_callbacks_can_wait_for_their_node(executor, node_name) {
            use crate::{Client, IntoNodeOptions, Promise, SpinOptions};
            use ros_env::test_msgs::srv;
            use std::time::Duration;

            let node = executor
                .create_node(node_name.start_parameter_services(false))
                .unwrap();
            let worker = node.create_worker(());
            let _service = worker
                .create_service::<srv::Empty, _>("wait_for_node", |_: srv::Empty_Request| {
                    srv::Empty_Response::default()
                })
                .unwrap();
            let client = node.create_client::<srv::Empty>("wait_for_node").unwrap();
            let wait_for_response = |client: &Client<srv::Empty>| {
                let response: Promise<srv::Empty_Response> =
                    client.call(srv::Empty_Request::default()).unwrap();
                let (sender, receiver) = std::sync::mpsc::channel();
                std::thread::spawn(move || {
                    let _ = sender.send(futures::executor::block_on(response));
                });

                receiver
                    .recv_timeout(Duration::from_secs(2))
                    .expect("the response never arrived")
                    .unwrap();
            };

            let (done, mut is_done) = futures::channel::mpsc::unbounded();
            let regular_done = done.clone();
            let regular_client = Arc::clone(&client);
            let _regular = node
                .create_subscription::<msg::Empty, _>("wait_regular", move |_: msg::Empty| {
                    wait_for_response(&regular_client);
                    let _ = regular_done.unbounded_send(());
                })
                .unwrap();
            let dynamic_client = Arc::clone(&client);
            let _dynamic = node
                .create_dynamic_subscription(
                    "test_msgs/msg/Empty".try_into().unwrap(),
                    "wait_dynamic",
                    move |_, _| {
                        wait_for_response(&dynamic_client);
                        let _ = done.unbounded_send(());
                    },
                )
                .unwrap();
            let publishers = ["wait_regular", "wait_dynamic"]
                .map(|topic| node.create_publisher::<msg::Empty>(topic).unwrap());

            let promise = executor.commands().run(async move {
                client.notify_on_service_ready().await.unwrap();
                for publisher in publishers {
                    while publisher.get_subscription_count().unwrap() == 0 {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    publisher.publish(msg::Empty::default()).unwrap();
                    futures::StreamExt::next(&mut is_done).await.unwrap();
                }
            });
            let options = SpinOptions::new()
                .timeout(Duration::from_secs(10))
                .until_promise_resolved(promise);
            assert_eq!(executor.spin(options), []);
        }
    }
}
