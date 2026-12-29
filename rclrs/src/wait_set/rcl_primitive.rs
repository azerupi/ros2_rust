use std::{any::Any, sync::MutexGuard};

use futures::future::BoxFuture;

use crate::{
    log_error, rcl_bindings::*, InnerGuardConditionHandle, OnReadyHandle, RclrsError, ToResult,
};

/// This provides the public API for executing a waitable item.
pub trait RclPrimitive: Send + Sync {
    /// Trigger this primitive to run.
    ///
    /// * `payload` - The shared payload expected by the primitive. For primitives
    ///   sent through the [`ExecutorChannel`][1], this must be `&mut ()`. For
    ///   primitives sent through a [`WorkerChannel`][2] by a [`Worker`][3] this must be
    ///   the same type as the `Worker`'s generic argument.
    ///
    /// SAFETY: Make sure the type of the payload always matches what the primitive
    /// expects to receive. For now we will return an error if there is a mismatch.
    /// In the future we may use `std::Any::downcast_mut_unchecked` once it
    /// stabilizes, which would give undefined behavior in a mismatch, making it
    /// a serious safety concern.
    ///
    /// [1]: crate::ExecutorChannel
    /// [2]: crate::WorkerChannel
    /// [3]: crate::Worker
    unsafe fn execute(&mut self, ready: ReadyKind, payload: &mut dyn Any)
        -> Result<(), RclrsError>;

    /// Like [`execute`][Self::execute], but tells the executor what happened.
    ///
    /// An executor that is driven by events needs this to know when a primitive has no more
    /// work, and to decide where the future of an async callback runs. The default
    /// implementation calls [`execute`][Self::execute] and returns [`Execution::Unknown`].
    ///
    /// # Safety
    ///
    /// The requirements are the same as for [`execute`][Self::execute].
    unsafe fn try_execute(
        &mut self,
        ready: ReadyKind,
        payload: &mut dyn Any,
    ) -> Result<Execution, RclrsError> {
        // SAFETY: The caller upholds the requirements, which are the same.
        unsafe { self.execute(ready, payload) }?;

        Ok(Execution::Unknown)
    }

    /// Indicate what kind of primitive this is.
    fn kind(&self) -> RclPrimitiveKind;

    /// Provide the handle for this primitive
    fn handle(&self) -> RclPrimitiveHandle<'_>;

    /// Let the middleware call `on_ready` when something arrives for this primitive, so an
    /// executor does not need a wait set to find out. The arguments are what became ready,
    /// which can be passed to [`execute`][Self::execute], and the number of new items.
    ///
    /// `on_ready` runs on a thread of the middleware and must not block, use the primitive
    /// or write to the log. It stays registered until the returned handle is dropped, and
    /// only one can be registered at a time.
    ///
    /// This returns `None` for primitives that the middleware does not report, like timers
    /// and guard conditions.
    fn register_on_ready(
        &self,
        on_ready: Box<dyn Fn(ReadyKind, usize) + Send + Sync>,
    ) -> Result<Option<Box<dyn OnReadyHandle>>, RclrsError> {
        let _ = on_ready;

        Ok(None)
    }

    /// Tells the Tokio executor when this primitive is due, for primitives that become ready
    /// at a point in time. The middleware has no callback for those.
    #[cfg(feature = "tokio-executor")]
    #[doc(hidden)]
    #[allow(private_interfaces)]
    fn alarm(&self) -> Option<crate::executor::Alarm> {
        None
    }
}

/// What [`RclPrimitive::try_execute`] did.
#[non_exhaustive]
pub enum Execution {
    /// There was nothing to do, for example because no message was available.
    NoWork,
    /// One item was processed.
    Ran,
    /// One item was taken and handed to an async callback. The callback is only
    /// finished when this future is, and the executor decides where to run it.
    Pending(BoxFuture<'static, ()>),
    /// The primitive does not report what it did.
    Unknown,
}

impl Execution {
    /// Turn a failed take into [`Execution::NoWork`]. A take can fail when a
    /// primitive is woken up although nothing is available, which is harmless.
    pub(crate) fn from_take(result: Result<Self, RclrsError>) -> Result<Self, RclrsError> {
        match result {
            Err(err) if err.is_take_failed() => Ok(Self::NoWork),
            other => other,
        }
    }

    /// The outcome of a callback, which returns a future if it is async.
    pub(crate) fn from_callback(future: Option<BoxFuture<'static, ()>>) -> Self {
        future.map_or(Self::Ran, Self::Pending)
    }
}

/// Enum to describe the kind of an executable.
#[derive(Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub enum RclPrimitiveKind {
    /// Subscription
    Subscription,
    /// Guard Condition
    GuardCondition,
    /// Timer
    Timer,
    /// Client
    Client,
    /// Service
    Service,
    /// Event
    Event,
    /// Action Server
    ActionServer,
    /// Action Client
    ActionClient,
}

/// Used by the wait set to obtain the handle of a primitive.
#[derive(Debug)]
pub enum RclPrimitiveHandle<'a> {
    /// Handle for a subscription
    Subscription(MutexGuard<'a, rcl_subscription_t>),
    /// Handle for a guard condition
    GuardCondition(MutexGuard<'a, InnerGuardConditionHandle>),
    /// Handle for a timer
    Timer(MutexGuard<'a, rcl_timer_t>),
    /// Handle for a client
    Client(MutexGuard<'a, rcl_client_t>),
    /// Handle for a service
    Service(MutexGuard<'a, rcl_service_t>),
    /// Handle for an event
    Event(MutexGuard<'a, rcl_event_t>),
    /// Handle for an action server
    ActionServer(MutexGuard<'a, rcl_action_server_t>),
    /// Handle for an action client
    ActionClient(MutexGuard<'a, rcl_action_client_t>),
}

/// Describe the way in which a waitable is ready.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum ReadyKind {
    /// The basic readiness is for most wait set primitives, which only have one
    /// execution path that may be ready.
    Basic,
    /// This type of readiness is specific to action servers, which consist of
    /// multiple primitives. Any combination of those primitives might be ready,
    /// and we need to know which to execute specifically.
    ActionServer(ActionServerReady),
    /// This type of readiness is specific to action clients, which consist of
    /// multiple primitives. Any combination of those primitives might be ready,
    /// and we need to know which to execute specifically.
    ActionClient(ActionClientReady),
}

impl ReadyKind {
    /// Convert a pointer's status into a basic ready indicator.
    pub fn from_ptr<T>(ptr: *const T) -> Option<Self> {
        if ptr.is_null() {
            None
        } else {
            Some(Self::Basic)
        }
    }

    /// This is used by the basic primitive types to validate that they are
    /// receiving ready information that matches their primitive type.
    pub fn for_basic(self) -> Result<(), RclrsError> {
        match self {
            Self::Basic => Ok(()),
            _ => Err(RclrsError::InvalidReadyInformation {
                expected: Self::Basic,
                received: self,
            }),
        }
    }

    /// This is used by action servers to get their readiness information.
    pub fn for_action_server(self) -> Result<ActionServerReady, RclrsError> {
        match self {
            Self::ActionServer(ready) => Ok(ready),
            _ => Err(RclrsError::InvalidReadyInformation {
                expected: Self::ActionServer(Default::default()),
                received: self,
            }),
        }
    }

    /// This is used by action clients to get their readiness information.
    pub fn for_action_client(self) -> Result<ActionClientReady, RclrsError> {
        match self {
            Self::ActionClient(ready) => Ok(ready),
            _ => Err(RclrsError::InvalidReadyInformation {
                expected: Self::ActionClient(Default::default()),
                received: self,
            }),
        }
    }
}

/// This is the ready information for an action server.
///
/// Action servers provide multiple services bundled together. When a wait set
/// wakes up it is possible for any number of those services to be ready for
/// processing. This struct conveys which of an action's services are ready.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct ActionServerReady {
    /// True if there is a goal request message ready to take, false otherwise.
    pub goal_request: bool,
    /// True if there is a cancel request message ready to take, false otherwise.
    pub cancel_request: bool,
    /// True if there is a result request message ready to take, false otherwise.
    pub result_request: bool,
    /// True if a goal has expired, false otherwise.
    pub goal_expired: bool,
}

impl Default for ActionServerReady {
    fn default() -> Self {
        Self {
            goal_request: false,
            cancel_request: false,
            result_request: false,
            goal_expired: false,
        }
    }
}

impl ActionServerReady {
    pub(crate) const NONE: Self = Self {
        goal_request: false,
        cancel_request: false,
        result_request: false,
        goal_expired: false,
    };

    pub(crate) const GOAL_REQUEST: Self = Self {
        goal_request: true,
        ..Self::NONE
    };

    pub(crate) const CANCEL_REQUEST: Self = Self {
        cancel_request: true,
        ..Self::NONE
    };

    pub(crate) const RESULT_REQUEST: Self = Self {
        result_request: true,
        ..Self::NONE
    };

    #[cfg(feature = "tokio-executor")]
    pub(crate) const GOAL_EXPIRED: Self = Self {
        goal_expired: true,
        ..Self::NONE
    };

    /// Check whether any primitives in an action server are ready to be processed.
    ///
    /// SAFETY: This calls a function which is not thread-safe. The wait set and
    /// action server handles must not be in used in any other threads. The
    /// [`MutexGuard`] should ensure this for the action server, but it is up to
    /// the caller to ensure that the wait set is not being simultaneously accessed
    /// in any other thread.
    pub(crate) unsafe fn check(
        wait_set: &rcl_wait_set_t,
        action_server: MutexGuard<rcl_action_server_t>,
    ) -> Option<ReadyKind> {
        let mut ready = ActionServerReady::default();
        let r = unsafe {
            // SAFETY: We give a safety warning to ensure that the wait set is
            // not being used elsewhere. The action server handle is guarded by
            // the mutex. With those two requirements met, we do not need to
            // worry about this function not being thread-safe.
            rcl_action_server_wait_set_get_entities_ready(
                wait_set,
                &*action_server,
                &mut ready.goal_request,
                &mut ready.cancel_request,
                &mut ready.result_request,
                &mut ready.goal_expired,
            )
        };

        if let Err(err) = r.ok() {
            log_error!(
                "ActionServerReady.check",
                "Error while checking readiness for action server: {err}",
            );
        }

        if ready.any_ready() {
            Some(ReadyKind::ActionServer(ready))
        } else {
            None
        }
    }

    /// Check whether any of the primitives of the action server are ready. When
    /// this is false, we can skip producing a [`ReadyKind`] entirely.
    pub fn any_ready(&self) -> bool {
        self.goal_request || self.cancel_request || self.result_request || self.goal_expired
    }
}

/// This is the ready information for an action client.
///
/// Action clients contain multiple service clients bundled together, as well as
/// some subscribers. When a wait set wakes up it is possible for any number of
/// those services or subscriptions to be ready for processing. This struct
/// conveys which of an action client's messages are ready.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct ActionClientReady {
    /// True if there is a feedback message ready to take, false otherwise.
    pub feedback: bool,
    /// True if there is a status message ready to take, false otherwise.
    pub status: bool,
    /// True if there is a goal response message ready to take, false otherwise.
    pub goal_response: bool,
    /// True if there is a cancel response message ready to take, false otherwise.
    pub cancel_response: bool,
    /// True if there is a result response message ready to take, false otherwise.
    pub result_response: bool,
}

impl ActionClientReady {
    pub(crate) const NONE: Self = Self {
        feedback: false,
        status: false,
        goal_response: false,
        cancel_response: false,
        result_response: false,
    };

    pub(crate) const FEEDBACK: Self = Self {
        feedback: true,
        ..Self::NONE
    };

    pub(crate) const STATUS: Self = Self {
        status: true,
        ..Self::NONE
    };

    pub(crate) const GOAL_RESPONSE: Self = Self {
        goal_response: true,
        ..Self::NONE
    };

    pub(crate) const CANCEL_RESPONSE: Self = Self {
        cancel_response: true,
        ..Self::NONE
    };

    pub(crate) const RESULT_RESPONSE: Self = Self {
        result_response: true,
        ..Self::NONE
    };

    pub(crate) unsafe fn check(
        wait_set: &rcl_wait_set_t,
        action_client: MutexGuard<rcl_action_client_t>,
    ) -> Option<ReadyKind> {
        let mut ready = ActionClientReady::default();
        let r = unsafe {
            // SAFETY: We give a safety warning to ensure that the wait set is
            // not being used elsewhere. The action client handle is guarded by
            // the mutex. With those two requirements met, we do not need to
            // worry about this function not being thread-safe.
            rcl_action_client_wait_set_get_entities_ready(
                wait_set,
                &*action_client,
                &mut ready.feedback,
                &mut ready.status,
                &mut ready.goal_response,
                &mut ready.cancel_response,
                &mut ready.result_response,
            )
        };

        if let Err(err) = r.ok() {
            log_error!(
                "ActionClientReady.check",
                "Error while checking readiness for action client: {err}",
            );
        }

        if ready.any_ready() {
            Some(ReadyKind::ActionClient(ready))
        } else {
            None
        }
    }

    /// Check whether any of the primitives of the action client are ready. When
    /// this is false, we can skip producing a [`ReadyKind`] entirely.
    pub fn any_ready(&self) -> bool {
        self.feedback
            || self.status
            || self.goal_response
            || self.cancel_response
            || self.result_response
    }
}

impl Default for ActionClientReady {
    fn default() -> Self {
        Self {
            feedback: false,
            status: false,
            goal_response: false,
            cancel_response: false,
            result_response: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        test_helpers::WaitableCollector, Context, IntoNodeOptions, Promise, Waitable, Worker,
    };
    use futures::FutureExt;
    use ros_env::test_msgs::{msg, srv};
    use std::{sync::mpsc::Receiver, thread, time::Duration};

    /// Each kind of callback reports whether it was called, and only an async one leaves a
    /// future behind.
    #[test]
    fn callbacks_report_what_they_did() {
        let (runtime, waitables) = WaitableCollector::new();
        let executor = Context::default().create_executor(runtime);
        let node = executor
            .create_node("report_execution".start_parameter_services(false))
            .unwrap();
        let worker: Worker<()> = node.create_worker(());
        let topic = "report_execution";
        let empty_type = || "test_msgs/msg/Empty".try_into().unwrap();
        let _: Vec<_> = waitables.try_iter().collect();

        let _regular = node.create_subscription(topic, |_: msg::Empty| {});
        let mut regular = next_waitable(&waitables);
        let _of_worker = worker.create_subscription(topic, |_: msg::Empty| {});
        let mut of_worker = next_waitable(&waitables);
        let _asynchronous = node.create_async_subscription(topic, |_: msg::Empty| async {});
        let mut asynchronous = next_waitable(&waitables);
        let _dynamic = node.create_dynamic_subscription(empty_type(), topic, |_, _| {});
        let mut dynamic = next_waitable(&waitables);
        let _dynamic_of_worker =
            worker.create_dynamic_subscription(empty_type(), topic, |_, _, _| {});
        let mut dynamic_of_worker = next_waitable(&waitables);

        let publisher = node.create_publisher(topic).unwrap();
        while publisher.get_subscription_count().unwrap() < 5 {
            thread::sleep(Duration::from_millis(1));
        }
        publisher.publish(msg::Empty::default()).unwrap();
        for waitable in [
            &mut regular,
            &mut of_worker,
            &mut dynamic,
            &mut dynamic_of_worker,
        ] {
            assert!(matches!(wait_for_execution(waitable), Execution::Ran));
            assert!(matches!(try_execute(waitable), Execution::NoWork));
        }
        assert!(matches!(
            wait_for_execution(&mut asynchronous),
            Execution::Pending(_)
        ));

        let _service = node.create_async_service::<srv::Empty, _>(
            "report_execution",
            |_: srv::Empty_Request| async { srv::Empty_Response::default() },
        );
        let mut service = next_waitable(&waitables);
        let client = node
            .create_client::<srv::Empty>("report_execution")
            .unwrap();
        let mut client_waitable = next_waitable(&waitables);
        while !client.service_is_ready().unwrap() {
            thread::sleep(Duration::from_millis(1));
        }
        assert!(matches!(try_execute(&mut service), Execution::NoWork));

        let response: Promise<srv::Empty_Response> =
            client.call(srv::Empty_Request::default()).unwrap();
        let Execution::Pending(callback) = wait_for_execution(&mut service) else {
            panic!("the async callback did not return a future");
        };
        assert!(matches!(
            try_execute(&mut client_waitable),
            Execution::NoWork
        ));
        callback.now_or_never().unwrap();
        assert!(matches!(
            wait_for_execution(&mut client_waitable),
            Execution::Ran
        ));
        assert!(response.now_or_never().unwrap().is_ok());
    }

    fn next_waitable(waitables: &Receiver<Waitable>) -> Waitable {
        waitables.try_recv().unwrap()
    }

    fn try_execute(waitable: &mut Waitable) -> Execution {
        // SAFETY: Both the payload of a node and the one of the worker are `()`.
        unsafe { waitable.primitive.try_execute(ReadyKind::Basic, &mut ()) }.unwrap()
    }

    /// Execute a primitive until its item has arrived.
    fn wait_for_execution(waitable: &mut Waitable) -> Execution {
        for _ in 0..5000 {
            match try_execute(waitable) {
                Execution::NoWork => thread::sleep(Duration::from_millis(1)),
                execution => return execution,
            }
        }

        panic!("nothing arrived");
    }
}
