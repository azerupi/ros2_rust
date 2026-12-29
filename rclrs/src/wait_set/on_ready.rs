//! Callbacks that the middleware calls when something arrives for an entity. They let an
//! executor learn that an entity is ready without waiting on it with a wait set.

use std::{
    os::raw::c_void,
    panic::{catch_unwind, AssertUnwindSafe},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

use crate::{log_fatal, rcl_bindings::*, RclrsError, ToResult};

/// Keeps the callback of [`RclPrimitive::register_on_ready`][1] registered until it is
/// dropped.
///
/// [1]: crate::RclPrimitive::register_on_ready
pub trait OnReadyHandle: Send + Sync {}

/// For primitives that have several callback slots.
impl OnReadyHandle for Vec<Box<dyn OnReadyHandle>> {}

/// Keeps a callback registered in one of the callback slots of an entity.
///
/// rcl stores only one callback for each slot, so a slot must not be registered again
/// before this is dropped.
pub(crate) struct OnReadyRegistration<H: Send + Sync + 'static> {
    set_callback: SetOnReadyFn<H>,
    /// This has to be dropped before the context. If it is the last reference, dropping it
    /// finalizes the entity, and after that the middleware cannot use the context anymore.
    handle: Arc<H>,
    context: Arc<OnReadyContext>,
}

/// Sets the callback of one slot of an entity, or clears it if the callback is `None`.
pub(crate) type SetOnReadyFn<H> = unsafe fn(&H, rcl_event_callback_t, *const c_void) -> rcl_ret_t;

impl<H: Send + Sync + 'static> OnReadyRegistration<H> {
    /// Call `on_ready` with the number of new items whenever something arrives.
    ///
    /// This happens on a thread of the middleware, which may hold locks at that time. So
    /// `on_ready` must not block, use the entity or write to the log.
    pub(crate) fn new(
        handle: Arc<H>,
        set_callback: SetOnReadyFn<H>,
        on_ready: impl Fn(usize) + Send + Sync + 'static,
    ) -> Result<Self, RclrsError> {
        let registration = Self {
            set_callback,
            handle,
            context: Arc::new(OnReadyContext {
                is_enabled: AtomicBool::new(true),
                on_ready: Box::new(on_ready),
            }),
        };

        let user_data = Arc::as_ptr(&registration.context).cast();
        // SAFETY: The context stays alive until the callback is cleared, see `drop`. That
        // also runs if this fails, because some middlewares store the callback before they
        // report an error.
        unsafe { set_callback(&registration.handle, Some(call_on_ready), user_data) }.ok()?;

        Ok(registration)
    }
}

impl<H: Send + Sync + 'static> OnReadyHandle for OnReadyRegistration<H> {}

impl<H: Send + Sync + 'static> Drop for OnReadyRegistration<H> {
    fn drop(&mut self) {
        // SAFETY: Null arguments clear the callback.
        let cleared = unsafe { (self.set_callback)(&self.handle, None, std::ptr::null()) }.ok();

        let was_enabled = self.context.is_enabled.swap(false, Ordering::AcqRel);
        if !was_enabled {
            log_fatal!(
                "rclrs.on_ready",
                "A callback for new items panicked, so its entity stopped receiving them",
            );
        }

        if cleared.is_err() {
            // The middleware may still call the callback, so its context has to stay.
            std::mem::forget(Arc::clone(&self.context));
        }
    }
}

/// The middleware gets a pointer to this together with [`call_on_ready`].
struct OnReadyContext {
    is_enabled: AtomicBool,
    on_ready: Box<dyn Fn(usize) + Send + Sync>,
}

unsafe extern "C" fn call_on_ready(user_data: *const c_void, number_of_items: usize) {
    // SAFETY: This is the pointer from `OnReadyRegistration::new`, and the context stays
    // alive for as long as the middleware may use it.
    let context = unsafe { &*user_data.cast::<OnReadyContext>() };
    if !context.is_enabled.load(Ordering::Acquire) {
        return;
    }

    // A panic must not unwind into the middleware. It is logged later, because the logger
    // takes a lock that another thread may hold while it waits for the middleware.
    let call = AssertUnwindSafe(|| (context.on_ready)(number_of_items));
    if catch_unwind(call).is_err() {
        context.is_enabled.store(false, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        test_helpers::WaitableCollector, Context, IntoNodeOptions, IntoPrimitiveOptions, Promise,
        RclPrimitiveKind, RclReturnCode, ReadyKind,
    };
    use ros_env::test_msgs::{msg, srv};
    use std::{
        sync::{
            mpsc::{channel, RecvTimeoutError},
            Mutex,
        },
        thread,
        time::Duration,
    };

    /// Every kind of primitive that receives something from the middleware reports it, and
    /// nothing has to spin for that.
    #[test]
    fn primitives_report_new_items() {
        let (runtime, waitables) = WaitableCollector::new();
        let executor = Context::default().create_executor(runtime);
        let node = executor
            .create_node("report_new_items".start_parameter_services(false))
            .unwrap();
        let _subscription = node
            .create_subscription("report_new_items", |_: msg::Empty| {})
            .unwrap();
        let _dynamic_subscription = node
            .create_dynamic_subscription(
                "test_msgs/msg/Empty".try_into().unwrap(),
                "report_new_items",
                |_, _| {},
            )
            .unwrap();
        // This runs the callback right away, unlike a service of the node.
        let worker = node.create_worker(());
        let _service = worker
            .create_service::<srv::Empty, _>("report_new_items", |_: srv::Empty_Request| {
                srv::Empty_Response::default()
            })
            .unwrap();
        let client = node
            .create_client::<srv::Empty>("report_new_items")
            .unwrap();
        let publisher = node.create_publisher("report_new_items").unwrap();
        while publisher.get_subscription_count().unwrap() < 2 || !client.service_is_ready().unwrap()
        {
            thread::sleep(Duration::from_millis(1));
        }

        let (sender, ready) = channel();
        let mut waitables: Vec<_> = waitables.try_iter().collect();
        let registrations: Vec<_> = waitables
            .iter()
            .filter_map(|waitable| {
                let kind = waitable.primitive.kind();
                let sender = sender.clone();
                let on_ready = move |_: ReadyKind, _: usize| sender.send(kind).unwrap();

                waitable
                    .primitive
                    .register_on_ready(Box::new(on_ready))
                    .unwrap()
            })
            .collect();
        let next = || ready.recv_timeout(Duration::from_secs(5)).unwrap();

        publisher.publish(msg::Empty::default()).unwrap();
        assert!([next(), next()] == [RclPrimitiveKind::Subscription; 2]);

        let _response: Promise<srv::Empty_Response> =
            client.call(srv::Empty_Request::default()).unwrap();
        assert!(next() == RclPrimitiveKind::Service);
        for waitable in &mut waitables {
            if waitable.primitive.kind() == RclPrimitiveKind::Service {
                // SAFETY: The payload of the worker is `()`.
                unsafe { waitable.primitive.execute(ReadyKind::Basic, &mut ()) }.unwrap();
            }
        }
        assert!(next() == RclPrimitiveKind::Client);

        // After the drop nothing is reported anymore, and nothing keeps the callback alive.
        drop(registrations);
        publisher.publish(msg::Empty::default()).unwrap();
        drop(sender);
        assert!(ready.recv_timeout(Duration::from_secs(5)) == Err(RecvTimeoutError::Disconnected));
    }

    /// Drops registrations while the middleware calls them.
    #[test]
    fn callbacks_can_be_dropped_while_messages_arrive() {
        let (runtime, waitables) = WaitableCollector::new();
        let executor = Context::default().create_executor(runtime);
        let node = executor
            .create_node("drop_on_ready".start_parameter_services(false))
            .unwrap();
        let topic = "drop_on_ready".reliable().keep_last(1);
        let _subscription = node.create_subscription(topic, |_: msg::Empty| {}).unwrap();
        let publisher = node.create_publisher(topic).unwrap();
        let waitable = waitables
            .try_iter()
            .find(|waitable| waitable.primitive.kind() == RclPrimitiveKind::Subscription)
            .unwrap();

        let is_done = AtomicBool::new(false);
        thread::scope(|scope| {
            scope.spawn(|| {
                while !is_done.load(Ordering::Relaxed) {
                    publisher.publish(msg::Empty::default()).unwrap();
                    thread::sleep(Duration::from_micros(50));
                }
            });

            for _ in 0..2000 {
                let value = Box::new(1);
                let on_ready = move |_: ReadyKind, _: usize| assert_eq!(*value, 1);
                let registration = waitable.primitive.register_on_ready(Box::new(on_ready));
                thread::sleep(Duration::from_micros(100));
                drop(registration.unwrap().unwrap());
            }
            is_done.store(true, Ordering::Relaxed);
        });
    }

    /// An entity whose callback can be called by the test. It refuses to clear a callback.
    #[derive(Default)]
    struct FakeEntity {
        callback: Mutex<Option<(rcl_event_callback_t, usize)>>,
    }

    impl FakeEntity {
        unsafe fn set_callback(
            &self,
            callback: rcl_event_callback_t,
            user_data: *const c_void,
        ) -> rcl_ret_t {
            if callback.is_none() {
                return RclReturnCode::Error as rcl_ret_t;
            }
            *self.callback.lock().unwrap() = Some((callback, user_data as usize));

            RclReturnCode::Ok as rcl_ret_t
        }

        fn call(&self) {
            let (callback, user_data) = self.callback.lock().unwrap().unwrap();
            // SAFETY: The context must never be freed, because the callback is never cleared.
            unsafe { callback.unwrap()(user_data as *const c_void, 1) }
        }
    }

    /// A callback runs until it panics, or until it is dropped. The latter also has to be
    /// safe if the middleware keeps calling it.
    #[test]
    fn callbacks_are_disabled_after_a_panic_or_a_failed_drop() {
        let (sender, calls) = channel();
        for panics in [true, false] {
            let entity = Arc::new(FakeEntity::default());
            let sender = sender.clone();
            let registration =
                OnReadyRegistration::new(Arc::clone(&entity), FakeEntity::set_callback, move |n| {
                    sender.send(n).unwrap();
                    assert!(!panics, "expected panic of a callback");
                })
                .unwrap();

            entity.call();
            entity.call();
            assert_eq!(calls.try_iter().count(), if panics { 1 } else { 2 });

            drop(registration);
            entity.call();
            assert_eq!(calls.try_iter().count(), 0);
        }
    }
}
