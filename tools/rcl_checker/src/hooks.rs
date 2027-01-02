//! The functions that replace the ones of `rcl`, `rcl_action` and `rcutils`.
//!
//! Every integer and pointer parameter is declared as `usize`. That is how they are passed on
//! x86-64 and AArch64 Linux, and it avoids a dependency on the bindings. Structs that are
//! passed by value need their real size.

use crate::state::{
    added_to_wait_set, created, created_internal, watch_exit, Call,
    Kind::{self, *},
    Read, Resource, Write,
};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// `rcl_allocator_t`, and `rcl_guard_condition_options_t` which only contains one.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct Allocator([usize; 5]);

/// `rcl_jump_threshold_t`.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct JumpThreshold([usize; 3]);

/// Finds the real function behind a hook.
fn real(cache: &AtomicUsize, name: &'static str) -> usize {
    let mut address = cache.load(Ordering::Relaxed);
    if address == 0 {
        // SAFETY: The name ends with a nul byte, which the macro below adds.
        address = unsafe { libc::dlsym(libc::RTLD_NEXT, name.as_ptr().cast()) } as usize;
        assert!(address != 0, "rcl_checker: {name} not found");
        cache.store(address, Ordering::Relaxed);
    }
    address
}

/// Defines a hook. The first block describes what the call uses, and the optional second block
/// runs while the call is still active, with the return value bound to the given name.
macro_rules! hook {
    ($name:ident($($arg:ident $(: $ty:ty)?),*) |$call:ident| $before:expr $(, |$ret:ident| $after:expr)?) => {
        #[no_mangle]
        pub unsafe extern "C" fn $name($($arg: hook!(@ty $($ty)?)),*) -> usize {
            static REAL: AtomicUsize = AtomicUsize::new(0);
            let real = real(&REAL, concat!(stringify!($name), "\0"));
            // SAFETY: The signature matches the one of the real function.
            let real: unsafe extern "C" fn($(hook!(@ty $($ty)?)),*) -> usize =
                unsafe { std::mem::transmute(real) };
            let $call = Call::new(stringify!($name));
            let call = $before;
            if let Some(error) = call.fault() {
                return error;
            }
            let result = call.run(|| unsafe { real($($arg),*) });
            $(
                let $ret = result as i32;
                $after;
            )?
            drop(call);
            result
        }
    };
    (@ty) => { usize };
    (@ty $ty:ty) => { $ty };
}

/// Hooks for functions that use one object, with no other effect.
macro_rules! simple {
    ($method:ident $kind:ident: $($name:ident($first:ident $(, $arg:ident)*))*) => {
        $(hook!($name($first $(, $arg)*) |call| call.$method($kind, $first));)*
    };
}

// Contexts and global state.

static RMW_LOADED: AtomicBool = AtomicBool::new(false);

hook!(rcl_init_options_init(options, allocator: Allocator)
    |call| if RMW_LOADED.load(Ordering::Relaxed) {
        call
    } else {
        // The first call loads the rmw library into a global without any lock.
        call.resource(Resource::FirstUse("the first load of the rmw library"), Write)
    },
    |_ret| RMW_LOADED.store(true, Ordering::Relaxed));

hook!(
    rcl_init(argc, argv, options, context) | call | call.init(),
    |ret| if ret == 0 {
        created(Context, context, &[])
    }
);
hook!(rcl_context_fini(context) | call | call.finalizes(Context, context));
simple!(uses Context: rcl_shutdown(context));

fn logging_initialized() -> bool {
    static CACHE: AtomicUsize = AtomicUsize::new(0);
    let address = real(&CACHE, "g_rcutils_logging_initialized\0");
    // SAFETY: This is a global bool in rcutils.
    unsafe { (*(address as *const AtomicBool)).load(Ordering::Relaxed) }
}

hook!(rcutils_logging_initialize_with_allocator(allocator: Allocator)
|call| if logging_initialized() {
    call
} else {
    call.resource(Resource::FirstUse("the first initialization of logging"), Write)
});

// Hash maps. The logger levels and the /rosout publishers are global ones.

hook!(
    rcutils_hash_map_init(map, capacity, key_size, data_size, hash, compare, allocator)
        | call
        | call.resource(Resource::HashMap(map), Write)
);
hook!(rcutils_hash_map_fini(map) | call | call.resource(Resource::HashMap(map), Write));
hook!(rcutils_hash_map_set(map, key, value) | call | call.resource(Resource::HashMap(map), Write));
hook!(rcutils_hash_map_unset(map, key) | call | call.resource(Resource::HashMap(map), Write));
hook!(rcutils_hash_map_get(map, key, value) | call | call.resource(Resource::HashMap(map), Read));
hook!(rcutils_hash_map_key_exists(map, key) | call | call.resource(Resource::HashMap(map), Read));
hook!(
    rcutils_hash_map_get_next_key_and_data(map, previous, key, value)
        | call
        | call.resource(Resource::HashMap(map), Read)
);

// Clocks.

hook!(
    rcl_clock_init(kind, clock, allocator) | call | call.init(),
    |ret| if ret == 0 {
        created(Clock, clock, &[])
    }
);
hook!(rcl_clock_fini(clock) | call | call.finalizes(Clock, clock));
simple!(uses Clock: rcl_clock_get_now(clock, now));
simple!(changes Clock:
    rcl_enable_ros_time_override(clock)
    rcl_disable_ros_time_override(clock)
    rcl_set_ros_time_override(clock, time)
    rcl_clock_remove_jump_callback(clock, callback, data));
hook!(rcl_clock_add_jump_callback(clock, threshold: JumpThreshold, callback, data)
    |call| call.changes(Clock, clock));

// Timers.

hook!(rcl_timer_init2(timer, clock, context, period, callback, allocator: Allocator, autostart)
    |call| call.init().uses(Clock, clock).uses(Context, context),
    |ret| if ret == 0 { created(Timer, timer, &[(Clock, clock), (Context, context)]) });
hook!(rcl_timer_fini(timer) | call | call.finalizes(Timer, timer));
simple!(uses Timer:
    rcl_timer_call(timer)
    rcl_timer_call_with_info(timer, info)
    rcl_timer_is_ready(timer, ready)
    rcl_timer_cancel(timer)
    rcl_timer_reset(timer)
    rcl_timer_get_time_until_next_call(timer, time));

// Nodes.

hook!(
    rcl_node_init(node, name, namespace, context, options)
        | call
        | call.init().uses(Context, context),
    |ret| if ret == 0 {
        created(Node, node, &[(Context, context)]);
        // rcl creates this one with a direct call, which a hook does not see.
        static GET: AtomicUsize = AtomicUsize::new(0);
        let get = real(&GET, "rcl_node_get_graph_guard_condition\0");
        // SAFETY: The signature matches, and the node was just initialized.
        let guard = unsafe {
            let get: unsafe extern "C" fn(usize) -> usize = std::mem::transmute(get);
            get(node)
        };
        created_internal(GuardCondition, guard, &[(Context, context)]);
        // The first node makes the rmw register its exit handlers.
        watch_exit();
    }
);
hook!(rcl_node_fini(node) | call | call.finalizes(Node, node));
simple!(uses Node:
    rcl_logging_rosout_init_publisher_for_node(node)
    rcl_logging_rosout_fini_publisher_for_node(node)
    rcl_get_topic_names_and_types(node, allocator, no_demangle, result)
    rcl_count_publishers(node, topic, count)
    rcl_count_subscribers(node, topic, count)
    rcl_service_server_is_available(node, client, available));

// Publishers, subscriptions, clients and services.

/// Hooks for the entities that belong to a node.
macro_rules! node_entity {
    ($kind:ident $init:ident $fini:ident) => {
        hook!(
            $init(entity, node, type_support, name, options) | call | call.init().uses(Node, node),
            |ret| if ret == 0 {
                created($kind, entity, &[(Node, node)])
            }
        );
        hook!($fini(entity, node) | call | call.uses(Node, node).finalizes($kind, entity));
    };
}
node_entity!(Publisher rcl_publisher_init rcl_publisher_fini);
node_entity!(Subscription rcl_subscription_init rcl_subscription_fini);
node_entity!(Client rcl_client_init rcl_client_fini);
node_entity!(Service rcl_service_init rcl_service_fini);
node_entity!(ActionClient rcl_action_client_init rcl_action_client_fini);

simple!(uses Publisher:
    rcl_publish(publisher, message, allocation)
    rcl_publish_loaned_message(publisher, message, allocation)
    rcl_publisher_get_subscription_count(publisher, count));
simple!(changes Publisher:
    rcl_borrow_loaned_message(publisher, type_support, message)
    rcl_return_loaned_message_from_publisher(publisher, message));
simple!(changes Subscription:
    rcl_take(subscription, message, info, allocation)
    rcl_take_serialized_message(subscription, message, info, allocation)
    rcl_take_loaned_message(subscription, message, info, allocation)
    rcl_return_loaned_message_from_subscription(subscription, message));
simple!(uses Client: rcl_send_request(client, request, sequence_number));
simple!(changes Client:
    rcl_take_response(client, header, response)
    rcl_take_response_with_info(client, header, response));
simple!(uses Service: rcl_send_response(service, header, response));
simple!(changes Service:
    rcl_take_request(service, header, request)
    rcl_take_request_with_info(service, header, request));

// Actions.

hook!(
    rcl_action_server_init(server, node, clock, type_support, name, options)
        | call
        | call.init().uses(Node, node).uses(Clock, clock),
    |ret| if ret == 0 {
        created(ActionServer, server, &[(Node, node), (Clock, clock)])
    }
);
hook!(
    rcl_action_server_fini(server, node)
        | call
        | call.uses(Node, node).finalizes(ActionServer, server)
);
simple!(uses ActionServer:
    rcl_action_publish_feedback(server, feedback)
    rcl_action_publish_status(server, status)
    rcl_action_send_goal_response(server, header, response)
    rcl_action_send_result_response(server, header, response)
    rcl_action_send_cancel_response(server, header, response));
// These read or change the list of goals of the server.
simple!(changes ActionServer:
    rcl_action_take_goal_request(server, header, request)
    rcl_action_take_result_request(server, header, request)
    rcl_action_take_cancel_request(server, header, request)
    rcl_action_accept_new_goal(server, goal)
    rcl_action_process_cancel_request(server, request, response)
    rcl_action_get_goal_status_array(server, status)
    rcl_action_expire_goals(server, goals, capacity, count)
    rcl_action_notify_goal_done(server));
simple!(uses ActionClient:
    rcl_action_send_goal_request(client, request, sequence_number)
    rcl_action_send_result_request(client, request, sequence_number)
    rcl_action_send_cancel_request(client, request, sequence_number));

// Guard conditions.

hook!(rcl_guard_condition_init(guard, context, options: Allocator)
    |call| call.init().uses(Context, context),
    |ret| if ret == 0 { created(GuardCondition, guard, &[(Context, context)]) });
hook!(rcl_guard_condition_fini(guard) | call | call.finalizes(GuardCondition, guard));
simple!(uses GuardCondition: rcl_trigger_guard_condition(guard));

// Wait sets.

hook!(rcl_wait_set_init(
    set, subscriptions, guards, timers, clients, services, events, context,
    allocator: Allocator
)
|call| call.init().uses(Context, context),
|ret| if ret == 0 {
    created(WaitSet, set, &[(Context, context)])
});
hook!(rcl_wait_set_fini(set) | call | call.finalizes(WaitSet, set));
hook!(rcl_wait_set_clear(set) | call | call.clears(set));
simple!(changes WaitSet:
    rcl_wait_set_resize(set, subscriptions, guards, timers, clients, services, events));

fn add(call: Call, set: usize, kind: Kind, entity: usize) -> Call {
    call.changes(WaitSet, set).uses(kind, entity)
}
macro_rules! wait_set_add {
    ($($kind:ident $name:ident)*) => {
        $(hook!($name(set, entity, index)
            |call| add(call, set, $kind, entity),
            |ret| if ret == 0 { added_to_wait_set(set, $kind, entity) });)*
    };
}
wait_set_add!(
    Subscription rcl_wait_set_add_subscription
    GuardCondition rcl_wait_set_add_guard_condition
    Timer rcl_wait_set_add_timer
    Client rcl_wait_set_add_client
    Service rcl_wait_set_add_service);
hook!(rcl_wait(set, timeout) | call | call.waits(set));
