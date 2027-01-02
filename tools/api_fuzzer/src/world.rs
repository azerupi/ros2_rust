//! Runs a program against the real API.

use crate::{
    messages::{self, MessagePublisher, TypedMessage},
    parameters::{self, AnyParameter, ParameterClient},
    program::{Kind, Op, Program, Random, Script, KINDS},
    settings,
};
use rclrs::*;
use ros_env::example_interfaces::{
    self,
    action::Fibonacci,
    msg::String as Text,
    srv::{AddTwoInts, AddTwoInts_Request, AddTwoInts_Response},
};
use ros_env::rosgraph_msgs::msg::Clock as ClockMessage;
use std::{
    any::Any,
    collections::BTreeMap,
    io::Write,
    panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Barrier, Mutex,
    },
    thread,
    time::Duration,
};

type Anything = Box<dyn Any + Send>;

/// The entities of one kind.
struct Pool<T>(Mutex<Vec<T>>);

impl<T> Pool<T> {
    const fn new() -> Self {
        Self(Mutex::new(Vec::new()))
    }

    /// The lock is never held while the API is called or something is dropped.
    fn put(&self, entity: T) {
        let oldest = {
            let mut entities = self.0.lock().unwrap();
            entities.push(entity);
            (entities.len() > 8).then(|| entities.remove(0))
        };
        drop(oldest);
    }

    fn take(&self, index: u8) -> Option<T> {
        let mut entities = self.0.lock().unwrap();
        (!entities.is_empty()).then(|| {
            let index = index as usize % entities.len();
            entities.remove(index)
        })
    }

    fn get(&self, index: u8) -> Option<T>
    where
        T: Clone,
    {
        let entities = self.0.lock().unwrap();
        (!entities.is_empty()).then(|| entities[index as usize % entities.len()].clone())
    }
}

/// A goal on the side of the server.
enum Goal {
    Requested(RequestedGoal<Fibonacci>),
    Accepted(AcceptedGoal<Fibonacci>),
    Executing(ExecutingGoal<Fibonacci>),
    Cancelling(CancellingGoal<Fibonacci>),
}

/// The clock and the source that sets its time.
type RosClock = Arc<(Clock, ClockSource)>;

static EXECUTORS: Pool<Executor> = Pool::new();
static COMMANDS: Pool<Arc<ExecutorCommands>> = Pool::new();
static NODES: Pool<Node> = Pool::new();
static PUBLISHERS: Pool<Publisher<Text>> = Pool::new();
static SUBSCRIPTIONS: Pool<Subscription<Text>> = Pool::new();
static TIMERS: Pool<Timer> = Pool::new();
static WORKERS: Pool<Worker<usize>> = Pool::new();
static WORKER_SUBSCRIPTIONS: Pool<WorkerSubscription<Text, usize>> = Pool::new();
static WORKER_TIMERS: Pool<WorkerTimer<usize>> = Pool::new();
static WORKER_SERVICES: Pool<WorkerService<AddTwoInts, usize>> = Pool::new();
static LISTENERS: Pool<Arc<ActivityListener<usize>>> = Pool::new();
static SERVICES: Pool<Service<AddTwoInts>> = Pool::new();
static CLIENTS: Pool<Client<AddTwoInts>> = Pool::new();
static ACTION_SERVERS: Pool<ActionServer<Fibonacci>> = Pool::new();
static ACTION_CLIENTS: Pool<ActionClient<Fibonacci>> = Pool::new();
static RECEIVERS: Pool<ActionGoalReceiver<Fibonacci>> = Pool::new();
static GOALS: Pool<Goal> = Pool::new();
static REQUESTS: Pool<RequestedGoalClient<Fibonacci>> = Pool::new();
static PARAMETERS: Pool<MandatoryParameter<i64>> = Pool::new();
static CLOCKS: Pool<RosClock> = Pool::new();
static MESSAGES: Pool<TypedMessage> = Pool::new();
static MESSAGE_PUBLISHERS: Pool<MessagePublisher> = Pool::new();
static CONTEXTS: Pool<Context> = Pool::new();
static ANY_PARAMETERS: Pool<Arc<dyn AnyParameter>> = Pool::new();
static PARAMETER_CLIENTS: Pool<ParameterClient> = Pool::new();
/// Everything else that has to stay alive, such as promises and the entities of workers.
static HELD: Pool<Anything> = Pool::new();

/// Takes an entity out of its pool.
fn take(kind: Kind, index: u8) -> Option<Anything> {
    fn erase<T: Any + Send>(entity: Option<T>) -> Option<Anything> {
        entity.map(|entity| Box::new(entity) as Anything)
    }
    match kind {
        Kind::Executor => erase(EXECUTORS.take(index)),
        Kind::Commands => erase(COMMANDS.take(index)),
        Kind::Node => erase(NODES.take(index)),
        Kind::Publisher => erase(PUBLISHERS.take(index)),
        Kind::Subscription => erase(SUBSCRIPTIONS.take(index)),
        Kind::Timer => erase(TIMERS.take(index)),
        Kind::Worker => erase(WORKERS.take(index))
            .or_else(|| erase(WORKER_SUBSCRIPTIONS.take(index)))
            .or_else(|| erase(WORKER_TIMERS.take(index)))
            .or_else(|| erase(WORKER_SERVICES.take(index)))
            .or_else(|| erase(LISTENERS.take(index))),
        Kind::Service => erase(SERVICES.take(index)),
        Kind::Client => erase(CLIENTS.take(index)),
        Kind::ActionServer => erase(ACTION_SERVERS.take(index)),
        Kind::ActionClient => erase(ACTION_CLIENTS.take(index)),
        Kind::GoalReceiver => erase(RECEIVERS.take(index)),
        Kind::Goal => erase(GOALS.take(index)),
        Kind::GoalRequest => erase(REQUESTS.take(index)),
        Kind::Parameter => erase(PARAMETERS.take(index)),
        Kind::Clock => erase(CLOCKS.take(index)),
        Kind::Held => HELD.take(index),
        Kind::Message => erase(MESSAGES.take(index)),
        Kind::MessagePublisher => erase(MESSAGE_PUBLISHERS.take(index)),
        Kind::Context => erase(CONTEXTS.take(index)),
        Kind::AnyParameter => erase(ANY_PARAMETERS.take(index)),
        Kind::ParameterClient => erase(PARAMETER_CLIENTS.take(index)),
    }
}

/// A callback that runs a script.
struct Callback {
    ops: Vec<Op>,
    runs: AtomicUsize,
    /// Behind a mutex because callbacks have to be `Sync`.
    _owns: Mutex<Option<Anything>>,
}

impl Callback {
    fn new(script: &Script) -> Self {
        Self {
            ops: script.ops.clone(),
            runs: AtomicUsize::new(0),
            _owns: Mutex::new(script.owns.and_then(|(kind, index)| take(kind, index))),
        }
    }

    /// Runs the script, but only the first few times. Timers would repeat it forever.
    fn run(&self) {
        if self.runs.fetch_add(1, Ordering::Relaxed) < 3 {
            count("Callback", true);
            for op in &self.ops {
                run(op);
            }
        }
    }
}

/// Runs a program and then drops everything that is left.
pub fn run_program(program: &Program) {
    // Creating the first context from several threads is a known bug (issue #749).
    messages::WITHOUT_LOANS.store(
        program.leave.is_some() || program.exits_from_thread(),
        Ordering::Relaxed,
    );
    let context = Context::default();
    if program.exits_from_thread() {
        // Exiting from another thread while the first node is created is a known bug, because
        // the exit hook is not installed yet (BL 32).
        let executor = context.create_basic_executor();
        drop(executor.create_node("first"));
    }
    drop(context);

    let barrier = Arc::new(Barrier::new(program.threads.len()));
    let threads: Vec<_> = program
        .threads
        .iter()
        .cloned()
        .map(|ops| {
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                barrier.wait();
                for op in &ops {
                    // A panic inside rclrs is a finding. Continue, like an application that
                    // catches it would.
                    let _ = catch_unwind(AssertUnwindSafe(|| run(op)));
                }
            })
        })
        .collect();

    if let Some(ms) = program.leave {
        thread::sleep(Duration::from_millis(u64::from(ms)));
        count("Leave", true);
        print_statistics();
        return;
    }
    for thread in threads {
        thread.join().unwrap();
    }
    eprintln!("teardown");
    teardown(program);
    print_statistics();
}

/// This also tells the driver that the program reached its end.
fn print_statistics() {
    let mut lines = String::new();
    for (name, (tried, succeeded)) in &*STATISTICS.lock().unwrap() {
        lines += &format!("OPERATION {name} {tried} {succeeded}\n");
    }
    // In one write, because other threads can still print.
    let _ = std::io::stderr().write_all(lines.as_bytes());
}

fn teardown(program: &Program) {
    let random = &mut Random::new(program.teardown);
    // Dropping can run callbacks that create more entities, so look again a few times.
    for _ in 0..5 {
        let mut left: Vec<Anything> = Vec::new();
        for kind in KINDS {
            while let Some(entity) = take(kind, 0) {
                left.insert(random.below(left.len() as u64 + 1) as usize, entity);
            }
        }
        if left.is_empty() {
            break;
        }

        let half = if program.parallel_teardown {
            left.len() / 2
        } else {
            0
        };
        let other = left.split_off(half);
        thread::scope(|scope| {
            for entities in [left, other] {
                scope.spawn(move || {
                    for entity in entities {
                        let _ = catch_unwind(AssertUnwindSafe(|| drop(entity)));
                    }
                });
            }
        });
    }
}

/// How often each operation was tried, and how often it found an entity and succeeded.
static STATISTICS: Mutex<BTreeMap<String, (usize, usize)>> = Mutex::new(BTreeMap::new());

fn count(name: &str, succeeded: bool) {
    let mut statistics = STATISTICS.lock().unwrap();
    let entry = statistics.entry(name.to_owned()).or_default();
    entry.0 += 1;
    entry.1 += usize::from(succeeded);
}

/// Runs one operation and counts it.
fn run(op: &Op) {
    let text = format!("{op:?}");
    let name = text.split([' ', '{']).next().unwrap();
    if matches!(op, Op::Panic) {
        count(name, true);
    }
    let succeeded = execute(op).is_some();
    count(name, succeeded);
}

/// Errors are fine, rclrs is allowed to refuse.
fn execute(op: &Op) -> Option<()> {
    static BUDGET: AtomicUsize = AtomicUsize::new(0);
    if BUDGET.fetch_add(1, Ordering::Relaxed) > 2000 {
        return None;
    }

    match op {
        Op::NewExecutor => {
            let executor = Context::default().create_basic_executor();
            COMMANDS.put(Arc::clone(executor.commands()));
            EXECUTORS.put(executor);
        }
        Op::Spin { executor, ms } => {
            let timeout = Duration::from_millis(u64::from(*ms));
            spin(*executor, SpinOptions::new().timeout(timeout))?;
        }
        Op::Halt { commands } => COMMANDS.get(*commands)?.halt_spinning(),
        Op::NewNode { commands, name } => {
            let node = COMMANDS
                .get(*commands)?
                .create_node(&format!("fuzz_{name}"));
            NODES.put(node.ok()?);
        }
        Op::Drop { kind, index } => drop(take(*kind, *index)?),
        Op::Sleep { us } => thread::sleep(Duration::from_micros(u64::from(*us))),

        Op::NewPublisher { node, topic } => {
            let publisher = NODES.get(*node)?.create_publisher(&topic_name(*topic));
            PUBLISHERS.put(publisher.ok()?);
        }
        Op::Publish { publisher } => {
            let text = Text {
                data: "fuzz".to_owned(),
            };
            PUBLISHERS.get(*publisher)?.publish(text).ok()?;
        }
        Op::NewSubscription {
            node,
            topic,
            flavor,
            script,
        } => {
            let node = NODES.get(*node)?;
            let topic = topic_name(*topic);
            let callback = Arc::new(Callback::new(script));
            let subscription = match flavor {
                0 => node.create_subscription(&topic, move |_: Text| callback.run()),
                1 => node.create_subscription(&topic, move |_: ReadOnlyLoanedMessage<Text>| {
                    callback.run()
                }),
                2 => {
                    node.create_subscription(&topic, move |_: Text, _: MessageInfo| callback.run())
                }
                _ => node.create_async_subscription(&topic, move |_: Text| {
                    let callback = Arc::clone(&callback);
                    async move { callback.run() }
                }),
            };
            SUBSCRIPTIONS.put(subscription.ok()?);
        }
        Op::SetSubscription {
            subscription,
            flavor,
            script,
        } => {
            let subscription = SUBSCRIPTIONS.get(*subscription)?;
            let callback = Arc::new(Callback::new(script));
            if flavor % 2 == 0 {
                subscription.set_callback(move |_: Text| callback.run());
            } else {
                subscription.set_async_callback(move |_: Text| {
                    let callback = Arc::clone(&callback);
                    async move { callback.run() }
                });
            }
        }

        Op::NewTimer {
            node,
            flavor,
            us,
            clock,
            script,
        } => {
            let node = NODES.get(*node)?;
            let period = Duration::from_micros(u64::from(*us));
            let clock = match clock {
                Some(clock) => CLOCKS.get(*clock)?.0.clone(),
                None => Clock::steady(),
            };
            let options = period.clock(&clock);
            let callback = Callback::new(script);
            let timer = match flavor {
                0 | 1 => node.create_timer_repeating(options, move || callback.run()),
                2 => node.create_timer_oneshot(options, move || callback.run()),
                _ => node.create_timer_inert(options),
            };
            TIMERS.put(timer.ok()?);
        }
        Op::SetTimer {
            timer,
            flavor,
            script,
        } => {
            let timer = TIMERS.get(*timer)?;
            let callback = Callback::new(script);
            drop(match flavor {
                0 | 1 => timer.set_repeating(move || callback.run()),
                2 => timer.set_oneshot(move || callback.run()),
                _ => timer.set_inert(),
            });
        }
        Op::CancelTimer { timer } => TIMERS.get(*timer)?.cancel().ok()?,
        Op::ResetTimer { timer } => TIMERS.get(*timer)?.reset().ok()?,
        Op::QueryTimer { timer } => {
            let timer = TIMERS.get(*timer)?;
            let _ = (
                timer.is_ready(),
                timer.is_canceled(),
                timer.time_until_next_call(),
            );
        }

        Op::NewWorker { node } => WORKERS.put(NODES.get(*node)?.create_worker(0usize)),
        Op::WorkerTimer { worker, us, script } => {
            let callback = Callback::new(script);
            let period = Duration::from_micros(u64::from(*us));
            let timer = WORKERS
                .get(*worker)?
                .create_timer_repeating(period, move |_: &mut usize| callback.run());
            WORKER_TIMERS.put(timer.ok()?);
        }
        Op::WorkerSubscription {
            worker,
            topic,
            script,
        } => {
            let callback = Callback::new(script);
            let subscription = WORKERS
                .get(*worker)?
                .create_subscription(&topic_name(*topic), move |_: &mut usize, _: Text| {
                    callback.run()
                });
            WORKER_SUBSCRIPTIONS.put(subscription.ok()?);
        }
        Op::WorkerRun { worker, script } => {
            let callback = Callback::new(script);
            HELD.put(Box::new(WORKERS.get(*worker)?.run(move |_| callback.run())));
        }
        Op::WorkerListen { worker, script } => {
            let callback = Callback::new(script);
            LISTENERS.put(Arc::new(
                WORKERS.get(*worker)?.listen(move |_| callback.run()),
            ));
        }

        Op::NewService {
            node,
            topic,
            flavor,
            script,
        } => {
            let node = NODES.get(*node)?;
            let name = format!("fuzz_service_{topic}");
            let callback = Arc::new(Callback::new(script));
            let service = if flavor % 2 == 0 {
                node.create_service(&name, move |request| respond(&callback, request))
            } else {
                node.create_async_service(&name, move |request| {
                    let callback = Arc::clone(&callback);
                    async move { respond(&callback, request) }
                })
            };
            SERVICES.put(service.ok()?);
        }
        Op::SetService {
            service,
            flavor,
            script,
        } => {
            let service = SERVICES.get(*service)?;
            let callback = Arc::new(Callback::new(script));
            if flavor % 2 == 0 {
                service.set_callback(move |request| respond(&callback, request));
            } else {
                service.set_async_callback(move |request| {
                    let callback = Arc::clone(&callback);
                    async move { respond(&callback, request) }
                });
            }
        }
        Op::NewClient { node, topic } => {
            let client = NODES
                .get(*node)?
                .create_client(&format!("fuzz_service_{topic}"));
            CLIENTS.put(client.ok()?);
        }
        Op::Call { client, script } => {
            let callback = Callback::new(script);
            let promise = CLIENTS.get(*client)?.call_then(
                AddTwoInts_Request { a: 1, b: 2 },
                move |_: AddTwoInts_Response| callback.run(),
            );
            HELD.put(Box::new(promise.ok()?));
        }
        Op::WaitForService { client } => {
            HELD.put(Box::new(CLIENTS.get(*client)?.notify_on_service_ready()));
        }

        Op::NewActionServer {
            node,
            topic,
            behavior,
            script,
        } => {
            let server = NODES
                .get(*node)?
                .create_action_server(&action_name(*topic), goal_callback(*behavior, script));
            ACTION_SERVERS.put(server.ok()?);
        }
        Op::SetActionServer {
            server,
            behavior,
            script,
        } => {
            ACTION_SERVERS
                .get(*server)?
                .set_callback(goal_callback(*behavior, script));
        }
        Op::NewGoalReceiver { node, topic } => {
            let receiver = NODES.get(*node)?.create_goal_receiver(&action_name(*topic));
            RECEIVERS.put(receiver.ok()?);
        }
        Op::ReceiveGoal { receiver } => {
            let mut receiver = RECEIVERS.take(*receiver)?;
            let goal = receiver.try_recv().ok();
            RECEIVERS.put(receiver);
            GOALS.put(Goal::Requested(goal?));
        }
        Op::ReceiverIntoServer {
            receiver,
            behavior,
            script,
        } => {
            let receiver = RECEIVERS.take(*receiver)?;
            ACTION_SERVERS.put(receiver.into_action_server(goal_callback(*behavior, script)));
        }
        Op::GoalStep { goal, step } => GOALS.put(goal_step(GOALS.take(*goal)?, *step)?),
        Op::NewActionClient { node, topic } => {
            let client = NODES.get(*node)?.create_action_client(&action_name(*topic));
            ACTION_CLIENTS.put(client.ok()?);
        }
        Op::RequestGoal { client } => {
            let client = ACTION_CLIENTS.get(*client)?;
            REQUESTS.put(client.try_request_goal(Default::default()).ok()?);
        }
        Op::CancelGoal { client, request } => {
            let client = ACTION_CLIENTS.get(*client)?;
            let request = REQUESTS.take(*request)?;
            let id = *request.goal_id();
            REQUESTS.put(request);
            HELD.put(Box::new(client.try_cancel_goal(id).ok()?));
            HELD.put(Box::new(client.try_receive_result(id).ok()?));
        }
        Op::CancelAllGoals { client } => {
            HELD.put(Box::new(
                ACTION_CLIENTS.get(*client)?.try_cancel_all_goals().ok()?,
            ));
        }

        Op::DeclareParameter { node, name } => {
            let node = NODES.get(*node)?;
            let parameter = node.declare_parameter(format!("fuzz_{name}")).default(1);
            PARAMETERS.put(parameter.mandatory().ok()?);
        }
        Op::SetParameter { parameter } => {
            let parameter = PARAMETERS.take(*parameter)?;
            let _ = parameter.set(parameter.get().wrapping_add(1));
            PARAMETERS.put(parameter);
        }
        Op::QueryGraph { node } => {
            let node = NODES.get(*node)?;
            let _ = node.get_topic_names_and_types();
            let _ = node.get_node_names();
            let _ = node.count_publishers(&topic_name(0));
        }
        Op::WaitForGraphChange { node } => {
            HELD.put(Box::new(NODES.get(*node)?.notify_on_graph_change(|| false)));
        }
        Op::Log { node } => {
            let node = NODES.get(*node)?;
            log_info!(node.logger(), "fuzz");
        }
        Op::Run { commands, script } => {
            let callback = Callback::new(script);
            HELD.put(Box::new(
                COMMANDS.get(*commands)?.run(async move { callback.run() }),
            ));
        }

        Op::NewClock => CLOCKS.put(Arc::new(Clock::with_source())),
        Op::SetTime { clock, ms } => {
            CLOCKS
                .get(*clock)?
                .1
                .set_ros_time_override(i64::from(*ms) * 1_000_000);
        }
        Op::SetLevel { name } => {
            Logger::new(format!("fuzz.{name}"))
                .ok()?
                .set_level(LogSeverity::Info)
                .ok()?;
        }
        Op::Panic => panic!("requested by the program"),

        Op::SetWorkerSubscription {
            subscription,
            script,
        } => {
            let callback = Callback::new(script);
            WORKER_SUBSCRIPTIONS
                .get(*subscription)?
                .set_worker_callback(move |_: &mut usize, _: Text| callback.run());
        }
        Op::SetWorkerTimer { timer, script } => {
            let callback = Callback::new(script);
            WORKER_TIMERS
                .get(*timer)?
                .set_worker_repeating(move |_: &mut usize| callback.run());
        }
        Op::WorkerService {
            worker,
            topic,
            script,
        } => {
            let callback = Callback::new(script);
            let service = WORKERS.get(*worker)?.create_service(
                &format!("fuzz_service_{topic}"),
                move |_: &mut usize, request: AddTwoInts_Request| respond(&callback, request),
            );
            WORKER_SERVICES.put(service.ok()?);
        }
        Op::SetWorkerService { service, script } => {
            let callback = Callback::new(script);
            WORKER_SERVICES.get(*service)?.set_worker_callback(
                move |_: &mut usize, request: AddTwoInts_Request| respond(&callback, request),
            );
        }
        Op::SetListener { listener, script } => {
            let callback = Callback::new(script);
            LISTENERS
                .get(*listener)?
                .set_callback(move |_| callback.run());
        }
        Op::DynamicSubscription {
            node,
            topic,
            script,
        } => {
            let callback = Callback::new(script);
            let subscription = NODES.get(*node)?.create_dynamic_subscription(
                text_type()?,
                &topic_name(*topic),
                move |message: DynamicMessage, _: MessageInfo| {
                    // Kept for longer than the subscription.
                    HELD.put(Box::new(message));
                    callback.run();
                },
            );
            HELD.put(Box::new(subscription.ok()?));
        }
        Op::DynamicPublish { node, topic } => {
            let publisher = NODES
                .get(*node)?
                .create_dynamic_publisher(text_type()?, &topic_name(*topic))
                .ok()?;
            publisher
                .publish(DynamicMessage::new(text_type()?).ok()?)
                .ok()?;
            HELD.put(Box::new(publisher));
        }
        Op::PublishLoaned { node } => {
            // Fast DDS crashes if the process ends before the message is published.
            if messages::WITHOUT_LOANS.load(Ordering::Relaxed) {
                return None;
            }

            // Strings cannot be loaned, so this needs its own type.
            let publisher = NODES
                .get(*node)?
                .create_publisher::<example_interfaces::msg::rmw::Int64>("fuzz_loan")
                .ok()?;
            let message = publisher.borrow_loaned_message().ok()?;
            message.publish().ok()?;
        }
        Op::WatchGoal { client, request } => {
            let client = ACTION_CLIENTS.get(*client)?;
            let request = REQUESTS.take(*request)?;
            let id = *request.goal_id();
            REQUESTS.put(request);
            HELD.put(Box::new(client.receive_feedback(id)));
            HELD.put(Box::new(client.watch_status(id)));
            HELD.put(Box::new(client.receive_status(id)));
        }
        Op::SpinAsync { executor, ms } => {
            let executor = EXECUTORS.take(*executor)?;
            let timeout = Duration::from_millis(u64::from(*ms));
            let spinning = executor.spin_async(SpinOptions::new().timeout(timeout));
            EXECUTORS.put(futures::executor::block_on(spinning).0);
        }
        Op::SpinOnce { executor } => {
            let timeout = Duration::from_millis(5);
            spin(*executor, SpinOptions::spin_once().timeout(timeout))?;
        }
        Op::SpinUntilReady { executor, client } => {
            let ready = CLIENTS.get(*client)?.notify_on_service_ready();
            spin(
                *executor,
                SpinOptions::new()
                    .until_promise_resolved(ready)
                    .timeout(Duration::from_millis(20)),
            )?;
        }

        Op::Exit => {
            count("Exit", true);
            print_statistics();
            std::process::exit(0);
        }

        Op::NewMessage { index } => MESSAGES.put(TypedMessage::new(*index)?),
        Op::ReadMessage { message } => {
            let message = MESSAGES.take(*message)?;
            message.read();
            MESSAGES.put(message);
        }
        Op::ChangeMessage { message, seed } => {
            let mut message = MESSAGES.take(*message)?;
            message.change(&mut Random::new(u64::from(*seed)));
            MESSAGES.put(message);
        }
        Op::SwapMessages {
            messages,
            seed,
            elements,
        } => {
            let mut left = MESSAGES.take(messages.0)?;
            let Some(mut right) = MESSAGES.take(messages.1) else {
                MESSAGES.put(left);
                return None;
            };
            left.swap(&mut right, &mut Random::new(u64::from(*seed)), *elements);
            MESSAGES.put(left);
            MESSAGES.put(right);
        }
        Op::ConvertMessage { message } => MESSAGES.put(MESSAGES.take(*message)?.convert()?),
        Op::UnloadMessages { index } => messages::unload(*index),
        Op::NewMessagePublisher {
            node,
            index,
            flavor,
        } => {
            let node = NODES.get(*node)?;
            MESSAGE_PUBLISHERS.put(MessagePublisher::new(&node, *index, *flavor)?);
        }
        Op::PublishMessage { publisher, message } => {
            let publisher = MESSAGE_PUBLISHERS.get(*publisher)?;
            let message = match MESSAGES.take(*message) {
                Some(message) if message.index == publisher.index => message,
                Some(message) => {
                    MESSAGES.put(message);
                    TypedMessage::new(publisher.index)?
                }
                None => TypedMessage::new(publisher.index)?,
            };
            publisher.publish(message.message)?;
        }
        Op::NewMessageSubscription {
            node,
            index,
            flavor,
            script,
        } => {
            let node = NODES.get(*node)?;
            let callback = Callback::new(script);
            let receive = move |message: Option<TypedMessage>| {
                count("ReceiveMessage", true);
                if let Some(message) = message {
                    MESSAGES.put(message);
                }
                callback.run();
            };
            let subscription =
                messages::subscribe(&node, WORKERS.get(0), *index, *flavor, receive, |message| {
                    HELD.put(message)
                })?;
            HELD.put(subscription);
        }

        Op::NewContext { domain, arguments } => {
            let domain = match domain {
                0 => None,
                1 => Some(other_domain()),
                _ => Some(100_000),
            };
            let options = InitOptions::new().with_domain_id(domain);
            CONTEXTS.put(Context::new(arguments.iter().cloned(), options).ok()?);
        }
        Op::NewContextExecutor { context } => {
            let executor = CONTEXTS.get(*context)?.create_basic_executor();
            COMMANDS.put(Arc::clone(executor.commands()));
            EXECUTORS.put(executor);
        }
        Op::QueryContext { context } => {
            let context = CONTEXTS.get(*context)?;
            let _ = (context.ok(), context.domain_id());
        }
        Op::NewNodeWith {
            commands,
            name,
            arguments,
            options,
        } => {
            let is_set = |bit: u8| options & (1 << bit) != 0;
            let name = format!("fuzz_{name}");
            let mut node = name
                .as_str()
                .arguments(arguments)
                .use_global_arguments(is_set(0))
                .enable_rosout(is_set(1))
                .start_parameter_services(is_set(2))
                .enable_logger_service(is_set(3));
            if is_set(4) {
                node = node.namespace("/fuzz");
            }
            if is_set(5) {
                node = node.clock_qos(settings::qos(&mut Random::new(u64::from(*options))));
            }
            NODES.put(COMMANDS.get(*commands)?.create_node(node).ok()?);
        }
        Op::NewWithQos {
            node,
            topic,
            what,
            seed,
            script,
        } => new_with_qos(
            &NODES.get(*node)?,
            *topic,
            *what,
            &mut Random::new(u64::from(*seed)),
            script,
        )?,

        Op::DeclareAny {
            node,
            name,
            index,
            seed,
            script,
        } => {
            let parameter = parameters::declare(
                &NODES.get(*node)?,
                parameters::name(*name),
                *index,
                &mut Random::new(u64::from(*seed)),
                shared_callback(script),
            );
            ANY_PARAMETERS.put(parameter?);
        }
        Op::ReadAny { parameter } => ANY_PARAMETERS.get(*parameter)?.read(),
        Op::ChangeAny { parameter, seed } => {
            let random = &mut Random::new(u64::from(*seed));
            ANY_PARAMETERS.get(*parameter)?.change(random)?;
        }
        Op::ListenAny { parameter, script } => {
            let parameter = ANY_PARAMETERS.get(*parameter)?;
            parameter.listen(shared_callback(script))?;
        }
        Op::WatchAny {
            commands,
            parameter,
            script,
        } => {
            let commands = COMMANDS.get(*commands)?;
            let parameter = ANY_PARAMETERS.get(*parameter)?;
            let watching = parameter.watch(shared_callback(script))?;
            HELD.put(Box::new(commands.run(watching)));
        }
        Op::UseUndeclared { node, name, seed } => parameters::use_undeclared(
            &NODES.get(*node)?,
            parameters::name(*name),
            &mut Random::new(u64::from(*seed)),
        )?,
        Op::NewParameterClient { node, target } => {
            let client = ParameterClient::new(&NODES.get(*node)?, &format!("fuzz_{target}"));
            PARAMETER_CLIENTS.put(client?);
        }
        Op::CallParameters {
            client,
            request,
            seed,
            script,
        } => {
            let client = PARAMETER_CLIENTS.get(*client)?;
            let callback = Callback::new(script);
            let receive = move || {
                count("ReceiveParameters", true);
                callback.run();
            };
            HELD.put(client.call(*request, &mut Random::new(u64::from(*seed)), receive)?);
        }

        Op::NodeClockTimer { node, us, script } => {
            let callback = Callback::new(script);
            let period = Duration::from_micros(u64::from(*us)).node_time();
            let timer = NODES
                .get(*node)?
                .create_timer_repeating(period, move || callback.run());
            TIMERS.put(timer.ok()?);
        }
        Op::PublishClock { node, ms } => {
            let publisher = NODES
                .get(*node)?
                .create_publisher::<ClockMessage>("/clock")
                .ok()?;
            let mut message = ClockMessage::default();
            message.clock.nanosec = u32::from(*ms) * 1_000_000;
            publisher.publish(message).ok()?;
            HELD.put(Box::new(publisher));
        }
    }
    Some(())
}

/// A domain that no other job uses.
fn other_domain() -> usize {
    let domain = std::env::var("ROS_DOMAIN_ID").map_or(0, |domain| domain.parse().unwrap());
    (domain + 50) % 200
}

fn shared_callback(script: &Script) -> parameters::Callback {
    let callback = Callback::new(script);
    Arc::new(move || callback.run())
}

/// Creates one of the entities that have a quality of service.
fn new_with_qos(
    node: &Node,
    topic: u8,
    what: u8,
    random: &mut Random,
    script: &Script,
) -> Option<()> {
    let callback = Arc::new(Callback::new(script));
    let (topic, action) = (topic_name(topic), action_name(topic));
    let service = format!("fuzz_service_{}", random.below(2));
    let qos = settings::qos(random);
    match what {
        0 | 1 => PUBLISHERS.put(node.create_publisher(topic.as_str().qos(qos)).ok()?),
        2 | 3 => {
            let options = topic.as_str().qos(qos);
            let receive = move |_: Text| {
                count("ReceiveWithQos", true);
                callback.run();
            };
            SUBSCRIPTIONS.put(node.create_subscription(options, receive).ok()?);
        }
        4 => {
            let receive = move |_: &mut usize, _: Text| callback.run();
            let subscription = WORKERS
                .get(0)?
                .create_subscription(topic.as_str().qos(qos), receive);
            WORKER_SUBSCRIPTIONS.put(subscription.ok()?);
        }
        5 => {
            let options = service.as_str().qos(qos);
            let respond = move |request| respond(&callback, request);
            SERVICES.put(node.create_service(options, respond).ok()?);
        }
        6 => CLIENTS.put(node.create_client(service.as_str().qos(qos)).ok()?),
        7 | 8 => {
            let mut options = ActionServerOptions::new(&action);
            options.goal_service_qos = qos;
            options.result_service_qos = settings::qos(random);
            options.cancel_service_qos = settings::qos(random);
            options.feedback_topic_qos = settings::qos(random);
            options.status_topic_qos = settings::qos(random);
            options.goal_expiration_timeout = settings::expiration(random);
            if what == 7 {
                let receive = goal_callback(random.below(6) as u8, script);
                ACTION_SERVERS.put(node.create_action_server(options, receive).ok()?);
            } else {
                RECEIVERS.put(node.create_goal_receiver(options).ok()?);
            }
        }
        _ => {
            let mut options = ActionClientOptions::new(&action);
            options.goal_service_qos = qos;
            options.result_service_qos = settings::qos(random);
            options.cancel_service_qos = settings::qos(random);
            options.feedback_topic_qos = settings::qos(random);
            options.status_topic_qos = settings::qos(random);
            ACTION_CLIENTS.put(node.create_action_client(options).ok()?);
        }
    }
    Some(())
}

/// Spins an executor and puts it back, also when a callback panics, because an application can
/// catch the panic and spin again.
fn spin(executor: u8, options: SpinOptions) -> Option<()> {
    let mut executor = EXECUTORS.take(executor)?;
    let result = catch_unwind(AssertUnwindSafe(|| executor.spin(options)));
    EXECUTORS.put(executor);
    if let Err(panic) = result {
        resume_unwind(panic);
    }

    Some(())
}

fn topic_name(topic: u8) -> String {
    format!("fuzz_topic_{topic}")
}

fn text_type() -> Option<MessageTypeName> {
    "example_interfaces/msg/String".try_into().ok()
}

fn action_name(topic: u8) -> String {
    format!("fuzz_action_{topic}")
}

fn respond(callback: &Callback, request: AddTwoInts_Request) -> AddTwoInts_Response {
    callback.run();
    AddTwoInts_Response {
        sum: request.a + request.b,
    }
}

/// The callback of an action server.
fn goal_callback(
    behavior: u8,
    script: &Script,
) -> impl FnMut(RequestedGoal<Fibonacci>) -> futures::future::BoxFuture<'static, TerminatedGoal>
       + Send
       + Sync {
    let callback = Arc::new(Callback::new(script));
    move |goal| {
        // In the callback itself, which still holds the locks of the server.
        callback.run();
        let callback = Arc::clone(&callback);
        Box::pin(async move {
            if behavior == 0 {
                return goal.reject();
            }
            let accepted = goal.accept();
            callback.run();
            match behavior {
                1 => accepted.execute().succeeded_with(Default::default()),
                2 => accepted.execute().aborted_with(Default::default()),
                3 => accepted
                    .begin_cancelling()
                    .cancelled_with(Default::default()),
                4 => {
                    // Waits until it is canceled, or until the executor is dropped.
                    let executing = accepted.execute();
                    let _ = executing
                        .unless_cancel_requested(std::future::pending::<()>())
                        .await;
                    callback.run();
                    executing
                        .begin_cancelling()
                        .cancelled_with(Default::default())
                }
                _ => {
                    let _goal = accepted;
                    std::future::pending().await
                }
            }
        })
    }
}

/// Moves a goal to its next state. Returns nothing when the goal is finished.
fn goal_step(goal: Goal, step: u8) -> Option<Goal> {
    let result = Default::default;
    Some(match (goal, step) {
        (Goal::Requested(goal), 0) => {
            let _ = goal.reject();
            return None;
        }
        (Goal::Requested(goal), _) => Goal::Accepted(goal.try_accept().ok()?),

        (Goal::Accepted(goal), 0) => {
            goal.publish_feedback(Default::default());
            Goal::Accepted(goal)
        }
        (Goal::Accepted(goal), 1) => {
            goal.reject_cancellation();
            Goal::Accepted(goal)
        }
        (Goal::Accepted(goal), 2) => Goal::Cancelling(goal.begin_cancelling()),
        (Goal::Accepted(goal), 3) => match goal.begin() {
            BeginAcceptedGoal::Execute(goal) => Goal::Executing(goal),
            BeginAcceptedGoal::Cancel(goal) => Goal::Cancelling(goal),
        },
        (Goal::Accepted(goal), _) => Goal::Executing(goal.execute()),

        (Goal::Executing(goal), 0) => {
            goal.publish_feedback(Default::default());
            Goal::Executing(goal)
        }
        (Goal::Executing(goal), 1) => {
            // Outlives the goal.
            HELD.put(Box::new(goal.feedback_publisher()));
            Goal::Executing(goal)
        }
        (Goal::Executing(goal), 2) => Goal::Cancelling(goal.begin_cancelling()),
        (Goal::Executing(goal), 3) => {
            let _ = goal.aborted_with(result());
            return None;
        }
        (Goal::Executing(goal), _) => {
            let _ = goal.succeeded_with(result());
            return None;
        }

        (Goal::Cancelling(goal), 0) => {
            goal.publish_feedback(Default::default());
            Goal::Cancelling(goal)
        }
        (Goal::Cancelling(goal), 1) => {
            let _ = goal.aborted_with(Default::default());
            return None;
        }
        (Goal::Cancelling(goal), _) => {
            let _ = goal.cancelled_with(Default::default());
            return None;
        }
    })
}
