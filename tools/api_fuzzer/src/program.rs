//! The random programs, and how to generate and shorten them.

use crate::messages::TYPES;
use serde::{Deserialize, Serialize};

/// A whole program. Its first thread starts together with the others.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Program {
    pub threads: Vec<Vec<Op>>,
    /// Decides the order in which everything that is left gets dropped.
    pub teardown: u64,
    /// Drop what is left on two threads instead of one.
    pub parallel_teardown: bool,
    /// Chance in percent that the checker delays a call, and the longest delay in microseconds.
    #[serde(default = "default_delay")]
    pub delay: (u8, u16),
    /// Return from `main` after this many milliseconds, while the threads still run.
    #[serde(default)]
    pub leave: Option<u16>,
}

fn default_delay() -> (u8, u16) {
    (5, 1000)
}

/// What a callback does.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Script {
    pub ops: Vec<Op>,
    /// An entity that the callback owns, so it is dropped together with the callback.
    pub owns: Option<(Kind, u8)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kind {
    Executor,
    Commands,
    Node,
    Publisher,
    Subscription,
    Timer,
    Worker,
    Service,
    Client,
    ActionServer,
    ActionClient,
    GoalReceiver,
    Goal,
    GoalRequest,
    Parameter,
    Clock,
    Held,
    Message,
    MessagePublisher,
}

pub const KINDS: [Kind; 19] = {
    use Kind::*;
    [
        Executor,
        Commands,
        Node,
        Publisher,
        Subscription,
        Timer,
        Worker,
        Service,
        Client,
        ActionServer,
        ActionClient,
        GoalReceiver,
        Goal,
        GoalRequest,
        Parameter,
        Clock,
        Held,
        Message,
        MessagePublisher,
    ]
};

/// One step. The numbers select an entity, modulo how many exist at that time. Steps without
/// a matching entity do nothing, so removing steps always gives a valid program.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Op {
    NewExecutor,
    Spin {
        executor: u8,
        ms: u8,
    },
    Halt {
        commands: u8,
    },
    NewNode {
        commands: u8,
        name: u8,
    },
    Drop {
        kind: Kind,
        index: u8,
    },
    Sleep {
        us: u16,
    },

    NewPublisher {
        node: u8,
        topic: u8,
    },
    Publish {
        publisher: u8,
    },
    NewSubscription {
        node: u8,
        topic: u8,
        flavor: u8,
        script: Script,
    },
    SetSubscription {
        subscription: u8,
        flavor: u8,
        script: Script,
    },

    NewTimer {
        node: u8,
        flavor: u8,
        us: u16,
        clock: Option<u8>,
        script: Script,
    },
    SetTimer {
        timer: u8,
        flavor: u8,
        script: Script,
    },
    CancelTimer {
        timer: u8,
    },
    ResetTimer {
        timer: u8,
    },
    QueryTimer {
        timer: u8,
    },

    NewWorker {
        node: u8,
    },
    WorkerTimer {
        worker: u8,
        us: u16,
        script: Script,
    },
    WorkerSubscription {
        worker: u8,
        topic: u8,
        script: Script,
    },
    WorkerRun {
        worker: u8,
        script: Script,
    },
    WorkerListen {
        worker: u8,
        script: Script,
    },

    NewService {
        node: u8,
        topic: u8,
        flavor: u8,
        script: Script,
    },
    SetService {
        service: u8,
        flavor: u8,
        script: Script,
    },
    NewClient {
        node: u8,
        topic: u8,
    },
    Call {
        client: u8,
        script: Script,
    },
    WaitForService {
        client: u8,
    },

    NewActionServer {
        node: u8,
        topic: u8,
        behavior: u8,
        script: Script,
    },
    SetActionServer {
        server: u8,
        behavior: u8,
        script: Script,
    },
    NewGoalReceiver {
        node: u8,
        topic: u8,
    },
    ReceiveGoal {
        receiver: u8,
    },
    ReceiverIntoServer {
        receiver: u8,
        behavior: u8,
        script: Script,
    },
    GoalStep {
        goal: u8,
        step: u8,
    },
    NewActionClient {
        node: u8,
        topic: u8,
    },
    RequestGoal {
        client: u8,
    },
    CancelGoal {
        client: u8,
        request: u8,
    },
    CancelAllGoals {
        client: u8,
    },

    DeclareParameter {
        node: u8,
        name: u8,
    },
    SetParameter {
        parameter: u8,
    },
    QueryGraph {
        node: u8,
    },
    WaitForGraphChange {
        node: u8,
    },
    Log {
        node: u8,
    },
    Run {
        commands: u8,
        script: Script,
    },

    NewClock,
    SetTime {
        clock: u8,
        ms: u16,
    },
    SetLevel {
        name: u8,
    },
    Panic,

    SetWorkerSubscription {
        subscription: u8,
        script: Script,
    },
    SetWorkerTimer {
        timer: u8,
        script: Script,
    },
    WorkerService {
        worker: u8,
        topic: u8,
        script: Script,
    },
    SetWorkerService {
        service: u8,
        script: Script,
    },
    SetListener {
        listener: u8,
        script: Script,
    },
    DynamicSubscription {
        node: u8,
        topic: u8,
        script: Script,
    },
    DynamicPublish {
        node: u8,
        topic: u8,
    },
    PublishLoaned {
        node: u8,
    },
    WatchGoal {
        client: u8,
        request: u8,
    },
    SpinAsync {
        executor: u8,
        ms: u8,
    },
    SpinOnce {
        executor: u8,
    },
    SpinUntilReady {
        executor: u8,
        client: u8,
    },

    /// Ends the process, while other threads still run.
    Exit,

    // The types are indices into `messages::TYPES`, and the seeds select what happens to
    // the fields.
    NewMessage {
        index: u8,
    },
    ReadMessage {
        message: u8,
    },
    ChangeMessage {
        message: u8,
        seed: u32,
    },
    SwapMessages {
        messages: (u8, u8),
        seed: u32,
        /// Also swap the elements of sequences that `rclrs` only has proxies for.
        elements: bool,
    },
    ConvertMessage {
        message: u8,
    },
    UnloadMessages {
        index: u8,
    },
    NewMessagePublisher {
        node: u8,
        index: u8,
        flavor: u8,
    },
    PublishMessage {
        publisher: u8,
        message: u8,
    },
    NewMessageSubscription {
        node: u8,
        index: u8,
        flavor: u8,
        script: Script,
    },
}

/// Operations that can be turned off, because their bugs would hide others.
#[derive(Clone, Copy, Debug, Default)]
pub struct Features {
    pub clock: bool,
    pub level: bool,
    pub panic: bool,
    pub exit: bool,
    pub elements: bool,
}

/// A small xorshift generator. The same seed always gives the same program.
pub struct Random {
    state: u64,
    /// How likely each choice in `op` is.
    weights: Vec<u64>,
    /// The message types of this program. Only two, so that publishers find subscriptions.
    types: [u8; 2],
}

/// The number of choices in `Random::op`.
const CHOICES: usize = 85;

impl Random {
    pub fn new(seed: u64) -> Self {
        Self {
            state: seed.wrapping_add(1).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1,
            weights: vec![1; CHOICES],
            types: [0; 2],
        }
    }

    /// Gives every program its own mix of operations. Programs that do a few things often
    /// find more than programs that do a little of everything.
    fn choose_weights(&mut self, features: Features) {
        for choice in 0..CHOICES {
            self.weights[choice] = [0, 0, 1, 2, 6][self.below(5) as usize];
        }
        // Nothing happens without spinning.
        self.weights[1] = 6;
        for (choice, enabled) in [
            (57, features.clock),
            (58, features.clock),
            (59, features.level),
            (60, features.panic),
        ] {
            self.weights[choice] = if enabled { 4 } else { 0 };
        }
        for index in 0..2 {
            self.types[index] = self.below(TYPES.len() as u64) as u8;
        }
    }

    fn choice(&mut self) -> usize {
        let mut position = self.below(self.weights.iter().sum());
        self.weights
            .iter()
            .position(|weight| {
                let is_here = position < *weight;
                position = position.saturating_sub(*weight);
                is_here
            })
            .unwrap()
    }

    pub fn below(&mut self, limit: u64) -> u64 {
        self.state ^= self.state << 13;
        self.state ^= self.state >> 7;
        self.state ^= self.state << 17;
        (self.state >> 16) % limit
    }

    fn index(&mut self) -> u8 {
        self.below(6) as u8
    }

    fn topic(&mut self) -> u8 {
        self.below(2) as u8
    }

    fn flavor(&mut self) -> u8 {
        self.below(4) as u8
    }

    fn message_type(&mut self) -> u8 {
        self.types[self.below(2) as usize]
    }

    fn seed(&mut self) -> u32 {
        self.below(1 << 32) as u32
    }

    fn period(&mut self) -> u16 {
        [0, 200, 1000, 5000][self.below(4) as usize]
    }

    fn script(&mut self, features: Features, depth: u32) -> Script {
        let len = if depth == 0 { 0 } else { self.below(4) };
        Script {
            ops: (0..len).map(|_| self.op(features, depth - 1)).collect(),
            owns: (self.below(4) == 0).then(|| (KINDS[2 + self.below(9) as usize], self.index())),
        }
    }

    fn op(&mut self, features: Features, depth: u32) -> Op {
        use Op::*;
        {
            match self.choice() {
                0 => NewExecutor,
                1..=4 => Spin {
                    executor: self.index(),
                    ms: self.below(20) as u8,
                },
                5 => Halt {
                    commands: self.index(),
                },
                6 | 7 => NewNode {
                    commands: self.index(),
                    name: self.topic(),
                },
                8..=15 => Drop {
                    kind: KINDS[self.below(KINDS.len() as u64) as usize],
                    index: self.index(),
                },
                16 => Sleep {
                    us: self.below(3000) as u16,
                },
                17 => NewPublisher {
                    node: self.index(),
                    topic: self.topic(),
                },
                18..=20 => Publish {
                    publisher: self.index(),
                },
                21 | 22 => NewSubscription {
                    node: self.index(),
                    topic: self.topic(),
                    flavor: self.flavor(),
                    script: self.script(features, depth),
                },
                23 => SetSubscription {
                    subscription: self.index(),
                    flavor: self.flavor(),
                    script: self.script(features, depth),
                },
                24 | 25 => NewTimer {
                    node: self.index(),
                    flavor: self.flavor(),
                    us: self.period(),
                    clock: (features.clock && self.below(2) == 0).then(|| self.index()),
                    script: self.script(features, depth),
                },
                26 => SetTimer {
                    timer: self.index(),
                    flavor: self.flavor(),
                    script: self.script(features, depth),
                },
                27 => CancelTimer {
                    timer: self.index(),
                },
                28 => ResetTimer {
                    timer: self.index(),
                },
                29 => QueryTimer {
                    timer: self.index(),
                },
                30 => NewWorker { node: self.index() },
                31 => WorkerTimer {
                    worker: self.index(),
                    us: self.period(),
                    script: self.script(features, depth),
                },
                32 => WorkerSubscription {
                    worker: self.index(),
                    topic: self.topic(),
                    script: self.script(features, depth),
                },
                33 => WorkerRun {
                    worker: self.index(),
                    script: self.script(features, depth),
                },
                34 => WorkerListen {
                    worker: self.index(),
                    script: self.script(features, depth),
                },
                35 => NewService {
                    node: self.index(),
                    topic: self.topic(),
                    flavor: self.flavor(),
                    script: self.script(features, depth),
                },
                36 => SetService {
                    service: self.index(),
                    flavor: self.flavor(),
                    script: self.script(features, depth),
                },
                37 => NewClient {
                    node: self.index(),
                    topic: self.topic(),
                },
                38 => Call {
                    client: self.index(),
                    script: self.script(features, depth),
                },
                39 => WaitForService {
                    client: self.index(),
                },
                40 => NewActionServer {
                    node: self.index(),
                    topic: self.topic(),
                    behavior: self.index(),
                    script: self.script(features, depth),
                },
                41 => SetActionServer {
                    server: self.index(),
                    behavior: self.index(),
                    script: self.script(features, depth),
                },
                42 => NewGoalReceiver {
                    node: self.index(),
                    topic: self.topic(),
                },
                43 => ReceiveGoal {
                    receiver: self.index(),
                },
                44 => ReceiverIntoServer {
                    receiver: self.index(),
                    behavior: self.index(),
                    script: self.script(features, depth),
                },
                45 | 46 => GoalStep {
                    goal: self.index(),
                    step: self.below(8) as u8,
                },
                47 => NewActionClient {
                    node: self.index(),
                    topic: self.topic(),
                },
                48 => RequestGoal {
                    client: self.index(),
                },
                49 => CancelGoal {
                    client: self.index(),
                    request: self.index(),
                },
                50 => CancelAllGoals {
                    client: self.index(),
                },
                51 => DeclareParameter {
                    node: self.index(),
                    name: self.topic(),
                },
                52 => SetParameter {
                    parameter: self.index(),
                },
                53 => QueryGraph { node: self.index() },
                54 => WaitForGraphChange { node: self.index() },
                55 => Log { node: self.index() },
                56 => Run {
                    commands: self.index(),
                    script: self.script(features, depth),
                },
                57 => NewClock,
                58 => SetTime {
                    clock: self.index(),
                    ms: self.below(1000) as u16,
                },
                59 => SetLevel { name: self.index() },
                60 => Panic,
                61 => SetWorkerSubscription {
                    subscription: self.index(),
                    script: self.script(features, depth),
                },
                62 => SetWorkerTimer {
                    timer: self.index(),
                    script: self.script(features, depth),
                },
                63 => WorkerService {
                    worker: self.index(),
                    topic: self.topic(),
                    script: self.script(features, depth),
                },
                64 => SetWorkerService {
                    service: self.index(),
                    script: self.script(features, depth),
                },
                65 => SetListener {
                    listener: self.index(),
                    script: self.script(features, depth),
                },
                66 => DynamicSubscription {
                    node: self.index(),
                    topic: self.topic(),
                    script: self.script(features, depth),
                },
                67 => DynamicPublish {
                    node: self.index(),
                    topic: self.topic(),
                },
                68 => PublishLoaned { node: self.index() },
                69 => WatchGoal {
                    client: self.index(),
                    request: self.index(),
                },
                70 => SpinAsync {
                    executor: self.index(),
                    ms: self.below(20) as u8,
                },
                71 => SpinOnce {
                    executor: self.index(),
                },
                72 => SpinUntilReady {
                    executor: self.index(),
                    client: self.index(),
                },
                73 => NewMessage {
                    index: self.message_type(),
                },
                74 => ReadMessage {
                    message: self.index(),
                },
                75 | 76 => ChangeMessage {
                    message: self.index(),
                    seed: self.seed(),
                },
                77 => SwapMessages {
                    messages: (self.index(), self.index()),
                    seed: self.seed(),
                    elements: features.elements,
                },
                78 => ConvertMessage {
                    message: self.index(),
                },
                79 => UnloadMessages {
                    index: self.message_type(),
                },
                80 => NewMessagePublisher {
                    node: self.index(),
                    index: self.message_type(),
                    flavor: self.flavor(),
                },
                81 | 82 => PublishMessage {
                    publisher: self.index(),
                    message: self.index(),
                },
                _ => NewMessageSubscription {
                    node: self.index(),
                    index: self.message_type(),
                    flavor: self.index(),
                    script: self.script(features, depth),
                },
            }
        }
    }
}

impl Program {
    pub fn generate(seed: u64, features: Features) -> Self {
        let random = &mut Random::new(seed);
        random.choose_weights(features);
        let threads = 1 + random.below(3);
        let mut program = Self {
            threads: (0..threads)
                .map(|_| {
                    let len = 10 + random.below(40);
                    (0..len).map(|_| random.op(features, 2)).collect()
                })
                .collect(),
            teardown: random.below(u64::MAX),
            parallel_teardown: random.below(3) == 0,
            delay: [(0, 1), (5, 1000), (5, 5000), (30, 1000), (50, 200)][random.below(5) as usize],
            leave: None,
        };

        // Without these, most programs would have nothing to work with for a long time.
        let mut start = vec![Op::NewExecutor];
        for name in 0..1 + random.below(2) as u8 {
            start.push(Op::NewNode { commands: 0, name });
        }
        // One action or service pair, since both ends rarely appear by chance.
        let (node, topic) = (0, 0);
        match random.below(4) {
            0 => start.extend([
                Op::NewActionServer {
                    node,
                    topic,
                    behavior: random.index(),
                    script: Script::default(),
                },
                Op::NewActionClient { node, topic },
                Op::Spin {
                    executor: 0,
                    ms: 20,
                },
                Op::RequestGoal { client: 0 },
            ]),
            1 => start.extend([
                Op::NewGoalReceiver { node, topic },
                Op::NewActionClient { node, topic },
                Op::Spin {
                    executor: 0,
                    ms: 20,
                },
                Op::RequestGoal { client: 0 },
                Op::Spin {
                    executor: 0,
                    ms: 20,
                },
                Op::ReceiveGoal { receiver: 0 },
            ]),
            2 => {
                // Messages only arrive after both ends have found each other.
                let index = random.message_type();
                start.extend([
                    Op::NewWorker { node },
                    Op::NewMessagePublisher {
                        node,
                        index,
                        flavor: random.flavor(),
                    },
                    Op::NewMessageSubscription {
                        node,
                        index,
                        flavor: random.index(),
                        script: random.script(features, 2),
                    },
                ]);
                for _ in 0..1 + random.below(5) {
                    start.extend([
                        Op::Spin {
                            executor: 0,
                            ms: 10,
                        },
                        Op::NewMessage { index },
                        Op::ChangeMessage {
                            message: 0,
                            seed: random.seed(),
                        },
                        Op::PublishMessage {
                            publisher: 0,
                            message: 0,
                        },
                    ]);
                }
            }
            _ => {}
        }
        // A few more entities, so that the first steps of all threads have something to use.
        for _ in 0..random.below(8) {
            let weights = std::mem::replace(&mut random.weights, vec![0; CHOICES]);
            for choice in [17, 21, 24, 30, 31, 32, 35, 37] {
                random.weights[choice] = 1;
            }
            random.weights[57] = weights[57];
            start.push(random.op(features, 2));
            random.weights = weights;
        }
        program.threads[0].splice(0..0, start);

        if features.exit {
            match random.below(8) {
                0 => program.leave = Some(random.below(100) as u16),
                // Anywhere, also in callbacks.
                1 => {
                    let lists = program.lists();
                    let list = random.below(lists.len() as u64) as usize;
                    let position = random.below(lists[list] as u64 + 1) as usize;
                    program.insert(list, position, Op::Exit);
                }
                _ => {}
            }
        }
        program
    }

    pub fn len(&self) -> usize {
        self.threads.iter().map(|ops| count(ops)).sum()
    }

    /// Calls `f` for every list of operations, including the ones of callbacks.
    fn for_each_list(&mut self, f: &mut dyn FnMut(&mut Vec<Op>)) {
        for ops in &mut self.threads {
            visit(ops, f);
        }
    }

    /// The length of every list of operations.
    pub fn lists(&self) -> Vec<usize> {
        let mut lengths = Vec::new();
        self.clone()
            .for_each_list(&mut |ops| lengths.push(ops.len()));
        lengths
    }

    /// Whether a thread other than the main thread can end the process.
    pub fn exits_from_thread(&self) -> bool {
        let mut found = false;
        self.clone()
            .for_each_list(&mut |ops| found |= ops.iter().any(|op| matches!(op, Op::Exit)));
        found
    }

    fn insert(&mut self, list: usize, position: usize, op: Op) {
        let mut index = 0;
        self.for_each_list(&mut |ops| {
            if index == list {
                ops.insert(position, op.clone());
            }
            index += 1;
        });
    }

    /// Returns this program without some operations of one list.
    pub fn without(&self, list: usize, start: usize, len: usize) -> Self {
        let mut program = self.clone();
        let mut index = 0;
        program.for_each_list(&mut |ops| {
            if index == list {
                let end = (start + len).min(ops.len());
                ops.drain(start.min(end)..end);
            }
            index += 1;
        });
        program
    }

    /// Returns this program where no callback owns an entity.
    pub fn without_owned(&self) -> Self {
        let mut program = self.clone();
        program.for_each_list(&mut |ops| {
            for op in ops {
                if let Some(script) = script(op) {
                    script.owns = None;
                }
            }
        });
        program
    }
}

fn count(ops: &[Op]) -> usize {
    ops.iter()
        .map(|op| 1 + script(&mut op.clone()).map_or(0, |script| count(&script.ops)))
        .sum()
}

fn visit(ops: &mut Vec<Op>, f: &mut dyn FnMut(&mut Vec<Op>)) {
    f(ops);
    for op in ops {
        if let Some(script) = script(op) {
            visit(&mut script.ops, f);
        }
    }
}

fn script(op: &mut Op) -> Option<&mut Script> {
    use Op::*;
    match op {
        NewSubscription { script, .. }
        | SetSubscription { script, .. }
        | NewTimer { script, .. }
        | SetTimer { script, .. }
        | WorkerTimer { script, .. }
        | WorkerSubscription { script, .. }
        | WorkerRun { script, .. }
        | WorkerListen { script, .. }
        | NewService { script, .. }
        | SetService { script, .. }
        | Call { script, .. }
        | NewActionServer { script, .. }
        | SetActionServer { script, .. }
        | ReceiverIntoServer { script, .. }
        | SetWorkerSubscription { script, .. }
        | SetWorkerTimer { script, .. }
        | WorkerService { script, .. }
        | SetWorkerService { script, .. }
        | SetListener { script, .. }
        | DynamicSubscription { script, .. }
        | NewMessageSubscription { script, .. }
        | Run { script, .. } => Some(script),
        _ => None,
    }
}
