//! Parameters of every type, and requests to change them from elsewhere.
//!
//! A parameter is a named value of a node. The code that declares it gets a handle, and every node
//! also has services with which any other process can list, read and change its parameters. Both
//! ways run callbacks of the user, so they are tested against each other.

use crate::{messages::Change, program::Random};
use rclrs::*;
use ros_env::rcl_interfaces::{
    msg::rmw::{Parameter, ParameterValue as RawValue},
    srv::rmw::*,
};
use std::{any::Any, fmt::Debug, sync::Arc};

/// The number of types and requests that a program can select.
pub const TYPES: u64 = 10;
pub const REQUESTS: u64 = 6;

/// Few names, so that declarations, overrides and requests meet. The dots make them nested.
const NAMES: [&str; 4] = ["fuzz_0", "fuzz_1", "fuzz.a", "fuzz.a.b"];

pub type Callback = Arc<dyn Fn() + Send + Sync>;

pub fn name(index: u8) -> &'static str {
    NAMES[index as usize % NAMES.len()]
}

/// A handle of a declared parameter, whose type only matters in here.
pub trait AnyParameter: Send + Sync {
    fn read(&self);

    fn change(&self, random: &mut Random) -> Option<()>;

    /// Replaces the callback that runs after every change.
    fn listen(&self, callback: Callback) -> Option<()>;

    /// A future that runs the callback after every change, until the parameter is gone.
    fn watch(&self, callback: Callback) -> Option<futures::future::BoxFuture<'static, ()>>;
}

/// Declares a parameter with random options. The callback runs inside of everything that `rclrs`
/// lets the user decide during a declaration or a change.
pub fn declare(
    node: &Node,
    name: &'static str,
    index: u8,
    random: &mut Random,
    callback: Callback,
) -> Option<Arc<dyn AnyParameter>> {
    match index {
        0 => declare_type::<bool>(node, name, random, callback),
        1 => declare_type::<i64>(node, name, random, callback),
        2 => declare_type::<f64>(node, name, random, callback),
        3 => declare_type::<Arc<str>>(node, name, random, callback),
        4 => declare_type::<Arc<[u8]>>(node, name, random, callback),
        5 => declare_type::<Arc<[bool]>>(node, name, random, callback),
        6 => declare_type::<Arc<[i64]>>(node, name, random, callback),
        7 => declare_type::<Arc<[f64]>>(node, name, random, callback),
        8 => declare_type::<Arc<[Arc<str>]>>(node, name, random, callback),
        _ => declare_type::<ParameterValue>(node, name, random, callback),
    }
}

fn declare_type<T: Value>(
    node: &Node,
    name: &'static str,
    random: &mut Random,
    callback: Callback,
) -> Option<Arc<dyn AnyParameter>> {
    let mut builder = node
        .declare_parameter::<T>(name)
        .description("ä description")
        .constraints("none");
    if random.below(4) > 0 {
        builder = builder.default(T::random(random));
    }
    if random.below(4) == 0 {
        builder = builder.ignore_override();
    }
    if random.below(2) == 0 {
        builder = builder.discard_mismatching_prior_value();
    }
    if random.below(4) == 0 {
        builder = T::with_range(builder, random);
    }
    if random.below(4) == 0 {
        let callback = Arc::clone(&callback);
        builder = builder.discriminate(move |available| {
            callback();
            let prior = available.prior_value.or(available.override_value);
            prior.or(available.default_value)
        });
    }
    if random.below(2) == 0 {
        let callback = Arc::clone(&callback);
        let is_strict = random.below(4) == 0;
        builder = builder.validate(move |value| {
            callback();
            if is_strict && format!("{value:?}").len() % 2 == 0 {
                return Err("refused by the program".to_owned());
            }

            Ok(())
        });
    }

    Some(match random.below(5) {
        0 | 1 => Arc::new(builder.mandatory().ok()?),
        2 | 3 => Arc::new(builder.optional().ok()?),
        _ => Arc::new(builder.read_only().ok()?),
    })
}

/// Reads and changes a parameter that was not declared, which a node has to allow first.
pub fn use_undeclared(node: &Node, name: &'static str, random: &mut Random) -> Option<()> {
    let parameters = node.use_undeclared_parameters();
    let _ = (
        parameters.get::<i64>(name),
        parameters.get::<Arc<[Arc<str>]>>(name),
    );
    parameters.set(name, ParameterValue::random(random)).ok()?;
    let _ = format!("{:?}", parameters.get::<ParameterValue>(name)?);

    Some(())
}

/// The clients of all parameter services of one node.
#[derive(Clone)]
pub struct ParameterClient {
    describe: Client<DescribeParameters>,
    types: Client<GetParameterTypes>,
    get: Client<GetParameters>,
    list: Client<ListParameters>,
    set: Client<SetParameters>,
    set_all: Client<SetParametersAtomically>,
}

impl ParameterClient {
    pub fn new(node: &Node, target: &str) -> Option<Self> {
        fn client<T: rosidl_runtime_rs::Service>(
            node: &Node,
            target: &str,
            service: &str,
        ) -> Option<Client<T>> {
            let name = format!("/{target}/{service}");
            let qos = QoSProfile::parameter_services_default();
            node.create_client(name.as_str().qos(qos)).ok()
        }

        Some(Self {
            describe: client(node, target, "describe_parameters")?,
            types: client(node, target, "get_parameter_types")?,
            get: client(node, target, "get_parameters")?,
            list: client(node, target, "list_parameters")?,
            set: client(node, target, "set_parameters")?,
            set_all: client(node, target, "set_parameters_atomically")?,
        })
    }

    /// Sends a request. The callback runs when the response arrives.
    pub fn call(
        &self,
        request: u8,
        random: &mut Random,
        callback: impl Fn() + Send + Sync + 'static,
    ) -> Option<Box<dyn Any + Send>> {
        /// Makes sure that the whole response can be read.
        fn read<R: Debug>(callback: impl Fn()) -> impl FnOnce(R) {
            move |response| {
                let _ = format!("{response:?}");
                callback();
            }
        }

        let names = (0..random.below(4)).map(|_| raw_name(random)).collect();
        let promise = match request {
            0 => self
                .describe
                .call_then(DescribeParameters_Request { names }, read(callback)),
            1 => self
                .types
                .call_then(GetParameterTypes_Request { names }, read(callback)),
            2 => self
                .get
                .call_then(GetParameters_Request { names }, read(callback)),
            3 => {
                let depth = [0, 1, 2, u64::MAX][random.below(4) as usize];
                let request = ListParameters_Request {
                    prefixes: names,
                    depth,
                };
                self.list.call_then(request, read(callback))
            }
            4 => {
                let parameters = (0..random.below(4))
                    .map(|_| raw_parameter(random))
                    .collect();
                self.set
                    .call_then(SetParameters_Request { parameters }, read(callback))
            }
            _ => {
                let parameters = (0..random.below(4))
                    .map(|_| raw_parameter(random))
                    .collect();
                let request = SetParametersAtomically_Request { parameters };
                self.set_all.call_then(request, read(callback))
            }
        };

        Some(Box::new(promise.ok()?))
    }
}

/// The name of a parameter in a request, which is not always valid text.
fn raw_name(random: &mut Random) -> rosidl_runtime_rs::String {
    let mut name: rosidl_runtime_rs::String = name(random.below(NAMES.len() as u64) as u8).into();
    if random.below(8) == 0 {
        name.change(random);
    }
    name
}

/// A request can claim any type, also one that does not exist or does not fit the values.
fn raw_parameter(random: &mut Random) -> Parameter {
    let value = if random.below(4) == 0 {
        RawValue {
            type_: random.below(12) as u8,
            ..Default::default()
        }
    } else {
        ParameterValue::random(random).into()
    };

    Parameter {
        name: raw_name(random),
        value,
    }
}

/// A type that a parameter can have.
trait Value: ParameterVariant + Debug {
    fn random(random: &mut Random) -> Self;

    /// Only numbers can have a range.
    fn with_range<'a>(
        builder: ParameterBuilder<'a, Self>,
        _: &mut Random,
    ) -> ParameterBuilder<'a, Self> {
        builder
    }
}

impl Value for bool {
    fn random(random: &mut Random) -> Self {
        random.below(2) == 0
    }
}

impl Value for i64 {
    fn random(random: &mut Random) -> Self {
        [0, 1, 2, 7, -1, i64::MIN, i64::MAX][random.below(7) as usize]
    }

    fn with_range<'a>(
        builder: ParameterBuilder<'a, Self>,
        random: &mut Random,
    ) -> ParameterBuilder<'a, Self> {
        builder.range(range(random))
    }
}

impl Value for f64 {
    fn random(random: &mut Random) -> Self {
        let values = [
            0.0,
            0.1,
            1.0,
            7.0,
            -1.0,
            f64::MAX,
            f64::INFINITY,
            f64::NAN,
            f64::MIN_POSITIVE,
        ];
        values[random.below(values.len() as u64) as usize]
    }

    fn with_range<'a>(
        builder: ParameterBuilder<'a, Self>,
        random: &mut Random,
    ) -> ParameterBuilder<'a, Self> {
        builder.range(range(random))
    }
}

impl Value for Arc<str> {
    fn random(random: &mut Random) -> Self {
        [
            "",
            "ä",
            "1",
            "with\0nul",
            "a longer text that is not stored inline",
        ][random.below(5) as usize]
            .into()
    }
}

impl Value for Arc<[u8]> {
    fn random(random: &mut Random) -> Self {
        (0..length(random)).map(|index| index as u8).collect()
    }
}

macro_rules! array {
    ($($element:ty)*) => {
        $(impl Value for Arc<[$element]> {
            fn random(random: &mut Random) -> Self {
                (0..length(random)).map(|_| <$element>::random(random)).collect()
            }
        })*
    };
}

array!(bool i64 f64 Arc<str>);

impl Value for ParameterValue {
    fn random(random: &mut Random) -> Self {
        match random.below(9) {
            0 => bool::random(random).into(),
            1 => i64::random(random).into(),
            2 => f64::random(random).into(),
            3 => <Arc<str>>::random(random).into(),
            4 => <Arc<[u8]>>::random(random).into(),
            5 => <Arc<[bool]>>::random(random).into(),
            6 => <Arc<[i64]>>::random(random).into(),
            7 => <Arc<[f64]>>::random(random).into(),
            _ => <Arc<[Arc<str>]>>::random(random).into(),
        }
    }
}

fn length(random: &mut Random) -> u64 {
    [0, 1, 3, 200][random.below(4) as usize]
}

/// Often not valid, such as a lower bound above the upper one.
fn range<T: Value + PartialOrd>(random: &mut Random) -> ParameterRange<T> {
    let mut bound = || (random.below(3) > 0).then(|| T::random(random));
    ParameterRange {
        lower: bound(),
        upper: bound(),
        step: bound(),
    }
}

impl<T: Value> AnyParameter for MandatoryParameter<T> {
    fn read(&self) {
        let _ = format!("{self:?} {:?} {:?}", self.get(), self.subscribe().get());
    }

    fn change(&self, random: &mut Random) -> Option<()> {
        self.set(T::random(random)).ok()
    }

    fn listen(&self, callback: Callback) -> Option<()> {
        self.on_change(move |value| {
            let _ = format!("{value:?}");
            callback();
        });
        Some(())
    }

    fn watch(&self, callback: Callback) -> Option<futures::future::BoxFuture<'static, ()>> {
        Some(watch(self.subscribe(), callback))
    }
}

impl<T: Value> AnyParameter for OptionalParameter<T> {
    fn read(&self) {
        let _ = format!("{self:?} {:?} {:?}", self.get(), self.subscribe().get());
    }

    fn change(&self, random: &mut Random) -> Option<()> {
        if random.below(3) == 0 {
            self.unset();
            return Some(());
        }

        self.set(T::random(random)).ok()
    }

    fn listen(&self, callback: Callback) -> Option<()> {
        self.on_change(move |value| {
            let _ = format!("{value:?}");
            callback();
        });
        Some(())
    }

    fn watch(&self, callback: Callback) -> Option<futures::future::BoxFuture<'static, ()>> {
        Some(watch(self.subscribe(), callback))
    }
}

impl<T: Value> AnyParameter for ReadOnlyParameter<T> {
    fn read(&self) {
        let _ = format!("{self:?} {:?}", self.get());
    }

    fn change(&self, _: &mut Random) -> Option<()> {
        None
    }

    fn listen(&self, _: Callback) -> Option<()> {
        None
    }

    fn watch(&self, _: Callback) -> Option<futures::future::BoxFuture<'static, ()>> {
        None
    }
}

fn watch<T: Clone + Debug + Send + 'static>(
    mut subscription: ParameterSubscription<T>,
    callback: Callback,
) -> futures::future::BoxFuture<'static, ()> {
    Box::pin(async move {
        while let Some(value) = subscription.changed().await {
            let _ = format!("{value:?}");
            callback();
        }
    })
}
