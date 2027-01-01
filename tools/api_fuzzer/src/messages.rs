//! Messages with every kind of field, mostly accessed without knowing their type.
//!
//! A message of `rclrs` is a C struct that owns strings and sequences, which are allocated by C.
//! [`DynamicMessage`] gives access to the fields of such a struct by name, based on a description
//! that it loads from a library at run time. Both need a lot of unsafe code.

use crate::program::Random;
use rclrs::{
    rosidl_runtime_rs::{self, Sequence, SequenceAlloc},
    *,
};
use ros_env::test_msgs::msg::{self, rmw};
use std::{
    fmt::Debug,
    hash::{DefaultHasher, Hash, Hasher},
    mem::{discriminant, swap, take},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

/// The types that programs select by their index.
pub const TYPES: [&str; 12] = [
    "test_msgs/msg/Arrays",
    "test_msgs/msg/BasicTypes",
    "test_msgs/msg/BoundedPlainSequences",
    "test_msgs/msg/BoundedSequences",
    "test_msgs/msg/Defaults",
    "test_msgs/msg/Empty",
    "test_msgs/msg/MultiNested",
    "test_msgs/msg/Nested",
    "test_msgs/msg/Strings",
    "test_msgs/msg/UnboundedSequences",
    "test_msgs/msg/WStrings",
    // Not linked to this program, so `rclrs` is the only one that loads its libraries.
    "diagnostic_msgs/msg/DiagnosticArray",
];

/// Runs code with `$message` as the Rust type and `$raw` as the C type of a type index. Returns
/// from the function when this program does not know the type.
macro_rules! with_type {
    ($index:expr, $message:ident, $raw:ident => $code:expr) => {
        with_type!(@ $index, $message, $raw, $code,
            0 Arrays, 1 BasicTypes, 2 BoundedPlainSequences, 3 BoundedSequences, 4 Defaults,
            5 Empty, 6 MultiNested, 7 Nested, 8 Strings, 9 UnboundedSequences, 10 WStrings)
    };
    (@ $index:expr, $message:ident, $raw:ident, $code:expr, $($number:literal $name:ident),*) => {
        match $index {
            $($number => {
                #[allow(dead_code)]
                type $message = msg::$name;
                #[allow(dead_code)]
                type $raw = rmw::$name;
                $code
            })*
            _ => return None,
        }
    };
}

/// A message and the index of its type.
pub struct TypedMessage {
    pub index: u8,
    pub message: DynamicMessage,
}

impl TypedMessage {
    pub fn new(index: u8) -> Option<Self> {
        Some(Self {
            index,
            message: DynamicMessage::new(type_name(index)?).ok()?,
        })
    }

    /// Reads every field in every way that there is.
    pub fn read(&self) {
        let _ = format!("{:?} {:?}", self.message.view(), self.message.structure());
        for (name, value) in self.message.iter() {
            let same = self.message.get(name);
            assert!(format!("{:?}", Some(value)) == format!("{same:?}"));
        }
    }

    /// Changes a few random fields.
    pub fn change(&mut self, random: &mut Random) {
        if random.below(2) == 0 {
            self.message.view_mut().change(random);
            return;
        }

        // All fields are borrowed at the same time.
        let mut values: Vec<_> = self.message.iter_mut().map(|(_, value)| value).collect();
        for _ in 0..4 {
            if !values.is_empty() {
                let index = random.below(values.len() as u64) as usize;
                values[index].change(random);
            }
        }
    }

    /// Swaps fields between two messages, or between the fields of each of them.
    pub fn swap(&mut self, other: &mut Self, random: &mut Random, elements: bool) {
        let fields = self.message.iter_mut().chain(other.message.iter_mut());
        let mut values: Vec<_> = fields.map(|(_, value)| value).collect();
        for _ in 0..4 {
            if values.len() < 2 {
                break;
            }
            let mut left = values.swap_remove(random.below(values.len() as u64) as usize);
            let partners: Vec<usize> = (0..values.len())
                .filter(|index| variant(&values[*index]) == variant(&left))
                .collect();
            if partners.is_empty() {
                continue;
            }

            let index = partners[random.below(partners.len() as u64) as usize];
            swap_values(&mut left, &mut values[index], random, elements);
            let _ = format!("{left:?} {:?}", values[index]);
        }
    }

    /// Converts a message to its Rust type and back.
    pub fn convert(self) -> Option<Self> {
        let index = self.index;
        let message = with_type!(index, Known, Raw => {
            let known = {
                let raw: Raw = self.message.convert_into_rmw_message().ok()?;
                <Known as MessageIDL>::from_rmw_message(raw.clone())
            };
            let _ = format!("{known:?}");

            let raw = <Known as MessageIDL>::into_rmw_message(std::borrow::Cow::Owned(known));
            DynamicMessage::convert_from_rmw_message(raw.into_owned()).ok()?
        });
        Some(Self { index, message })
    }
}

fn type_name(index: u8) -> Option<MessageTypeName> {
    TYPES[index as usize].try_into().ok()
}

fn topic_name(index: u8) -> String {
    format!("fuzz_type_{index}")
}

/// Forgets the library that describes the messages of a package. Messages that exist need it.
pub fn unload(index: u8) {
    let package = TYPES[index as usize].split('/').next().unwrap();
    get_dynamic_message_package_cache()
        .lock()
        .unwrap()
        .unload(package);
}

/// Publishes messages of one type.
#[derive(Clone)]
pub struct MessagePublisher {
    pub index: u8,
    publish: Arc<dyn Fn(DynamicMessage) -> Option<()> + Send + Sync>,
}

impl MessagePublisher {
    pub fn new(node: &Node, index: u8, flavor: u8) -> Option<Self> {
        let topic = topic_name(index);
        let publish: Arc<dyn Fn(DynamicMessage) -> Option<()> + Send + Sync> = match flavor {
            0 | 1 => {
                let publisher = node
                    .create_dynamic_publisher(type_name(index)?, &topic)
                    .ok()?;
                Arc::new(move |message| publisher.publish(message).ok())
            }
            2 => with_type!(index, Known, Raw => {
                let publisher = node.create_publisher::<Known>(&topic).ok()?;
                Arc::new(move |message| {
                    let raw: Raw = message.convert_into_rmw_message().ok()?;
                    publisher.publish(Known::from_rmw_message(raw)).ok()
                })
            }),
            _ => with_type!(index, Known, Raw => {
                let publisher = node.create_publisher::<Raw>(&topic).ok()?;
                Arc::new(move |message| {
                    let raw: Raw = message.convert_into_rmw_message().ok()?;
                    publisher.publish(&raw).ok()
                })
            }),
        };
        Some(Self { index, publish })
    }

    pub fn publish(&self, message: DynamicMessage) -> Option<()> {
        (self.publish)(message)
    }
}

/// Set when the process may end before everything is dropped. Doing so while a loaned message
/// exists is a known bug (BL 33), so these programs receive owned messages instead.
pub static WITHOUT_LOANS: AtomicBool = AtomicBool::new(false);

/// Subscribes to messages of one type. All messages are read here. The callback gets the ones
/// whose type is not known at compile time.
pub fn subscribe(
    node: &Node,
    worker: Option<Worker<usize>>,
    index: u8,
    flavor: u8,
    callback: impl Fn(Option<TypedMessage>) + Send + Sync + 'static,
    hold: fn(Box<dyn std::any::Any + Send>),
) -> Option<Box<dyn std::any::Any + Send>> {
    let topic = topic_name(index);
    let flavor = match flavor {
        5 if WITHOUT_LOANS.load(Ordering::Relaxed) => 3,
        flavor => flavor,
    };
    let callback = Arc::new(callback);
    let receive = {
        let callback = Arc::clone(&callback);
        move |message, _: MessageInfo| {
            let message = TypedMessage { index, message };
            message.read();
            callback(Some(message));
        }
    };
    Some(match flavor {
        0 => Box::new(
            node.create_dynamic_subscription(type_name(index)?, &topic, receive)
                .ok()?,
        ),
        1 => {
            let subscription = worker?.create_dynamic_subscription(
                type_name(index)?,
                &topic,
                move |_: &mut usize, message, info| receive(message, info),
            );
            Box::new(subscription.ok()?)
        }
        2 => {
            let receive = Arc::new(receive);
            let subscription = node.create_async_dynamic_subscription(
                type_name(index)?,
                &topic,
                move |message, info| {
                    let receive = Arc::clone(&receive);
                    Box::pin(async move { receive(message, info) })
                },
            );
            Box::new(subscription.ok()?)
        }
        3 => with_type!(index, Known, Raw => {
            let subscription = node.create_subscription(&topic, move |message: Known| {
                let _ = format!("{message:?}");
                callback(None);
            });
            Box::new(subscription.ok()?)
        }),
        4 => with_type!(index, Known, Raw => {
            let subscription = node.create_subscription(&topic, move |message: Raw| {
                let _ = format!("{:?}", message.clone());
                callback(None);
            });
            Box::new(subscription.ok()?)
        }),
        _ => with_type!(index, Known, Raw => {
            let subscription = node.create_subscription(
                &topic,
                move |message: ReadOnlyLoanedMessage<Known>| {
                    let _ = format!("{:?}", *message);
                    callback(None);
                    // Kept for longer than the callback, and maybe than the subscription.
                    hold(Box::new(message));
                },
            );
            Box::new(subscription.ok()?)
        }),
    })
}

/// Something that can be changed in place.
pub trait Change {
    fn change(&mut self, random: &mut Random);
}

impl Change for DynamicMessageViewMut<'_> {
    fn change(&mut self, random: &mut Random) {
        let names: Vec<String> = self.iter().map(|(name, _)| name.to_owned()).collect();
        for _ in 0..random.below(4) {
            if !names.is_empty() {
                let name = &names[random.below(names.len() as u64) as usize];
                self.get_mut(name).unwrap().change(random);
            }
        }
    }
}

impl Change for ValueMut<'_> {
    fn change(&mut self, random: &mut Random) {
        match self {
            ValueMut::Simple(value) => value.change(random),
            ValueMut::Array(value) => value.change(random),
            ValueMut::Sequence(value) => value.change(random),
            ValueMut::BoundedSequence(value) => value.change(random),
        }
    }
}

impl Change for SimpleValueMut<'_> {
    fn change(&mut self, random: &mut Random) {
        use SimpleValueMut::*;
        match self {
            Float(value) => value.change(random),
            Double(value) => value.change(random),
            LongDouble(_) => {}
            Char(value) | Octet(value) | Uint8(value) => value.change(random),
            WChar(value) | Uint16(value) => value.change(random),
            Boolean(value) => value.change(random),
            Int8(value) => value.change(random),
            Int16(value) => value.change(random),
            Uint32(value) => value.change(random),
            Int32(value) => value.change(random),
            Uint64(value) => value.change(random),
            Int64(value) => value.change(random),
            String(value) => value.change(random),
            BoundedString(value) => value.change(random),
            WString(value) => value.change(random),
            BoundedWString(value) => value.change(random),
            Message(value) => value.change(random),
        }
    }
}

impl Change for ArrayValueMut<'_> {
    fn change(&mut self, random: &mut Random) {
        use ArrayValueMut::*;
        match self {
            FloatArray(values) => change_some(values, random),
            DoubleArray(values) => change_some(values, random),
            LongDoubleArray(..) => {}
            CharArray(values) | OctetArray(values) | Uint8Array(values) => {
                change_some(values, random)
            }
            WCharArray(values) | Uint16Array(values) => change_some(values, random),
            BooleanArray(values) => change_some(values, random),
            Int8Array(values) => change_some(values, random),
            Int16Array(values) => change_some(values, random),
            Uint32Array(values) => change_some(values, random),
            Int32Array(values) => change_some(values, random),
            Uint64Array(values) => change_some(values, random),
            Int64Array(values) => change_some(values, random),
            StringArray(values) => change_some(values, random),
            BoundedStringArray(values) => change_some(values, random),
            WStringArray(values) => change_some(values, random),
            BoundedWStringArray(values) => change_some(values, random),
            MessageArray(values) => change_some(values, random),
        }
    }
}

impl Change for SequenceValueMut<'_> {
    fn change(&mut self, random: &mut Random) {
        use SequenceValueMut::*;
        match self {
            FloatSequence(values) => change_sequence(values, random),
            DoubleSequence(values) => change_sequence(values, random),
            LongDoubleSequence(_) => {}
            CharSequence(values) | OctetSequence(values) | Uint8Sequence(values) => {
                change_sequence(values, random)
            }
            WCharSequence(values) | Uint16Sequence(values) => change_sequence(values, random),
            BooleanSequence(values) => change_sequence(values, random),
            Int8Sequence(values) => change_sequence(values, random),
            Int16Sequence(values) => change_sequence(values, random),
            Uint32Sequence(values) => change_sequence(values, random),
            Int32Sequence(values) => change_sequence(values, random),
            Uint64Sequence(values) => change_sequence(values, random),
            Int64Sequence(values) => change_sequence(values, random),
            StringSequence(values) => change_sequence(values, random),
            WStringSequence(values) => change_sequence(values, random),
            BoundedStringSequence(values) => change_dynamic(values, random),
            BoundedWStringSequence(values) => change_dynamic(values, random),
            MessageSequence(values) => change_dynamic(values, random),
        }
    }
}

impl Change for BoundedSequenceValueMut<'_> {
    fn change(&mut self, random: &mut Random) {
        use BoundedSequenceValueMut::*;
        match self {
            FloatBoundedSequence(values) => change_bounded(values, random),
            DoubleBoundedSequence(values) => change_bounded(values, random),
            LongDoubleBoundedSequence(..) => {}
            CharBoundedSequence(values)
            | OctetBoundedSequence(values)
            | Uint8BoundedSequence(values) => change_bounded(values, random),
            WCharBoundedSequence(values) | Uint16BoundedSequence(values) => {
                change_bounded(values, random)
            }
            BooleanBoundedSequence(values) => change_bounded(values, random),
            Int8BoundedSequence(values) => change_bounded(values, random),
            Int16BoundedSequence(values) => change_bounded(values, random),
            Uint32BoundedSequence(values) => change_bounded(values, random),
            Int32BoundedSequence(values) => change_bounded(values, random),
            Uint64BoundedSequence(values) => change_bounded(values, random),
            Int64BoundedSequence(values) => change_bounded(values, random),
            StringBoundedSequence(values) => change_bounded(values, random),
            BoundedStringBoundedSequence(values) => change_bounded(values, random),
            WStringBoundedSequence(values) => change_bounded(values, random),
            BoundedWStringBoundedSequence(values) => change_bounded(values, random),
            MessageBoundedSequence(values) => change_bounded(values, random),
        }
    }
}

macro_rules! change_numbers {
    ($($number:ty)*) => {
        $(impl Change for $number {
            fn change(&mut self, random: &mut Random) {
                *self = random.below(u64::MAX) as $number;
            }
        })*
    };
}

change_numbers!(f32 f64 u8 i8 u16 i16 u32 i32 u64 i64);

impl Change for bool {
    fn change(&mut self, _: &mut Random) {
        *self = !*self;
    }
}

impl Change for rosidl_runtime_rs::String {
    fn change(&mut self, random: &mut Random) {
        match random.below(4) {
            0 => drop(take(self)),
            1 => self.iter_mut().for_each(|byte| *byte = -1),
            _ => *self = text(random).as_str().into(),
        }
    }
}

impl Change for rosidl_runtime_rs::WString {
    fn change(&mut self, random: &mut Random) {
        match random.below(4) {
            0 => drop(take(self)),
            // Half of a pair, which is not valid text.
            1 => self.iter_mut().for_each(|unit| *unit = 0xD800),
            _ => *self = text(random).as_str().into(),
        }
    }
}

impl Change for DynamicBoundedStringMut<'_> {
    fn change(&mut self, random: &mut Random) {
        let _ = self.try_assign(&text(random));
        if random.below(4) == 0 {
            self.as_mut().iter_mut().for_each(|byte| *byte = -1);
        }
    }
}

impl Change for DynamicBoundedWStringMut<'_> {
    fn change(&mut self, random: &mut Random) {
        let _ = self.try_assign(&text(random));
        if random.below(4) == 0 {
            self.as_mut().iter_mut().for_each(|unit| *unit = 0xD800);
        }
    }
}

fn text(random: &mut Random) -> String {
    "ä𝄞z".repeat([0, 1, 2, 7, 300][random.below(5) as usize])
}

fn length(random: &mut Random) -> usize {
    [0, 1, 2, 3, 5, 200][random.below(6) as usize]
}

fn change_some<T: Change>(values: &mut [T], random: &mut Random) {
    if values.is_empty() {
        return;
    }
    for _ in 0..random.below(4) {
        let index = random.below(values.len() as u64) as usize;
        values[index].change(random);
    }
    let last = values.len() - 1;
    values.swap(0, last);
}

fn change_sequence<T: Change + Clone + Default + SequenceAlloc>(
    values: &mut Sequence<T>,
    random: &mut Random,
) {
    match random.below(6) {
        0 => *values = Sequence::new(length(random)),
        1 => *values = vec![T::default(); length(random)].into(),
        2 => values.extend(vec![T::default(); length(random)]),
        3 => *values = values.clone(),
        // The rest is dropped by the iterator.
        4 => *values = take(values).into_iter().take(length(random)).collect(),
        _ => {}
    }
    change_some(values, random);
}

fn change_dynamic<'msg, T: Change + DynamicSequenceElementMut<'msg>>(
    values: &mut DynamicSequenceMut<'msg, T>,
    random: &mut Random,
) {
    if random.below(2) == 0 {
        values.reset(length(random));
    }
    change_some(values, random);
}

fn change_bounded<'msg, T: Change + DynamicSequenceElementMut<'msg>>(
    values: &mut DynamicBoundedSequenceMut<'msg, T>,
    random: &mut Random,
) {
    if random.below(2) == 0 {
        let _ = values.try_reset(length(random));
    }
    change_some(values, random);
}

/// A number that is the same for values that have the same variant.
fn variant(value: &ValueMut) -> u64 {
    let hasher = &mut DefaultHasher::new();
    match value {
        ValueMut::Simple(value) => (0, discriminant(value)).hash(hasher),
        ValueMut::Array(value) => (1, discriminant(value)).hash(hasher),
        ValueMut::Sequence(value) => (2, discriminant(value)).hash(hasher),
        ValueMut::BoundedSequence(value) => (3, discriminant(value)).hash(hasher),
    }
    hasher.finish()
}

/// Swaps what two values refer to. Does nothing for most of the simple types.
fn swap_values<'msg>(
    left: &mut ValueMut<'msg>,
    right: &mut ValueMut<'msg>,
    random: &mut Random,
    elements: bool,
) {
    use BoundedSequenceValueMut as Bounded;
    use SequenceValueMut as Unbounded;
    use SimpleValueMut as Simple;
    use ValueMut::*;
    match (left, right) {
        (Simple(Simple::String(left)), Simple(Simple::String(right))) => swap(*left, *right),
        (Simple(Simple::WString(left)), Simple(Simple::WString(right))) => swap(*left, *right),
        (Sequence(Unbounded::StringSequence(left)), Sequence(Unbounded::StringSequence(right))) => {
            swap(*left, *right)
        }
        (Sequence(Unbounded::Int32Sequence(left)), Sequence(Unbounded::Int32Sequence(right))) => {
            swap(*left, *right)
        }
        (
            BoundedSequence(Bounded::StringBoundedSequence(left)),
            BoundedSequence(Bounded::StringBoundedSequence(right)),
        ) => swap_elements(left, right),
        (
            Sequence(Unbounded::MessageSequence(left)),
            Sequence(Unbounded::MessageSequence(right)),
        ) if elements => {
            swap_elements(left, right);
            if random.below(2) == 0 {
                left.reset(length(random));
            }
        }
        (
            BoundedSequence(Bounded::MessageBoundedSequence(left)),
            BoundedSequence(Bounded::MessageBoundedSequence(right)),
        ) if elements => {
            swap_elements(left, right);
            if random.below(2) == 0 {
                let _ = left.try_reset(length(random));
            }
        }
        _ => {}
    }
}

fn swap_elements<T: Debug>(left: &mut [T], right: &mut [T]) {
    for (left, right) in left.iter_mut().zip(right) {
        swap(left, right);
    }
}
