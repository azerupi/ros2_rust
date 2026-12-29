use rosidl_runtime_rs::Message;

use super::{MessageInfo, SubscriptionHandle};
use crate::{Execution, RclrsError, ReadOnlyLoanedMessage};

use futures::future::BoxFuture;

use std::sync::Arc;

/// An enum capturing the various possible function signatures for subscription callbacks
/// that can be used with the async worker.
///
/// The correct enum variant is deduced by the [`IntoNodeSubscriptionCallback`][1] or
/// [`IntoAsyncSubscriptionCallback`][2] trait.
///
/// [1]: crate::IntoNodeSubscriptionCallback
/// [2]: crate::IntoAsyncSubscriptionCallback
pub enum NodeSubscriptionCallback<T: Message> {
    // Sync variants — callback is called directly, no async wrapping.
    /// A synchronous callback with only the message as an argument.
    SyncRegular(Box<dyn FnMut(T) + Send>),
    /// A synchronous callback with the message and the message info as arguments.
    SyncRegularWithMessageInfo(Box<dyn FnMut(T, MessageInfo) + Send>),
    /// A synchronous callback with only the boxed message as an argument.
    SyncBoxed(Box<dyn FnMut(Box<T>) + Send>),
    /// A synchronous callback with the boxed message and the message info as arguments.
    SyncBoxedWithMessageInfo(Box<dyn FnMut(Box<T>, MessageInfo) + Send>),
    /// A synchronous callback with only the loaned message as an argument.
    SyncLoaned(Box<dyn FnMut(ReadOnlyLoanedMessage<T>) + Send>),
    /// A synchronous callback with the loaned message and the message info as arguments.
    SyncLoanedWithMessageInfo(Box<dyn FnMut(ReadOnlyLoanedMessage<T>, MessageInfo) + Send>),
    // Async variants — callback returns a future, dispatched via the executor task queue.
    /// An async callback with only the message as an argument.
    AsyncRegular(Box<dyn FnMut(T) -> BoxFuture<'static, ()> + Send>),
    /// An async callback with the message and the message info as arguments.
    AsyncRegularWithMessageInfo(Box<dyn FnMut(T, MessageInfo) -> BoxFuture<'static, ()> + Send>),
    /// An async callback with only the boxed message as an argument.
    AsyncBoxed(Box<dyn FnMut(Box<T>) -> BoxFuture<'static, ()> + Send>),
    /// An async callback with the boxed message and the message info as arguments.
    AsyncBoxedWithMessageInfo(Box<dyn FnMut(Box<T>, MessageInfo) -> BoxFuture<'static, ()> + Send>),
    /// An async callback with only the loaned message as an argument.
    #[allow(clippy::type_complexity)]
    AsyncLoaned(Box<dyn FnMut(ReadOnlyLoanedMessage<T>) -> BoxFuture<'static, ()> + Send>),
    /// An async callback with the loaned message and the message info as arguments.
    #[allow(clippy::type_complexity)]
    AsyncLoanedWithMessageInfo(
        Box<dyn FnMut(ReadOnlyLoanedMessage<T>, MessageInfo) -> BoxFuture<'static, ()> + Send>,
    ),
}

impl<T: Message> NodeSubscriptionCallback<T> {
    /// Whether the callback wants a message that is loaned from the middleware.
    pub(super) fn takes_loan(&self) -> bool {
        matches!(
            self,
            Self::SyncLoaned(_)
                | Self::SyncLoanedWithMessageInfo(_)
                | Self::AsyncLoaned(_)
                | Self::AsyncLoanedWithMessageInfo(_)
        )
    }

    /// Run the callback for a message that was already taken.
    pub(super) fn run(&mut self, message: TakenMessage<T>, info: MessageInfo) -> Execution {
        match self {
            Self::SyncRegular(cb) => cb(message.into_owned()),
            Self::SyncRegularWithMessageInfo(cb) => cb(message.into_owned(), info),
            Self::SyncBoxed(cb) => cb(Box::new(message.into_owned())),
            Self::SyncBoxedWithMessageInfo(cb) => cb(Box::new(message.into_owned()), info),
            Self::SyncLoaned(cb) => cb(message.into_loaned()),
            Self::SyncLoanedWithMessageInfo(cb) => cb(message.into_loaned(), info),
            Self::AsyncRegular(cb) => return Execution::Pending(cb(message.into_owned())),
            Self::AsyncRegularWithMessageInfo(cb) => {
                return Execution::Pending(cb(message.into_owned(), info))
            }
            Self::AsyncBoxed(cb) => return Execution::Pending(cb(Box::new(message.into_owned()))),
            Self::AsyncBoxedWithMessageInfo(cb) => {
                return Execution::Pending(cb(Box::new(message.into_owned()), info))
            }
            Self::AsyncLoaned(cb) => return Execution::Pending(cb(message.into_loaned())),
            Self::AsyncLoanedWithMessageInfo(cb) => {
                return Execution::Pending(cb(message.into_loaned(), info))
            }
        }

        Execution::Ran
    }

    pub(super) fn execute(
        &mut self,
        handle: &Arc<SubscriptionHandle>,
    ) -> Result<Execution, RclrsError> {
        let mut evaluate = || {
            match self {
                // Sync variants — call directly, no async overhead
                NodeSubscriptionCallback::SyncRegular(cb) => {
                    let (msg, _) = handle.take::<T>()?;
                    cb(msg);
                }
                NodeSubscriptionCallback::SyncRegularWithMessageInfo(cb) => {
                    let (msg, msg_info) = handle.take::<T>()?;
                    cb(msg, msg_info);
                }
                NodeSubscriptionCallback::SyncBoxed(cb) => {
                    let (msg, _) = handle.take_boxed::<T>()?;
                    cb(msg);
                }
                NodeSubscriptionCallback::SyncBoxedWithMessageInfo(cb) => {
                    let (msg, msg_info) = handle.take_boxed::<T>()?;
                    cb(msg, msg_info);
                }
                NodeSubscriptionCallback::SyncLoaned(cb) => {
                    let (msg, _) = handle.take_loaned::<T>()?;
                    cb(msg);
                }
                NodeSubscriptionCallback::SyncLoanedWithMessageInfo(cb) => {
                    let (msg, msg_info) = handle.take_loaned::<T>()?;
                    cb(msg, msg_info);
                }
                // Async variants: the executor decides where the future runs
                NodeSubscriptionCallback::AsyncRegular(cb) => {
                    let (msg, _) = handle.take::<T>()?;
                    return Ok(Execution::Pending(cb(msg)));
                }
                NodeSubscriptionCallback::AsyncRegularWithMessageInfo(cb) => {
                    let (msg, msg_info) = handle.take::<T>()?;
                    return Ok(Execution::Pending(cb(msg, msg_info)));
                }
                NodeSubscriptionCallback::AsyncBoxed(cb) => {
                    let (msg, _) = handle.take_boxed::<T>()?;
                    return Ok(Execution::Pending(cb(msg)));
                }
                NodeSubscriptionCallback::AsyncBoxedWithMessageInfo(cb) => {
                    let (msg, msg_info) = handle.take_boxed::<T>()?;
                    return Ok(Execution::Pending(cb(msg, msg_info)));
                }
                NodeSubscriptionCallback::AsyncLoaned(cb) => {
                    let (msg, _) = handle.take_loaned::<T>()?;
                    return Ok(Execution::Pending(cb(msg)));
                }
                NodeSubscriptionCallback::AsyncLoanedWithMessageInfo(cb) => {
                    let (msg, msg_info) = handle.take_loaned::<T>()?;
                    return Ok(Execution::Pending(cb(msg, msg_info)));
                }
            }

            Ok(Execution::Ran)
        };

        Execution::from_take(evaluate())
    }
}

/// A message that waits until the callback can run. The callback can be replaced until
/// then, so the message may have to be converted to what the new one wants.
pub(super) enum TakenMessage<T: Message> {
    Owned(T),
    Loaned(ReadOnlyLoanedMessage<T>),
}

impl<T: Message> TakenMessage<T> {
    pub(super) fn take(
        handle: &Arc<SubscriptionHandle>,
        takes_loan: bool,
    ) -> Result<(Self, MessageInfo), RclrsError> {
        if takes_loan {
            let (message, info) = handle.take_loaned::<T>()?;

            return Ok((Self::Loaned(message), info));
        }

        let (message, info) = handle.take::<T>()?;

        Ok((Self::Owned(message), info))
    }

    fn into_owned(self) -> T {
        match self {
            Self::Owned(message) => message,
            Self::Loaned(message) => T::from_rmw_message((*message).clone()),
        }
    }

    fn into_loaned(self) -> ReadOnlyLoanedMessage<T> {
        match self {
            Self::Owned(message) => ReadOnlyLoanedMessage::from_owned(message),
            Self::Loaned(message) => message,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ros_env::test_msgs::msg;
    use std::sync::mpsc::channel;

    /// A queued message still arrives if the callback is replaced by one that wants
    /// another form of it.
    #[test]
    fn taken_messages_fit_every_callback() {
        let message = || msg::Strings {
            string_value: "hello".into(),
            ..Default::default()
        };
        let loaned = || TakenMessage::Loaned(ReadOnlyLoanedMessage::from_owned(message()));
        let info = || {
            // SAFETY: Getting a zero-initialized value is always safe.
            MessageInfo::from_rmw_message_info(&unsafe {
                crate::rcl_bindings::rmw_get_zero_initialized_message_info()
            })
        };
        let (sender, received) = channel::<String>();

        let regular = sender.clone();
        let boxed = sender.clone();
        let mut callbacks = [
            NodeSubscriptionCallback::SyncRegular(Box::new(move |message: msg::Strings| {
                regular.send(message.string_value).unwrap()
            })),
            NodeSubscriptionCallback::SyncBoxed(Box::new(move |message: Box<msg::Strings>| {
                boxed.send(message.string_value).unwrap()
            })),
            NodeSubscriptionCallback::SyncLoaned(Box::new(
                move |message: ReadOnlyLoanedMessage<msg::Strings>| {
                    sender.send(message.string_value.to_string()).unwrap()
                },
            )),
        ];
        for callback in &mut callbacks {
            callback.run(TakenMessage::Owned(message()), info());
            callback.run(loaned(), info());
        }

        drop(callbacks);
        assert_eq!(received.iter().collect::<Vec<_>>(), ["hello"; 6]);
    }
}
