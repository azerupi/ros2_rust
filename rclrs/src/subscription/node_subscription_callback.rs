use rosidl_runtime_rs::Message;

use super::{MessageInfo, SubscriptionHandle};
use crate::{RclrsError, ReadOnlyLoanedMessage};

use futures::future::BoxFuture;

use std::sync::Arc;

/// An enum capturing the various possible function signatures for subscription callbacks
/// that belong directly to a node.
///
/// The correct enum variant is deduced by the [`IntoNodeSubscriptionCallback`][1] or
/// [`IntoAsyncSubscriptionCallback`][2] trait.
///
/// [1]: crate::IntoNodeSubscriptionCallback
/// [2]: crate::IntoAsyncSubscriptionCallback
pub enum NodeSubscriptionCallback<T: Message> {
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
    /// The form in which the callback wants its messages.
    pub(super) fn message_form(&self) -> MessageForm {
        match self {
            Self::SyncRegular(_)
            | Self::SyncRegularWithMessageInfo(_)
            | Self::AsyncRegular(_)
            | Self::AsyncRegularWithMessageInfo(_) => MessageForm::Owned,
            Self::SyncBoxed(_)
            | Self::SyncBoxedWithMessageInfo(_)
            | Self::AsyncBoxed(_)
            | Self::AsyncBoxedWithMessageInfo(_) => MessageForm::Boxed,
            Self::SyncLoaned(_)
            | Self::SyncLoanedWithMessageInfo(_)
            | Self::AsyncLoaned(_)
            | Self::AsyncLoanedWithMessageInfo(_) => MessageForm::Loaned,
        }
    }

    /// Run the callback for a message. An async callback returns the future that has to
    /// run afterwards.
    pub(super) fn run(
        &mut self,
        message: TakenMessage<T>,
        info: MessageInfo,
    ) -> Option<BoxFuture<'static, ()>> {
        match self {
            Self::SyncRegular(cb) => cb(message.into_owned()),
            Self::SyncRegularWithMessageInfo(cb) => cb(message.into_owned(), info),
            Self::SyncBoxed(cb) => cb(message.into_boxed()),
            Self::SyncBoxedWithMessageInfo(cb) => cb(message.into_boxed(), info),
            Self::SyncLoaned(cb) => cb(message.into_loaned()),
            Self::SyncLoanedWithMessageInfo(cb) => cb(message.into_loaned(), info),
            Self::AsyncRegular(cb) => return Some(cb(message.into_owned())),
            Self::AsyncRegularWithMessageInfo(cb) => return Some(cb(message.into_owned(), info)),
            Self::AsyncBoxed(cb) => return Some(cb(message.into_boxed())),
            Self::AsyncBoxedWithMessageInfo(cb) => return Some(cb(message.into_boxed(), info)),
            Self::AsyncLoaned(cb) => return Some(cb(message.into_loaned())),
            Self::AsyncLoanedWithMessageInfo(cb) => return Some(cb(message.into_loaned(), info)),
        }

        None
    }
}

/// The form in which a callback gets its messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum MessageForm {
    Owned,
    Boxed,
    /// Loaned from the middleware.
    Loaned,
}

/// A message that waits until the callback can run. The callback can be replaced until
/// then, so the message may have to be converted to what the new one wants.
pub(super) enum TakenMessage<T: Message> {
    Owned(T),
    Boxed(Box<T>),
    Loaned(ReadOnlyLoanedMessage<T>),
}

impl<T: Message> TakenMessage<T> {
    pub(super) fn take(
        handle: &Arc<SubscriptionHandle>,
        form: MessageForm,
    ) -> Result<(Self, MessageInfo), RclrsError> {
        match form {
            MessageForm::Owned => {
                let (message, info) = handle.take::<T>()?;
                Ok((Self::Owned(message), info))
            }
            MessageForm::Boxed => {
                let (message, info) = handle.take_boxed::<T>()?;
                Ok((Self::Boxed(message), info))
            }
            MessageForm::Loaned => {
                let (message, info) = handle.take_loaned::<T>()?;
                Ok((Self::Loaned(message), info))
            }
        }
    }

    fn into_owned(self) -> T {
        match self {
            Self::Owned(message) => message,
            Self::Boxed(message) => *message,
            Self::Loaned(message) => T::from_rmw_message((*message).clone()),
        }
    }

    fn into_boxed(self) -> Box<T> {
        match self {
            Self::Boxed(message) => message,
            other => Box::new(other.into_owned()),
        }
    }

    fn into_loaned(self) -> ReadOnlyLoanedMessage<T> {
        match self {
            Self::Owned(message) => ReadOnlyLoanedMessage::from_owned(message),
            Self::Boxed(message) => ReadOnlyLoanedMessage::from_owned(*message),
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
            callback.run(TakenMessage::Boxed(Box::new(message())), info());
            callback.run(loaned(), info());
        }

        drop(callbacks);
        assert_eq!(received.iter().collect::<Vec<_>>(), ["hello"; 9]);
    }
}
