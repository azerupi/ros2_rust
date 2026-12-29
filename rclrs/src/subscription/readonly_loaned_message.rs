use std::{ops::Deref, sync::Arc};

use rosidl_runtime_rs::Message;

use crate::{rcl_bindings::*, subscription::SubscriptionHandle, ToResult};

/// A message that is owned by the middleware, loaned out for reading.
///
/// It dereferences to a `&T::RmwMsg`. That is, if `T` is already an RMW-native
/// message, it's the same as `&T`, and otherwise it's the corresponding RMW-native
/// message.
///
/// This type may be used in subscription callbacks to receive a message. The
/// loan is returned by dropping the `ReadOnlyLoanedMessage`.
pub struct ReadOnlyLoanedMessage<T>
where
    T: Message,
{
    pub(super) msg_ptr: *const T::RmwMsg,
    /// `None` if the message was not loaned after all, then `msg_ptr` is from a [`Box`].
    pub(super) handle: Option<Arc<SubscriptionHandle>>,
}

impl<T: Message> ReadOnlyLoanedMessage<T> {
    /// Wrap a message that was already taken without a loan.
    pub(super) fn from_owned(message: T) -> Self {
        let message = T::into_rmw_message(std::borrow::Cow::Owned(message)).into_owned();

        Self {
            msg_ptr: Box::into_raw(Box::new(message)),
            handle: None,
        }
    }
}

impl<T> Deref for ReadOnlyLoanedMessage<T>
where
    T: Message,
{
    type Target = T::RmwMsg;
    fn deref(&self) -> &Self::Target {
        unsafe { &*self.msg_ptr }
    }
}

impl<T> Drop for ReadOnlyLoanedMessage<T>
where
    T: Message,
{
    fn drop(&mut self) {
        let Some(handle) = &self.handle else {
            // SAFETY: Without a handle the pointer is from `Box::into_raw`, and nothing uses
            // it after this.
            drop(unsafe { Box::from_raw(self.msg_ptr.cast_mut()) });
            return;
        };

        unsafe {
            rcl_return_loaned_message_from_subscription(&*handle.lock(), self.msg_ptr as *mut _)
                .ok()
                .unwrap();
        }
    }
}

// SAFETY: The functions accessing this type, including drop(), shouldn't care about the thread
// they are running in. Therefore, this type can be safely sent to another thread.
unsafe impl<T> Send for ReadOnlyLoanedMessage<T> where T: Message {}
// SAFETY: This type has no interior mutability, in fact it has no mutability at all.
unsafe impl<T> Sync for ReadOnlyLoanedMessage<T> where T: Message {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn traits() {
        use crate::test_helpers::*;
        use ros_env::test_msgs;

        assert_send::<ReadOnlyLoanedMessage<test_msgs::msg::rmw::BoundedSequences>>();
        assert_sync::<ReadOnlyLoanedMessage<test_msgs::msg::rmw::BoundedSequences>>();
    }
}
