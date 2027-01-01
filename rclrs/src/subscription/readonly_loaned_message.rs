use std::{ops::Deref, sync::Arc};

use rosidl_runtime_rs::Message;

use crate::{process_exit, rcl_bindings::*, subscription::SubscriptionHandle, ToResult};

/// A message that is owned by the middleware, loaned out for reading.
///
/// It dereferences to a `&T::RmwMsg`. That is, if `T` is already an RMW-native
/// message, it's the same as `&T`, and otherwise it's the corresponding RMW-native
/// message.
///
/// This type may be used in subscription callbacks to receive a message. The
/// loan is returned by dropping the `ReadOnlyLoanedMessage`.
///
/// Not every middleware can loan messages, and most of them only loan types of a
/// fixed size, without strings or sequences. In all other cases this contains a
/// copy of the message, so the callback works for every type.
pub struct ReadOnlyLoanedMessage<T>
where
    T: Message,
{
    message: LoanOrCopy<T>,
}

impl<T> ReadOnlyLoanedMessage<T>
where
    T: Message,
{
    /// # Safety
    ///
    /// `msg_ptr` must be a message that was loaned from the subscription of
    /// `handle` and not returned yet.
    pub(super) unsafe fn from_loan(
        msg_ptr: *const T::RmwMsg,
        handle: Arc<SubscriptionHandle>,
    ) -> Self {
        Self {
            message: LoanOrCopy::Loan { msg_ptr, handle },
        }
    }

    pub(super) fn from_copy(message: Box<T::RmwMsg>) -> Self {
        Self {
            message: LoanOrCopy::Copy(message),
        }
    }
}

impl<T> Deref for ReadOnlyLoanedMessage<T>
where
    T: Message,
{
    type Target = T::RmwMsg;
    fn deref(&self) -> &Self::Target {
        match &self.message {
            // SAFETY: The loan is only returned when this is dropped.
            LoanOrCopy::Loan { msg_ptr, .. } => unsafe { &**msg_ptr },
            LoanOrCopy::Copy(message) => message,
        }
    }
}

impl<T> Drop for ReadOnlyLoanedMessage<T>
where
    T: Message,
{
    fn drop(&mut self) {
        if let LoanOrCopy::Loan { msg_ptr, handle } = &self.message {
            let Some(_gate) = process_exit::try_enter() else {
                return;
            };
            // SAFETY: The message was loaned from this subscription, and it is
            // returned only once.
            unsafe {
                rcl_return_loaned_message_from_subscription(&*handle.lock(), *msg_ptr as *mut _)
                    .ok()
                    .unwrap();
            }
        }
    }
}

/// Where the contents of a [`ReadOnlyLoanedMessage`] are.
enum LoanOrCopy<T>
where
    T: Message,
{
    /// In memory of the middleware. The subscription has to stay alive until the
    /// loan is returned.
    Loan {
        msg_ptr: *const T::RmwMsg,
        handle: Arc<SubscriptionHandle>,
    },
    /// In our own memory.
    Copy(Box<T::RmwMsg>),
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
