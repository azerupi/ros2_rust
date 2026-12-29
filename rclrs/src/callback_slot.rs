use std::{
    ops::{Deref, DerefMut},
    sync::{Mutex, MutexGuard, PoisonError},
};

/// Holds the user callback of an entity.
///
/// The callback is taken out of the slot while it runs, so user code never runs
/// with the slot locked. That gives two guarantees that a plain `Mutex` does not:
///
/// - A callback can replace itself, for example by calling `set_callback` on its
///   own subscription, without a deadlock.
/// - A panicking callback goes back into the slot instead of poisoning it, so the
///   entity keeps working if the panic is caught.
pub(crate) struct CallbackSlot<C> {
    /// `None` only while the callback is running.
    callback: Mutex<Option<C>>,
    /// Held by a task while it runs the callback, see [`Self::run_in_turn`].
    turn: futures::lock::Mutex<()>,
}

impl<C> CallbackSlot<C> {
    pub(crate) fn new(callback: C) -> Self {
        Self {
            callback: Mutex::new(Some(callback)),
            turn: futures::lock::Mutex::new(()),
        }
    }

    /// Replace the callback. If the previous one is running right now it finishes
    /// its current run and is dropped afterwards, and this returns `None`.
    pub(crate) fn set(&self, callback: C) -> Option<C> {
        self.lock().replace(callback)
    }

    /// Take the callback out to run it. Returns `None` if it is already running.
    pub(crate) fn take(&self) -> Option<RunningCallback<'_, C>> {
        let callback = self.lock().take()?;

        Some(RunningCallback {
            slot: self,
            callback: Some(callback),
        })
    }

    /// Run the callback as soon as no other caller of this function does. Tasks that
    /// already took an item use this, because they would lose it if they gave up.
    /// Returns `None` if [`Self::take`] is used at the same time.
    pub(crate) async fn run_in_turn<R>(&self, run: impl FnOnce(&mut C) -> R) -> Option<R> {
        let _turn = self.turn.lock().await;
        let mut callback = self.take()?;

        Some(run(&mut callback))
    }

    fn lock(&self) -> MutexGuard<'_, Option<C>> {
        // No user code runs while the lock is held, so the value is always whole.
        self.callback.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A callback that was taken out of its [`CallbackSlot`] to run. Dropping this puts
/// the callback back, also during a panic, unless it was replaced in the meantime.
pub(crate) struct RunningCallback<'a, C> {
    slot: &'a CallbackSlot<C>,
    /// `Some` until the drop.
    callback: Option<C>,
}

impl<C> Deref for RunningCallback<'_, C> {
    type Target = C;

    fn deref(&self) -> &C {
        self.callback.as_ref().expect("only empty during drop")
    }
}

impl<C> DerefMut for RunningCallback<'_, C> {
    fn deref_mut(&mut self) -> &mut C {
        self.callback.as_mut().expect("only empty during drop")
    }
}

impl<C> Drop for RunningCallback<'_, C> {
    fn drop(&mut self) {
        let mut current = self.slot.lock();
        if current.is_none() {
            *current = self.callback.take();
        }

        // A replaced callback is dropped with the remaining fields, after the lock
        // is released. Its captured values may do anything when they are dropped.
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::panic::{catch_unwind, AssertUnwindSafe};

    #[test]
    fn callback_returns_to_the_slot() {
        let slot = CallbackSlot::new(1);
        *slot.take().unwrap() += 1;
        assert_eq!(*slot.take().unwrap(), 2);
    }

    #[test]
    fn callback_can_be_replaced_while_running() {
        let slot = CallbackSlot::new(1);
        let running = slot.take().unwrap();
        assert!(slot.take().is_none());
        assert_eq!(slot.set(5), None);
        drop(running);
        assert_eq!(*slot.take().unwrap(), 5);
    }

    #[test]
    fn callback_survives_a_panic() {
        let slot = CallbackSlot::new(1);
        let result = catch_unwind(AssertUnwindSafe(|| {
            let _running = slot.take();
            panic!("expected panic of this test");
        }));
        assert!(result.is_err());
        assert_eq!(*slot.take().unwrap(), 1);
    }

    #[test]
    fn replaced_callback_is_dropped_without_the_lock() {
        /// Uses the slot when dropped, which deadlocks if the lock is still held.
        struct UsesSlotOnDrop<'a>(Option<&'a CallbackSlot<UsesSlotOnDrop<'a>>>);

        impl Drop for UsesSlotOnDrop<'_> {
            fn drop(&mut self) {
                if let Some(slot) = self.0 {
                    assert!(slot.take().is_some());
                }
            }
        }

        let slot = Box::leak(Box::new(CallbackSlot::new(UsesSlotOnDrop(None))));
        let slot = &*slot;
        drop(slot.set(UsesSlotOnDrop(Some(slot))));

        let running = slot.take().unwrap();
        slot.set(UsesSlotOnDrop(None));
        drop(running);
    }
}
