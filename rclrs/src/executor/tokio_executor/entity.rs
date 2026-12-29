//! The entities of a pump, which the user can drop at any time.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock, Weak},
};

use super::{pump::PumpShared, source::Source};
use crate::{OnReadyHandle, Waitable};

/// The entities of a pump.
#[derive(Default)]
pub(super) struct Entities {
    pub(super) cells: HashMap<u64, Arc<EntityCell>>,
    last_id: u64,
    /// No more entities will be added by the channel.
    pub(super) is_sealed: bool,
    /// The pump is gone.
    is_closed: bool,
}

impl Entities {
    pub(super) fn next_id(&mut self) -> u64 {
        self.last_id += 1;

        self.last_id
    }

    /// Returns `false` if the pump is gone.
    pub(super) fn insert(&mut self, cell: &Arc<EntityCell>) -> bool {
        if !self.is_closed {
            self.cells.insert(cell.id, Arc::clone(cell));
        }

        !self.is_closed
    }

    pub(super) fn is_finished(&self) -> bool {
        self.is_sealed && self.cells.is_empty()
    }

    pub(super) fn close(&mut self) -> Vec<Arc<EntityCell>> {
        self.is_closed = true;

        self.cells.drain().map(|(_, cell)| cell).collect()
    }
}

/// An entity that belongs to a pump.
///
/// The user can drop the entity from any thread. The thread that does so also cleans
/// up here, instead of leaving that to a pump that may not run for a long time. Only
/// if a callback of the entity is running at that moment, the pump finishes the job
/// when it returns.
pub(super) struct EntityCell {
    pub(super) id: u64,
    pub(super) pump: Weak<PumpShared>,
    pub(super) state: Mutex<EntityState>,
    /// Keeps the callback of the middleware registered.
    pub(super) on_ready: Mutex<Option<Box<dyn OnReadyHandle>>>,
    /// The timer thread only has a weak reference.
    pub(super) sources: OnceLock<Vec<Arc<Source>>>,
}

impl EntityCell {
    /// Take the entity out to run it.
    pub(super) fn take(&self) -> Option<Waitable> {
        let mut state = self.state.lock().unwrap();
        match std::mem::replace(&mut *state, EntityState::Running) {
            EntityState::Idle(waitable) => Some(waitable),
            other => {
                *state = other;
                None
            }
        }
    }

    fn put_back(&self, waitable: Waitable) {
        let mut state = self.state.lock().unwrap();
        if matches!(*state, EntityState::Running) {
            *state = EntityState::Idle(waitable);
        } else {
            // It was retired while it ran. Drop it without the lock.
            drop(state);
            drop(waitable);
        }
    }

    /// Stop everything that could make this entity ready and drop it.
    pub(super) fn retire(&self) {
        let on_ready = self.on_ready.lock().unwrap().take();
        drop(on_ready);

        let state = {
            let mut state = self.state.lock().unwrap();
            std::mem::replace(&mut *state, EntityState::Retired)
        };
        drop(state);

        if let Some(pump) = self.pump.upgrade() {
            pump.remove_entity(self.id);
        }
    }
}

pub(super) enum EntityState {
    /// Nothing is running.
    Idle(Waitable),
    /// The pump has taken the entity, or it is still being set up.
    Running,
    /// The user dropped the entity.
    Retired,
}

/// An entity whose callback may be running. Goes back into its cell when dropped.
pub(super) struct RunningEntity<'a> {
    pub(super) cell: &'a EntityCell,
    pub(super) waitable: Option<Waitable>,
}

impl Drop for RunningEntity<'_> {
    fn drop(&mut self) {
        if let Some(waitable) = self.waitable.take() {
            self.cell.put_back(waitable);
        }
    }
}
