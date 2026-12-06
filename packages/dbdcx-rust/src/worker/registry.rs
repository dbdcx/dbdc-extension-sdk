//! Handle registries in the shared heap. Handles are slot indexes + 1, so 0 is never valid.

use std::sync::{Mutex, MutexGuard};

enum Slot<T> {
    Free,
    /// Checked out by an operation in flight; reserved until put back or released.
    Taken,
    Occupied(T),
}

/// A registry of values by handle, usable from every instance.
pub(crate) struct Registry<T> {
    slots: Mutex<Vec<Slot<T>>>,
}

impl<T> Registry<T> {
    pub(crate) const fn new() -> Self {
        Self {
            slots: Mutex::new(Vec::new()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Vec<Slot<T>>> {
        self.slots.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn index(handle: u32) -> Option<usize> {
        (handle as usize).checked_sub(1)
    }

    pub(crate) fn insert(&self, value: T) -> u32 {
        let mut slots = self.lock();
        let index = match slots.iter().position(|slot| matches!(slot, Slot::Free)) {
            Some(index) => {
                slots[index] = Slot::Occupied(value);
                index
            }
            None => {
                slots.push(Slot::Occupied(value));
                slots.len() - 1
            }
        };
        index as u32 + 1
    }

    /// Checks a value out; the slot stays reserved for `put_back` or `release`.
    pub(crate) fn take(&self, handle: u32) -> Option<T> {
        let mut slots = self.lock();
        let slot = slots.get_mut(Self::index(handle)?)?;
        match std::mem::replace(slot, Slot::Taken) {
            Slot::Occupied(value) => Some(value),
            other => {
                *slot = other;
                None
            }
        }
    }

    pub(crate) fn put_back(&self, handle: u32, value: T) {
        let mut slots = self.lock();
        if let Some(slot) = Self::index(handle).and_then(|i| slots.get_mut(i)) {
            *slot = Slot::Occupied(value);
        }
    }

    /// Frees a checked-out slot.
    pub(crate) fn release(&self, handle: u32) {
        let mut slots = self.lock();
        if let Some(slot @ Slot::Taken) = Self::index(handle).and_then(|i| slots.get_mut(i)) {
            *slot = Slot::Free;
        }
    }

    /// Removes an occupied value.
    pub(crate) fn remove(&self, handle: u32) -> Option<T> {
        self.take(handle).inspect(|_| self.release(handle))
    }

    /// Runs `f` on an occupied value.
    pub(crate) fn with<R>(&self, handle: u32, f: impl FnOnce(&mut T) -> R) -> Option<R> {
        let mut slots = self.lock();
        match slots.get_mut(Self::index(handle)?)? {
            Slot::Occupied(value) => Some(f(value)),
            _ => None,
        }
    }
}
