//! The resources of an extension: typed handles, and the table that the host keeps of them.
//!
//! An extension represents a resource by an address in its heap. When it creates one, it asks the host for a handle
//! (`[resource-new]`), and returns the handle. The functions of a resource get the address. The extension trusts it, so
//! a host must only pass addresses from its table. All instances share the table, like the heap.

use std::marker::PhantomData;

use crate::canonical::{Layout, Lift};
use crate::{Error, Heap, Result};

/// A type of resource.
pub trait ResourceType: 'static {
    /// Its interface, e.g. `dbdcx:functions/execution@0.1.0`
    const INTERFACE: &'static str;
    const NAME: &'static str;
}

/// A handle of a resource. It is only a number, so using it after the resource was dropped is an error of the table.
pub struct Resource<R> {
    handle: u32,
    resource: PhantomData<fn() -> R>,
}

impl<R> Resource<R> {
    pub fn new(handle: u32) -> Self {
        Self {
            handle,
            resource: PhantomData,
        }
    }

    pub fn handle(&self) -> u32 {
        self.handle
    }
}

impl<R> Clone for Resource<R> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<R> Copy for Resource<R> {}

impl<R> PartialEq for Resource<R> {
    fn eq(&self, other: &Self) -> bool {
        self.handle == other.handle
    }
}

impl<R> Eq for Resource<R> {}

impl<R: ResourceType> std::fmt::Debug for Resource<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", R::NAME, self.handle)
    }
}

impl<R> Layout for Resource<R> {
    const SIZE: u32 = 4;
    const ALIGN: u32 = 4;
}

impl<R> Lift for Resource<R> {
    fn lift(heap: &dyn Heap, address: u32) -> Result<Self> {
        u32::lift(heap, address).map(Self::new)
    }
}

struct Entry {
    name: String,
    address: u32,
}

/// The resources of a runtime by handle; 0 is never a handle.
#[derive(Default)]
pub struct ResourceTable {
    entries: Vec<Option<Entry>>,
}

impl ResourceTable {
    /// `[resource-new]<name>(address) -> handle`
    pub fn insert(&mut self, name: &str, address: u32) -> u32 {
        let entry = Some(Entry {
            name: name.to_owned(),
            address,
        });
        match self.entries.iter().position(Option::is_none) {
            Some(index) => {
                self.entries[index] = entry;
                index as u32 + 1
            }
            None => {
                self.entries.push(entry);
                self.entries.len() as u32
            }
        }
    }

    fn index(handle: u32) -> Option<usize> {
        (handle as usize).checked_sub(1)
    }

    /// `[resource-rep]<name>(handle) -> address`, and what the host passes to the functions of the resource.
    pub fn address(&self, name: &str, handle: u32) -> Result<u32> {
        match Self::index(handle).and_then(|index| self.entries.get(index)?.as_ref()) {
            Some(entry) if entry.name == name => Ok(entry.address),
            Some(entry) => Err(Error::new(format!(
                "handle {handle} is of type {}, not {name}",
                entry.name
            ))),
            None => Err(Error::new(format!("there is no {name} {handle}"))),
        }
    }

    /// Removes a resource; returns the address for its destructor.
    pub fn remove(&mut self, name: &str, handle: u32) -> Result<u32> {
        let address = self.address(name, handle)?;
        if let Some(entry) = Self::index(handle).and_then(|index| self.entries.get_mut(index)) {
            *entry = None;
        }
        Ok(address)
    }

    /// The resources that are not dropped yet.
    pub fn live(&self) -> usize {
        self.entries.iter().flatten().count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handles_have_a_type_and_an_end() {
        let mut table = ResourceTable::default();
        let (operator, step) = (table.insert("operator", 64), table.insert("work-step", 128));
        assert_eq!(table.address("work-step", step), Ok(128));
        assert!(
            table
                .address("work-step", operator)
                .unwrap_err()
                .0
                .contains("of type operator")
        );
        assert!(table.address("operator", 0).is_err() && table.address("operator", 9).is_err());
        assert_eq!(table.remove("operator", operator), Ok(64));
        assert!(table.address("operator", operator).is_err() && table.remove("operator", operator).is_err());
        assert_eq!(table.live(), 1);
    }
}
