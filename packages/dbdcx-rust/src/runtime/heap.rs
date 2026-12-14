//! The interface `dbdcx:runtime/heap`.

use super::memory;
use crate::bindings::exports::dbdcx::runtime::heap::Guest;
use crate::functions::Extension;

impl<E: Extension> Guest for E {
    fn alloc(size: u32) -> u32 {
        memory::allocate(size as usize).unwrap_or(0)
    }

    fn free(address: u32) {
        memory::free(address)
    }
}
