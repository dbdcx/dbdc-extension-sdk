//! The interface `dbdcx:runtime/heap`.

use super::{memory, task};
use crate::bindings::exports::dbdcx::runtime::heap::Guest;
use crate::functions::Extension;

impl<E: Extension> Guest for E {
    fn alloc(size: u32) -> u32 {
        memory::allocate(size as usize).unwrap_or(0)
    }

    fn free(address: u32) {
        memory::free(address)
    }

    fn yield_flag() -> u32 {
        task::yield_flag_address()
    }
}
