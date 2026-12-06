//! The import of `dbdcx:worker/secrets` on wasmtime, on the host core's `SecretTable`.

use std::sync::{Arc, Mutex};

use dbdcx_test_core::SecretTable;
use wasmtime::{Linker, Result};

use crate::Heap;

/// Defines the import of `dbdcx:worker/secrets` on a table.
pub(crate) fn define(linker: &mut Linker<()>, heap: &Heap, table: &Arc<Mutex<SecretTable>>) -> Result<()> {
    let (heap, table) = (heap.clone(), table.clone());
    linker.func_wrap(
        "dbdcx:worker/secrets",
        "read",
        move |binding: u32, fp: u32, fl: u32, up: u32, ul: u32, value: u32, capacity: u32, value_len: u32| -> i32 {
            let table = table.lock().unwrap();
            table.read(&heap, binding, (fp, fl), (up, ul), value, capacity, value_len)
        },
    )?;
    Ok(())
}
