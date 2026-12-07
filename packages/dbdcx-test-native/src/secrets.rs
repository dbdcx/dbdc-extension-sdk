//! The interface `dbdcx:runtime/secrets` on wasmtime, on the host core's `SecretTable`.

use std::sync::{Arc, Mutex};

use dbdcx_test_core::SecretTable;
use wasmtime::{Linker, Result};

use crate::Heap;

/// Defines the function of `dbdcx:runtime/secrets` on a table.
pub(crate) fn define(linker: &mut Linker<()>, heap: &Heap, table: &Arc<Mutex<SecretTable>>) -> Result<()> {
    let (heap, table) = (heap.clone(), table.clone());
    linker.func_wrap(
        dbdcx_test_core::interfaces::runtime::secrets::INTERFACE,
        "read",
        move |binding: u32,
              f: u32,
              fl: u32,
              has_url: u32,
              u: u32,
              ul: u32,
              into: u32,
              length: u32,
              result: u32|
              -> Result<()> {
            let table = table.lock().unwrap();
            Ok(table.read(&heap, binding, (f, fl), (has_url, u, ul), (into, length), result)?)
        },
    )?;
    Ok(())
}
