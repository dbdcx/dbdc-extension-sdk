//! The interface `dbdcx:runtime/external-sources` on wasmtime, on the host core's `ExternalSourceTable`.

use std::sync::{Arc, Mutex};

use dbdcx_test_core::ExternalSourceTable;
use wasmtime::{Linker, Result};

use crate::Heap;

/// Defines the functions of `dbdcx:runtime/external-sources` on a table.
pub(crate) fn define(linker: &mut Linker<()>, heap: &Heap, table: &Arc<Mutex<ExternalSourceTable>>) -> Result<()> {
    const MODULE: &str = dbdcx_test_core::interfaces::runtime::external_sources::INTERFACE;

    let t = table.clone();
    linker.func_wrap(MODULE, "open-random-reader", move |binding: u32, index: u32| {
        t.lock().unwrap().open_random_reader(binding, index)
    })?;
    let t = table.clone();
    linker.func_wrap(MODULE, "open-stream-reader", move |binding: u32, index: u32| {
        t.lock().unwrap().open_stream_reader(binding, index)
    })?;
    for resource in ["random-reader", "stream-reader"] {
        let (h, t) = (heap.clone(), table.clone());
        let name = format!("[method]{resource}.opened");
        linker.func_wrap(MODULE, &name, move |reader: u32, result: u32| -> Result<()> {
            Ok(t.lock().unwrap().opened(&h, reader, result)?)
        })?;
    }
    let (h, t) = (heap.clone(), table.clone());
    linker.func_wrap(
        MODULE,
        "[method]random-reader.size",
        move |reader: u32, result: u32| -> Result<()> { Ok(t.lock().unwrap().size(&h, reader, result)?) },
    )?;
    let t = table.clone();
    linker.func_wrap(
        MODULE,
        "[method]random-reader.start-read",
        move |reader: u32, offset: u64, length: u32| -> Result<u32> {
            Ok(t.lock().unwrap().start_read(reader, offset, length)?)
        },
    )?;
    let (h, t) = (heap.clone(), table.clone());
    linker.func_wrap(
        MODULE,
        "[method]pending-read.get",
        move |read: u32, into: u32, length: u32, result: u32| -> Result<()> {
            Ok(t.lock().unwrap().get_read(&h, read, (into, length), result)?)
        },
    )?;
    let (h, t) = (heap.clone(), table.clone());
    linker.func_wrap(
        MODULE,
        "[method]stream-reader.next",
        move |stream: u32, into: u32, length: u32, result: u32| -> Result<()> {
            Ok(t.lock().unwrap().next(&h, stream, (into, length), result)?)
        },
    )?;
    let t = table.clone();
    linker.func_wrap(
        MODULE,
        "[method]stream-reader.start-skip",
        move |stream: u32, length: u64| -> Result<u32> { Ok(t.lock().unwrap().start_skip(stream, length)?) },
    )?;
    let (h, t) = (heap.clone(), table.clone());
    linker.func_wrap(
        MODULE,
        "[method]pending-skip.get",
        move |skip: u32, result: u32| -> Result<()> { Ok(t.lock().unwrap().get_skip(&h, skip, result)?) },
    )?;
    for resource in ["random-reader", "pending-read", "stream-reader", "pending-skip"] {
        let t = table.clone();
        let name = format!("[resource-drop]{resource}");
        linker.func_wrap(MODULE, &name, move |handle: u32| t.lock().unwrap().release(handle))?;
    }
    Ok(())
}
