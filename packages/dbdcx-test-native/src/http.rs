//! The interface `dbdcx:runtime/http` on wasmtime, on the host core's `HttpTable`. The scheduler of the host core takes
//! the started requests and sends them.

use std::sync::{Arc, Mutex};

use dbdcx_test_core::http::RawRequest;
pub use dbdcx_test_core::{HttpRequest, HttpResponse, HttpTable};
use wasmtime::{Linker, Result};

use crate::Heap;

/// Defines the functions of `dbdcx:runtime/http` on a table.
pub(crate) fn define(linker: &mut Linker<()>, heap: &Heap, table: &Arc<Mutex<HttpTable>>) -> Result<()> {
    const MODULE: &str = dbdcx_test_core::interfaces::runtime::http::INTERFACE;

    let (h, t) = (heap.clone(), table.clone());
    linker.func_wrap(
        MODULE,
        "start",
        move |m: u32,
              ml: u32,
              u: u32,
              ul: u32,
              h_: u32,
              hl: u32,
              has_body: u32,
              b: u32,
              bl: u32,
              has_secret: u32,
              s: u32,
              result: u32|
              -> Result<()> {
            let request = RawRequest {
                method: (m, ml),
                url: (u, ul),
                headers: (h_, hl),
                body: (has_body, b, bl),
                secret: (has_secret, s),
            };
            Ok(t.lock().unwrap().start(&h, request, result)?)
        },
    )?;
    let (h, t) = (heap.clone(), table.clone());
    linker.func_wrap(
        MODULE,
        "get-response",
        move |id: u32, headers: u32, length: u32, result: u32| -> Result<()> {
            Ok(t.lock().unwrap().get_response(&h, id, (headers, length), result)?)
        },
    )?;
    let (h, t) = (heap.clone(), table.clone());
    linker.func_wrap(
        MODULE,
        "read-body",
        move |id: u32, into: u32, length: u32, result: u32| -> Result<()> {
            Ok(t.lock().unwrap().read_body(&h, id, (into, length), result)?)
        },
    )?;
    let t = table.clone();
    linker.func_wrap(MODULE, "close", move |id: u32| t.lock().unwrap().close(id))?;
    Ok(())
}
