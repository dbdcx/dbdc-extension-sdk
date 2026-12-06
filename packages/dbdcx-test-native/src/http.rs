//! The imports of `dbdcx:worker/http` on wasmtime, on the host core's `HttpTable`. The scheduler of the host core
//! takes the started requests and sends them.

use std::sync::{Arc, Mutex};

pub use dbdcx_test_core::{HttpRequest, HttpResponse, HttpTable};
use wasmtime::{Linker, Result};

use crate::Heap;

/// Defines the imports of `dbdcx:worker/http` on a table.
pub(crate) fn define(linker: &mut Linker<()>, heap: &Heap, table: &Arc<Mutex<HttpTable>>) -> Result<()> {
    const MODULE: &str = "dbdcx:worker/http";

    let (h, t) = (heap.clone(), table.clone());
    linker.func_wrap(
        MODULE,
        "start",
        move |secret: u32, mp: u32, ml: u32, up: u32, ul: u32, hp: u32, hl: u32, bp: u32, bl: u32| -> i64 {
            t.lock()
                .unwrap()
                .start(&h, secret, (mp, ml), (up, ul), (hp, hl), (bp, bl)) as i64
        },
    )?;
    for name in ["ready", "body_ready"] {
        let t = table.clone();
        linker.func_wrap(MODULE, name, move |request: u32| -> i32 {
            t.lock().unwrap().ready(request)
        })?;
    }
    for name in ["subscribe_response", "subscribe_body"] {
        let t = table.clone();
        linker.func_wrap(MODULE, name, move |request: u32| -> i32 {
            t.lock().unwrap().subscribe(request)
        })?;
    }
    linker.func_wrap(MODULE, "pollable_drop", |_: u32| {})?;
    let (h, t) = (heap.clone(), table.clone());
    linker.func_wrap(
        MODULE,
        "take_response",
        move |request: u32, status: u32, headers: u32, capacity: u32, headers_len: u32, body: u32| -> i32 {
            t.lock()
                .unwrap()
                .take_response(&h, request, status, headers, capacity, headers_len, body)
        },
    )?;
    let (h, t) = (heap.clone(), table.clone());
    linker.func_wrap(
        MODULE,
        "read_body",
        move |request: u32, destination: u32, capacity: u32, read: u32| -> i32 {
            t.lock().unwrap().read_body(&h, request, destination, capacity, read)
        },
    )?;
    let t = table.clone();
    linker.func_wrap(MODULE, "drop", move |request: u32| {
        t.lock().unwrap().drop_request(request)
    })?;
    Ok(())
}
