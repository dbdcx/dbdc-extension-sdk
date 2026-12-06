//! The imports of `dbdcx:worker/http` on wasmtime, on the host core's `HttpTable`.
//!
//! Two ways to send requests: `serve` sends each request as soon as the guest starts it, on a tokio runtime, for the
//! threaded scheduler; without it, started requests stay in the table for the coroutine scheduler to send.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

pub use dbdcx_testhost_core::{HttpRequest, HttpResponse, HttpTable};
use tokio::sync::watch;
use wasmtime::{Linker, Result};

use crate::Heap;

/// Answers requests natively, e.g. a mock server or a real client.
pub type Handler = Arc<dyn Fn(HttpRequest) -> Pin<Box<dyn Future<Output = HttpResponse> + Send>> + Send + Sync>;

/// The requests of a worker and, optionally, the service that sends them.
#[derive(Default)]
pub struct HttpHost {
    table: Arc<Mutex<HttpTable>>,
    service: Mutex<Option<(tokio::runtime::Handle, Handler)>>,
    ready: Mutex<HashMap<u32, watch::Receiver<bool>>>,
}

impl HttpHost {
    /// Sends every request as soon as it starts, with a handler on a tokio runtime.
    pub fn serve(&self, runtime: tokio::runtime::Handle, handler: Handler) {
        *self.service.lock().unwrap() = Some((runtime, handler));
    }

    /// The table, for the coroutine scheduler and for inspection.
    pub fn table(&self) -> &Arc<Mutex<HttpTable>> {
        &self.table
    }

    /// Waits natively until a served request is ready; resolves at once for others.
    pub fn ready(&self, request: u32) -> impl Future<Output = ()> + Send + 'static {
        let receiver = self.ready.lock().unwrap().get(&request).cloned();
        async move {
            if let Some(mut receiver) = receiver {
                let _ = receiver.wait_for(|ready| *ready).await;
            }
        }
    }

    pub fn max_in_flight(&self) -> usize {
        self.table.lock().unwrap().max_pending()
    }

    pub fn live(&self) -> usize {
        self.table.lock().unwrap().live()
    }

    pub fn dropped(&self) -> usize {
        self.table.lock().unwrap().dropped()
    }

    /// Sends the started requests if a service is set.
    fn send_started(&self) {
        let Some((runtime, handler)) = self.service.lock().unwrap().clone() else {
            return;
        };
        for (id, request) in self.table.lock().unwrap().take_started() {
            let (sender, receiver) = watch::channel(false);
            self.ready.lock().unwrap().insert(id, receiver);
            let (table, handler) = (self.table.clone(), handler.clone());
            runtime.spawn(async move {
                let response = handler(request).await;
                table.lock().unwrap().complete(id, response);
                let _ = sender.send(true);
            });
        }
    }
}

/// Defines the imports of `dbdcx:worker/http`.
pub(crate) fn define(linker: &mut Linker<()>, heap: &Heap, host: &Arc<HttpHost>) -> Result<()> {
    const MODULE: &str = "dbdcx:worker/http";

    let (h, s) = (heap.clone(), host.clone());
    linker.func_wrap(
        MODULE,
        "start",
        move |secret: u32, mp: u32, ml: u32, up: u32, ul: u32, hp: u32, hl: u32, bp: u32, bl: u32| -> i64 {
            let id = s
                .table
                .lock()
                .unwrap()
                .start(&h, secret, (mp, ml), (up, ul), (hp, hl), (bp, bl));
            s.send_started();
            id as i64
        },
    )?;
    for name in ["ready", "body_ready"] {
        let s = host.clone();
        linker.func_wrap(MODULE, name, move |request: u32| -> i32 {
            s.table.lock().unwrap().ready(request)
        })?;
    }
    for name in ["subscribe_response", "subscribe_body"] {
        let s = host.clone();
        linker.func_wrap(MODULE, name, move |request: u32| -> i32 {
            s.table.lock().unwrap().subscribe(request)
        })?;
    }
    linker.func_wrap(MODULE, "pollable_drop", |_: u32| {})?;
    let (h, s) = (heap.clone(), host.clone());
    linker.func_wrap(
        MODULE,
        "take_response",
        move |request: u32, status: u32, headers: u32, capacity: u32, headers_len: u32, body: u32| -> i32 {
            s.table
                .lock()
                .unwrap()
                .take_response(&h, request, status, headers, capacity, headers_len, body)
        },
    )?;
    let (h, s) = (heap.clone(), host.clone());
    linker.func_wrap(
        MODULE,
        "read_body",
        move |request: u32, destination: u32, capacity: u32, read: u32| -> i32 {
            s.table
                .lock()
                .unwrap()
                .read_body(&h, request, destination, capacity, read)
        },
    )?;
    let s = host.clone();
    linker.func_wrap(MODULE, "drop", move |request: u32| {
        s.table.lock().unwrap().drop_request(request);
        s.ready.lock().unwrap().remove(&request);
    })?;
    Ok(())
}
