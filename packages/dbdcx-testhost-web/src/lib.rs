//! The test host in browsers: the host core of `dbdcx-testhost-core`, compiled to wasm32 with wasm-bindgen.
//!
//! JavaScript instantiates the extension's instances on one shared `WebAssembly.Memory` and passes them in as a
//! [`JsEngine`]. The host module drives them with the coroutine scheduler: every step is a call through JavaScript
//! into an instance; when nothing is ready the scheduler awaits the next `fetch`, which returns the thread to the
//! event loop. The extension's HTTP imports call back into this module (`http_*`), into one table per test.

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::sync::{LazyLock, Mutex};

use dbdcx_testhost_core::coroutine::{self, Options, Run, Transport};
use dbdcx_testhost_core::functions::{self, Kind, OP_WORK};
use dbdcx_testhost_core::{Engine, EngineExt, Error, Heap, HttpRequest, HttpResponse, HttpTable, Status};
use js_sys::{Array, Object, Promise, Reflect, Uint8Array, WebAssembly};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::{JsFuture, future_to_promise};

#[wasm_bindgen]
extern "C" {
    /// The extension's instances on one shared memory (extension.js).
    #[derive(Clone)]
    pub type JsEngine;

    #[wasm_bindgen(method, getter)]
    fn memory(this: &JsEngine) -> WebAssembly::Memory;

    #[wasm_bindgen(method, getter)]
    fn instances(this: &JsEngine) -> u32;

    #[wasm_bindgen(method, catch, js_name = callStep)]
    fn call_step(
        this: &JsEngine,
        instance: u32,
        operation: u32,
        handle: u32,
        input: u32,
        length: u32,
    ) -> std::result::Result<i32, JsValue>;

    #[wasm_bindgen(method, js_name = resultRecord)]
    fn result_record(this: &JsEngine, instance: u32) -> u32;

    #[wasm_bindgen(method, catch)]
    fn alloc(this: &JsEngine, instance: u32, size: u32) -> std::result::Result<u32, JsValue>;

    #[wasm_bindgen(method, catch)]
    fn free(this: &JsEngine, instance: u32, pointer: u32) -> std::result::Result<(), JsValue>;

    #[wasm_bindgen(method, js_name = yieldFlag)]
    fn yield_flag(this: &JsEngine, instance: u32) -> u32;

    /// Sends a request: resolves to `{status, body: Uint8Array}`.
    #[wasm_bindgen(method)]
    fn fetch(this: &JsEngine, method: &str, url: &str) -> Promise;
}

fn js_error(error: JsValue) -> Error {
    Error::new(error.as_string().unwrap_or_else(|| format!("{error:?}")))
}

/// The extension's memory, seen through fresh views: the buffer changes when the memory grows.
struct JsHeap(WebAssembly::Memory);

impl JsHeap {
    fn view(&self, offset: u32, length: u32) -> dbdcx_testhost_core::Result<Uint8Array> {
        let view = Uint8Array::new(&self.0.buffer());
        let end = offset
            .checked_add(length)
            .ok_or_else(|| Error::new("heap range overflows"))?;
        if end > view.length() {
            return Err(Error::new(format!(
                "heap range {offset}+{length} exceeds the heap of {} bytes",
                view.length()
            )));
        }
        Ok(view.subarray(offset, end))
    }
}

impl Heap for JsHeap {
    fn read(&self, offset: u32, length: u32) -> dbdcx_testhost_core::Result<Vec<u8>> {
        let mut bytes = vec![0; length as usize];
        self.view(offset, length)?.copy_to(&mut bytes);
        Ok(bytes)
    }

    fn write(&self, offset: u32, bytes: &[u8]) -> dbdcx_testhost_core::Result<()> {
        self.view(offset, bytes.len() as u32)?.copy_from(bytes);
        Ok(())
    }
}

/// The engine of the host core on top of the JavaScript instances.
struct WebEngine {
    js: JsEngine,
    heap: JsHeap,
}

impl WebEngine {
    fn new(js: JsEngine) -> Self {
        let heap = JsHeap(js.memory());
        Self { js, heap }
    }
}

impl Engine for WebEngine {
    fn heap(&self) -> &dyn Heap {
        &self.heap
    }

    fn instances(&self) -> usize {
        self.js.instances() as usize
    }

    fn call_step(
        &mut self,
        instance: usize,
        operation: u32,
        handle: u32,
        input: u32,
        length: u32,
    ) -> dbdcx_testhost_core::Result<i32> {
        self.js
            .call_step(instance as u32, operation, handle, input, length)
            .map_err(js_error)
    }

    fn result_record(&self, instance: usize) -> u32 {
        self.js.result_record(instance as u32)
    }

    fn alloc(&mut self, instance: usize, size: u32) -> dbdcx_testhost_core::Result<u32> {
        self.js.alloc(instance as u32, size).map_err(js_error)
    }

    fn free(&mut self, instance: usize, pointer: u32) -> dbdcx_testhost_core::Result<()> {
        self.js.free(instance as u32, pointer).map_err(js_error)
    }

    fn yield_flag(&self, instance: usize) -> u32 {
        self.js.yield_flag(instance as u32)
    }
}

/// HTTP through the engine's `fetch`.
struct FetchTransport(JsEngine);

impl Transport for FetchTransport {
    fn send(&self, request: HttpRequest) -> Pin<Box<dyn Future<Output = HttpResponse>>> {
        let promise = self.0.fetch(&request.method, &request.url);
        Box::pin(async move {
            let Ok(response) = JsFuture::from(promise).await else {
                return HttpResponse {
                    status: 599,
                    ..HttpResponse::default()
                };
            };
            let status = Reflect::get(&response, &"status".into())
                .ok()
                .and_then(|s| s.as_f64())
                .unwrap_or(599.0);
            let body = Reflect::get(&response, &"body".into())
                .map(|b| Uint8Array::new(&b).to_vec())
                .unwrap_or_default();
            HttpResponse {
                status: status as u16,
                headers: vec![],
                body,
            }
        })
    }
}

/// The requests of the extension under test; reset by every scenario.
static HTTP: LazyLock<Mutex<HttpTable>> = LazyLock::new(Mutex::default);

thread_local! {
    /// The heap that the HTTP imports read and write.
    static IMPORT_HEAP: RefCell<Option<JsHeap>> = const { RefCell::new(None) };
}

fn with_table<R>(f: impl FnOnce(&mut HttpTable, &dyn Heap) -> R, default: R) -> R {
    IMPORT_HEAP.with_borrow(|heap| match (heap, HTTP.lock()) {
        (Some(heap), Ok(mut table)) => f(&mut table, heap),
        _ => default,
    })
}

/// Prepares a scenario: a fresh HTTP table and the heap of its engine.
fn begin(js: &JsEngine) -> WebEngine {
    if let Ok(mut table) = HTTP.lock() {
        *table = HttpTable::default();
    }
    IMPORT_HEAP.set(Some(JsHeap(js.memory())));
    WebEngine::new(js.clone())
}

fn set(object: &Object, key: &str, value: impl Into<JsValue>) {
    let _ = Reflect::set(object, &key.into(), &value.into());
}

fn run_summary(run: &Run) -> Object {
    let summary = Object::new();
    let outputs: Array = run
        .outputs
        .iter()
        .map(|o| JsValue::from(String::from_utf8_lossy(o).into_owned()))
        .collect();
    set(&summary, "outputs", outputs);
    set(
        &summary,
        "progress",
        run.reports.iter().map(|r| r.progress).sum::<u64>() as f64,
    );
    set(&summary, "steps", run.steps as u32);
    set(&summary, "httpWaits", run.http_waits as u32);
    set(&summary, "migrations", run.migrations as u32);
    set(&summary, "maxWaiting", run.max_waiting as u32);
    let (live, dropped) = HTTP.lock().map(|t| (t.live(), t.dropped())).unwrap_or_default();
    set(&summary, "liveRequests", live as u32);
    set(&summary, "droppedRequests", dropped as u32);
    summary
}

fn to_js(error: Error) -> JsValue {
    JsError::new(&error.0).into()
}

/// The memory limits of a worker module: `[minimum, maximum]` pages of its shared `env.memory`.
#[wasm_bindgen(js_name = memoryLimits)]
pub fn memory_limits(module: &[u8]) -> std::result::Result<Vec<u32>, JsError> {
    let (minimum, maximum) = dbdcx_testhost_core::memory_limits(module).map_err(|e| JsError::new(&e.0))?;
    Ok(vec![minimum, maximum])
}

/// Runs `fetch_pages` with the coroutine scheduler; resolves to a summary of the run.
#[wasm_bindgen(js_name = fetchPages)]
pub fn fetch_pages(js: JsEngine, pages: u32, locals: u32) -> Promise {
    future_to_promise(async move {
        let mut engine = begin(&js);
        let metadata = functions::metadata("fetch_pages", Kind::Table, &[("pages", pages.into())]).map_err(to_js)?;
        let transport = FetchTransport(js);
        let options = Options {
            locals: locals as usize,
        };
        let run = coroutine::run_call_site(&mut engine, &HTTP, &transport, &metadata, &options)
            .await
            .map_err(to_js)?;
        Ok(run_summary(&run).into())
    })
}

/// Suspends a morsel on HTTP, cancels it and drops its local; resolves to `{liveRequests, droppedRequests}`.
#[wasm_bindgen(js_name = cancelHttpWait)]
pub fn cancel_http_wait(js: JsEngine) -> Promise {
    future_to_promise(async move {
        let mut engine = begin(&js);
        let metadata = functions::metadata("fetch_pages", Kind::Table, &[("pages", 1)]).map_err(to_js)?;
        let shared = functions::create_shared(&mut engine, 0, &metadata).map_err(to_js)?;
        let step = functions::start(&mut engine, 0, shared).map_err(to_js)?;
        let local = functions::create_local(&mut engine, 0, shared, step.id, &metadata).map_err(to_js)?;
        let continuation = match engine.step_raw(0, OP_WORK, local, 0, 0).map_err(to_js)? {
            Status::Http { continuation, .. } => continuation,
            other => return Err(to_js(Error::new(format!("expected an HTTP wait, got {other:?}")))),
        };
        // Cancel on another instance than the one that suspended
        let other = 1 % engine.instances();
        match engine.cancel(other, continuation).map_err(to_js)? {
            Status::Done { .. } => {}
            status => return Err(to_js(Error::new(format!("cancel: {status:?}")))),
        }
        functions::drop_local(&mut engine, 0, local).map_err(to_js)?;
        functions::drop_shared(&mut engine, 0, shared).map_err(to_js)?;
        let summary = Object::new();
        let (live, dropped) = HTTP.lock().map(|t| (t.live(), t.dropped())).unwrap_or_default();
        set(&summary, "liveRequests", live as u32);
        set(&summary, "droppedRequests", dropped as u32);
        Ok(summary.into())
    })
}

// The imports of `dbdcx:worker/http`, called by extension.js on behalf of the extension.

#[wasm_bindgen]
#[allow(clippy::too_many_arguments)]
pub fn http_start(secret: u32, mp: u32, ml: u32, up: u32, ul: u32, hp: u32, hl: u32, bp: u32, bl: u32) -> i64 {
    with_table(
        |table, heap| table.start(heap, secret, (mp, ml), (up, ul), (hp, hl), (bp, bl)),
        u64::MAX,
    ) as i64
}

#[wasm_bindgen]
pub fn http_ready(request: u32) -> i32 {
    with_table(|table, _| table.ready(request), -1)
}

#[wasm_bindgen]
pub fn http_subscribe(request: u32) -> i32 {
    with_table(|table, _| table.subscribe(request), -1)
}

#[wasm_bindgen]
pub fn http_take_response(request: u32, status: u32, headers: u32, capacity: u32, headers_len: u32, body: u32) -> i32 {
    with_table(
        |table, heap| table.take_response(heap, request, status, headers, capacity, headers_len, body),
        -1,
    )
}

#[wasm_bindgen]
pub fn http_read_body(request: u32, destination: u32, capacity: u32, read: u32) -> i32 {
    with_table(
        |table, heap| table.read_body(heap, request, destination, capacity, read),
        -1,
    )
}

#[wasm_bindgen]
pub fn http_drop(request: u32) {
    with_table(|table, _| table.drop_request(request), ())
}
