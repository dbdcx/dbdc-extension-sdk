//! The test host in browsers: the host core of `dbdcx-test-core`, compiled to wasm32 with wasm-bindgen.
//!
//! It runs in the host worker of the page. The extension's instances run in instance workers on one shared
//! `WebAssembly.Memory`; `src/engine.ts` passes them in as a [`JsEngine`] whose calls are promises, so steps on
//! different instances run in parallel. The extension's HTTP imports reach the `http_*` exports of this module through
//! the host worker, into one table per run.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, LazyLock, Mutex};

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{Array as _, ArrayRef};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_ipc::reader::StreamReader;
use dbdcx_test_core::coroutine::{self, Options, Run};
use dbdcx_test_core::functions::{self, Kind, OP_WORK};
use dbdcx_test_core::{
    Call, Engine, EngineExt, Error, Heap, Host, HttpRequest, HttpResponse, HttpTable, SecretTable, Status, Transport,
};
use js_sys::{Array, Object, Promise, Reflect, Uint8Array, WebAssembly};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::{JsFuture, future_to_promise};

#[wasm_bindgen]
extern "C" {
    /// The extension's instances in their workers (src/engine.ts).
    #[derive(Clone)]
    pub type JsEngine;

    #[wasm_bindgen(method, getter)]
    fn memory(this: &JsEngine) -> WebAssembly::Memory;

    #[wasm_bindgen(method, getter)]
    fn instances(this: &JsEngine) -> u32;

    #[wasm_bindgen(method, js_name = resultRecord)]
    fn result_record(this: &JsEngine, instance: u32) -> u32;

    #[wasm_bindgen(method, js_name = yieldFlag)]
    fn yield_flag(this: &JsEngine, instance: u32) -> u32;

    /// Resolves with the status of `dbdcx_worker_step` on the instance.
    #[wasm_bindgen(method, js_name = callStep)]
    fn call_step(this: &JsEngine, instance: u32, operation: u32, handle: u32, input: u32, length: u32) -> Promise;

    #[wasm_bindgen(method)]
    fn alloc(this: &JsEngine, instance: u32, size: u32) -> Promise;

    #[wasm_bindgen(method)]
    fn free(this: &JsEngine, instance: u32, pointer: u32) -> Promise;

    #[wasm_bindgen(method)]
    fn input(this: &JsEngine, instance: u32, handle: u32, length: u32) -> Promise;

    /// Sends a request with `[name, value]` headers: resolves to `{status, headers, body: Uint8Array}`.
    #[wasm_bindgen(method)]
    fn fetch(this: &JsEngine, method: &str, url: &str, headers: Array, body: Uint8Array) -> Promise;
}

fn js_error(error: JsValue) -> Error {
    let message = Reflect::get(&error, &"message".into()).ok().and_then(|m| m.as_string());
    Error::new(
        message
            .or_else(|| error.as_string())
            .unwrap_or_else(|| format!("{error:?}")),
    )
}

/// Awaits a promise of an instance call that resolves to a number.
async fn number(promise: Promise) -> dbdcx_test_core::Result<f64> {
    let value = JsFuture::from(promise).await.map_err(js_error)?;
    Ok(value.as_f64().unwrap_or(0.0))
}

/// The extension's memory, seen through fresh views: the buffer changes when the memory grows.
struct JsHeap(WebAssembly::Memory);

impl JsHeap {
    fn view(&self, offset: u32, length: u32) -> dbdcx_test_core::Result<Uint8Array> {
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
    fn read(&self, offset: u32, length: u32) -> dbdcx_test_core::Result<Vec<u8>> {
        let mut bytes = vec![0; length as usize];
        self.view(offset, length)?.copy_to(&mut bytes);
        Ok(bytes)
    }

    fn write(&self, offset: u32, bytes: &[u8]) -> dbdcx_test_core::Result<()> {
        self.view(offset, bytes.len() as u32)?.copy_from(bytes);
        Ok(())
    }
}

/// The engine of the host core on top of the instance workers.
struct WebEngine {
    js: JsEngine,
    heap: JsHeap,
}

impl Engine for WebEngine {
    fn heap(&self) -> &dyn Heap {
        &self.heap
    }

    fn instances(&self) -> usize {
        self.js.instances() as usize
    }

    fn result_record(&self, instance: usize) -> u32 {
        self.js.result_record(instance as u32)
    }

    fn yield_flag(&self, instance: usize) -> u32 {
        self.js.yield_flag(instance as u32)
    }

    fn call_step(&self, instance: usize, operation: u32, handle: u32, input: u32, length: u32) -> Call<'_, i32> {
        let promise = self.js.call_step(instance as u32, operation, handle, input, length);
        Box::pin(async move { Ok(number(promise).await? as i32) })
    }

    fn alloc(&self, instance: usize, size: u32) -> Call<'_, u32> {
        let promise = self.js.alloc(instance as u32, size);
        Box::pin(async move { Ok(number(promise).await? as u32) })
    }

    fn free(&self, instance: usize, pointer: u32) -> Call<'_, ()> {
        let promise = self.js.free(instance as u32, pointer);
        Box::pin(async move { number(promise).await.map(|_| ()) })
    }

    fn input(&self, instance: usize, handle: u32, length: u32) -> Call<'_, u32> {
        let promise = self.js.input(instance as u32, handle, length);
        Box::pin(async move { Ok(number(promise).await? as u32) })
    }
}

/// HTTP through the engine's `fetch`. It applies no secrets. A request that cannot be sent gets the status 599 with the
/// reason as its body, like in the native test host.
struct FetchTransport(JsEngine);

async fn fetch(engine: JsEngine, request: HttpRequest) -> dbdcx_test_core::Result<HttpResponse> {
    if request.secret != 0 {
        return Err(Error::new("the HTTP client of the test host applies no secrets"));
    }
    let pair = |(name, value): (String, String)| Array::of2(&name.into(), &value.into());
    let headers: Array = request.header_list()?.into_iter().map(pair).collect();
    let body = Uint8Array::from(request.body.as_slice());
    let response = JsFuture::from(engine.fetch(&request.method, &request.url, headers, body))
        .await
        .map_err(js_error)?;
    let get = |key: &str| Reflect::get(&response, &key.into()).map_err(js_error);
    let headers = Array::from(&get("headers")?);
    let headers = headers.iter().map(|header| {
        let header = Array::from(&header);
        let text = |index| header.get(index).as_string().unwrap_or_default();
        (text(0), text(1))
    });
    Ok(HttpResponse {
        status: get("status")?.as_f64().unwrap_or(599.0) as u16,
        headers: headers.collect(),
        body: Uint8Array::new(&get("body")?).to_vec(),
    })
}

impl Transport for FetchTransport {
    fn send(&self, request: HttpRequest) -> Pin<Box<dyn Future<Output = HttpResponse>>> {
        let response = fetch(self.0.clone(), request);
        Box::pin(async move {
            response.await.unwrap_or_else(|error| HttpResponse {
                status: 599,
                headers: vec![],
                body: error.0.into_bytes(),
            })
        })
    }
}

/// The requests of the extension under test; reset by every run.
static HTTP: LazyLock<Mutex<HttpTable>> = LazyLock::new(Mutex::default);

/// The secrets that the extension under test can read; reset by every run.
static SECRETS: LazyLock<Mutex<SecretTable>> = LazyLock::new(Mutex::default);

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

/// Prepares a run: fresh tables and the heap of its engine.
fn begin(js: &JsEngine) -> WebEngine {
    if let Ok(mut table) = HTTP.lock() {
        *table = HttpTable::default();
    }
    if let Ok(mut table) = SECRETS.lock() {
        *table = SecretTable::default();
    }
    IMPORT_HEAP.set(Some(JsHeap(js.memory())));
    WebEngine {
        js: js.clone(),
        heap: JsHeap(js.memory()),
    }
}

fn set(object: &Object, key: &str, value: impl Into<JsValue>) {
    let _ = Reflect::set(object, &key.into(), &value.into());
}

fn requests(summary: &Object) {
    let (live, dropped) = HTTP.lock().map(|t| (t.live(), t.dropped())).unwrap_or_default();
    set(summary, "liveRequests", live as u32);
    set(summary, "droppedRequests", dropped as u32);
}

fn summarize(run: &Run) -> Object {
    let summary = Object::new();
    let columns: Array = run
        .description
        .columns
        .iter()
        .map(|c| JsValue::from(c.as_str()))
        .collect();
    set(&summary, "columns", columns);
    let outputs: Array = run
        .outputs
        .iter()
        .map(|o| JsValue::from(String::from_utf8_lossy(o).into_owned()))
        .collect();
    set(&summary, "outputs", outputs);
    let values: Array = run
        .outputs
        .iter()
        .filter_map(|output| functions::int64_output(output).ok())
        .map(|(_, values)| {
            let values = values.into_iter();
            JsValue::from(
                values
                    .map(|v| v.map_or(JsValue::NULL, |v| (v as f64).into()))
                    .collect::<Array>(),
            )
        })
        .collect();
    set(&summary, "values", values);
    set(
        &summary,
        "progress",
        run.reports.iter().map(|r| r.progress).sum::<u64>() as f64,
    );
    let mut totals = BTreeMap::<u32, u64>::new();
    for (id, value) in run.reports.iter().flat_map(|report| &report.metrics) {
        *totals.entry(*id).or_default() += value;
    }
    let metrics = Object::new();
    for (id, total) in totals {
        set(&metrics, &id.to_string(), total as f64);
    }
    set(&summary, "metrics", metrics);
    set(&summary, "steps", run.steps as u32);
    set(&summary, "httpWaits", run.http_waits as u32);
    set(&summary, "yields", run.yields as u32);
    set(&summary, "migrations", run.migrations as u32);
    set(&summary, "maxWaiting", run.max_waiting as u32);
    set(&summary, "maxRunning", run.max_running as u32);
    requests(&summary);
    summary
}

fn to_js(error: Error) -> JsValue {
    JsError::new(&error.0).into()
}

/// Prepares a query, its first work step and one local of it.
async fn call_site(engine: &WebEngine, metadata: &[u8]) -> dbdcx_test_core::Result<(u32, u32, u32)> {
    let transport = FetchTransport(engine.js.clone());
    let host = Host {
        engine,
        http: &HTTP,
        transport: &transport,
    };
    let query = functions::prepare_query(host, metadata).await?;
    let first = functions::begin_work(host, query)
        .await?
        .ok_or_else(|| Error::new("no work step"))?;
    let (step, locals) = functions::prepare_work_step(host, query, &first, 1).await?;
    let local = locals.first().copied().ok_or_else(|| Error::new("no local"))?;
    Ok((query, step, local))
}

/// Destroys what `call_site` prepared, children first.
async fn destroy_call_site(engine: &WebEngine, query: u32, step: u32, local: u32) -> dbdcx_test_core::Result<()> {
    functions::destroy_local_step_state(engine, 0, local).await?;
    functions::destroy_step(engine, 0, step).await?;
    functions::destroy_query(engine, 0, query).await
}

/// The memory limits of a worker module: `[minimum, maximum]` pages of its shared `env.memory`.
#[wasm_bindgen(js_name = memoryLimits)]
pub fn memory_limits(module: &[u8]) -> Result<Vec<u32>, JsError> {
    let (minimum, maximum) = dbdcx_test_core::memory_limits(module).map_err(|e| JsError::new(&e.0))?;
    Ok(vec![minimum, maximum])
}

/// The batches of every table input from nested arrays: inputs, batches, values.
fn input_batches(inputs: &Array) -> dbdcx_test_core::Result<Vec<Vec<Vec<u8>>>> {
    let batch = |values: JsValue| {
        let values: Option<Vec<i64>> = Array::from(&values)
            .iter()
            .map(|value| value.as_f64().map(|value| value as i64))
            .collect();
        functions::batch(&values.ok_or_else(|| Error::new("an input value is no number"))?)
    };
    inputs
        .iter()
        .map(|batches| Array::from(&batches).iter().map(batch).collect())
        .collect()
}

/// Runs a scalar or table function with integer settings (`{name: value}`) and table inputs (arrays of batches, which
/// are arrays of numbers) on the coroutine scheduler; resolves to a summary.
#[wasm_bindgen(js_name = runCallSite)]
pub fn run_call_site(
    js: JsEngine,
    name: String,
    scalar: bool,
    settings: Object,
    locals: u32,
    inputs: Array,
) -> Promise {
    future_to_promise(async move {
        let engine = begin(&js);
        let mut values = Vec::new();
        for entry in Object::entries(&settings).iter() {
            let entry = Array::from(&entry);
            let key = entry.get(0).as_string().unwrap_or_default();
            let value = entry
                .get(1)
                .as_f64()
                .ok_or_else(|| to_js(Error::new(format!("setting {key} is no number"))))?;
            values.push((key, value as i64));
        }
        let values: Vec<(&str, i64)> = values.iter().map(|(key, value)| (key.as_str(), *value)).collect();
        let kind = if scalar { Kind::Scalar } else { Kind::Table };
        let metadata = functions::metadata(&name, kind, &values).map_err(to_js)?;
        let transport = FetchTransport(js);
        let options = Options {
            locals: locals as usize,
            inputs: input_batches(&inputs).map_err(to_js)?,
        };
        let run = coroutine::run_call_site(&engine, &HTTP, &transport, &metadata, &options)
            .await
            .map_err(to_js)?;
        Ok(summarize(&run).into())
    })
}

/// The entries of an object whose values are strings.
fn string_entries(object: &Object) -> dbdcx_test_core::Result<Vec<(String, String)>> {
    let entries = Object::entries(object);
    let entries = entries.iter().map(|entry| {
        let entry = Array::from(&entry);
        let (key, value) = (entry.get(0).as_string(), entry.get(1).as_string());
        key.zip(value)
            .ok_or_else(|| Error::new("a setting or a field of a secret is no string"))
    });
    entries.collect()
}

fn borrowed(entries: &[(String, String)]) -> Vec<(&str, &str)> {
    entries
        .iter()
        .map(|(key, value)| (key.as_str(), value.as_str()))
        .collect()
}

/// The rows of an output as text, e.g. `-1.50`, `2020-01-01T00:00:00.500Z`, `00ff` for bytes; NULL is null.
fn text_rows(output: &[u8]) -> dbdcx_test_core::Result<Vec<Array>> {
    let mut rows = Vec::new();
    for batch in StreamReader::try_new(output, None).map_err(Error::other)? {
        let batch = batch.map_err(Error::other)?;
        // The contract calls the time zone `Utc`, the formatter knows only offsets
        let columns: Vec<ArrayRef> = batch
            .columns()
            .iter()
            .map(|column| match column.as_primitive_opt::<TimestampMicrosecondType>() {
                Some(instants) if instants.timezone().is_some() => Arc::new(instants.clone().with_timezone("+00:00")),
                _ => column.clone(),
            })
            .collect();
        let options = FormatOptions::default();
        let formatters = columns
            .iter()
            .map(|column| ArrayFormatter::try_new(column.as_ref(), &options));
        let formatters = formatters.collect::<Result<Vec<_>, _>>().map_err(Error::other)?;
        for row in 0..batch.num_rows() {
            let value = |(column, formatter): (&ArrayRef, &ArrayFormatter)| match column.is_null(row) {
                true => Ok(JsValue::NULL),
                false => Ok(formatter.value(row).try_to_string().map_err(Error::other)?.into()),
            };
            rows.push(
                columns
                    .iter()
                    .zip(&formatters)
                    .map(value)
                    .collect::<dbdcx_test_core::Result<_>>()?,
            );
        }
    }
    Ok(rows)
}

/// Runs a table function with string arguments, string settings (`{name: value}`) and secrets that it can read
/// (`{type: {scope, fields}}`) on the coroutine scheduler; resolves to a summary with the `rows` of the result as text.
#[wasm_bindgen(js_name = runTableCall)]
pub fn run_table_call(
    js: JsEngine,
    name: String,
    arguments: Vec<String>,
    settings: Object,
    secrets: Object,
    locals: u32,
) -> Promise {
    future_to_promise(async move {
        let engine = begin(&js);
        let run = async {
            let settings = string_entries(&settings)?;
            let mut bindings = Vec::new();
            for (binding, entry) in (1..).zip(Object::entries(&secrets).iter()) {
                let entry = Array::from(&entry);
                let get = |key: &str| Reflect::get(&entry.get(1), &key.into()).map_err(js_error);
                let scope = get("scope")?.as_string().unwrap_or_default();
                let fields = string_entries(&Object::from(get("fields")?))?;
                let mut table = SECRETS.lock().map_err(|_| Error::new("the secrets are poisoned"))?;
                table.bind(binding, &scope, &borrowed(&fields));
                bindings.push((entry.get(0).as_string().unwrap_or_default(), binding));
            }
            let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
            let bindings: Vec<(&str, u32)> = bindings
                .iter()
                .map(|(name, binding)| (name.as_str(), *binding))
                .collect();
            let metadata = functions::table_metadata(&name, &arguments, &borrowed(&settings), &bindings)?;
            let options = Options {
                locals: locals as usize,
                ..Options::default()
            };
            coroutine::run_call_site(&engine, &HTTP, &FetchTransport(js), &metadata, &options).await
        };
        let run = run.await.map_err(to_js)?;
        let rows = Array::new();
        for output in &run.outputs {
            for row in text_rows(output).map_err(to_js)? {
                rows.push(&row);
            }
        }
        let summary = summarize(&run);
        set(&summary, "rows", rows);
        Ok(summary.into())
    })
}

/// Suspends a morsel on HTTP, cancels it on another instance and drops its local; resolves to the request counts.
#[wasm_bindgen(js_name = cancelHttpWait)]
pub fn cancel_http_wait(js: JsEngine) -> Promise {
    future_to_promise(async move {
        let engine = begin(&js);
        let metadata = functions::metadata("fetch_pages", Kind::Table, &[("pages", 1)]).map_err(to_js)?;
        let (query, step, local) = call_site(&engine, &metadata).await.map_err(to_js)?;
        let continuation = match engine.step_raw(0, OP_WORK, local, 0, 0).await.map_err(to_js)? {
            Status::Http { continuation, .. } => continuation,
            other => return Err(to_js(Error::new(format!("expected an HTTP wait, got {other:?}")))),
        };
        let other = 1 % engine.instances();
        match engine.cancel(other, continuation).await.map_err(to_js)? {
            Status::Done { .. } => {}
            status => return Err(to_js(Error::new(format!("cancel: {status:?}")))),
        }
        destroy_call_site(&engine, query, step, local).await.map_err(to_js)?;
        let summary = Object::new();
        requests(&summary);
        Ok(summary.into())
    })
}

/// Suspends a morsel on HTTP on instance 0, sends its request and resumes it on instance 1, which reads the response
/// that instance 0 asked for; resolves to `{output}`.
#[wasm_bindgen(js_name = resumeOnAnotherInstance)]
pub fn resume_on_another_instance(js: JsEngine) -> Promise {
    future_to_promise(async move {
        let engine = begin(&js);
        let metadata = functions::metadata("fetch_pages", Kind::Table, &[("pages", 1)]).map_err(to_js)?;
        let (query, step, local) = call_site(&engine, &metadata).await.map_err(to_js)?;
        let continuation = match engine.step_raw(0, OP_WORK, local, 0, 0).await.map_err(to_js)? {
            Status::Http { continuation, .. } => continuation,
            other => return Err(to_js(Error::new(format!("expected an HTTP wait, got {other:?}")))),
        };
        let started = HTTP.lock().map(|mut table| table.take_started()).unwrap_or_default();
        let transport = FetchTransport(js.clone());
        for (id, request) in started {
            let response = transport.send(request).await;
            if let Ok(mut table) = HTTP.lock() {
                table.complete(id, response);
            }
        }
        let other = 1 % engine.instances();
        let (continuation, output) = match engine.resume(other, continuation).await.map_err(to_js)? {
            Status::Output { continuation, output } => (continuation, output),
            other => return Err(to_js(Error::new(format!("expected output, got {other:?}")))),
        };
        match engine.resume(other, continuation).await.map_err(to_js)? {
            Status::Done { .. } => {}
            other => {
                return Err(to_js(Error::new(format!(
                    "expected the end of the morsel, got {other:?}"
                ))));
            }
        }
        destroy_call_site(&engine, query, step, local).await.map_err(to_js)?;
        let summary = Object::new();
        set(&summary, "output", String::from_utf8_lossy(&output).into_owned());
        Ok(summary.into())
    })
}

// The imports of `dbdcx:worker/http`, called by the host worker on behalf of the instance workers.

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

/// The import of `dbdcx:worker/secrets`.
#[wasm_bindgen]
#[allow(clippy::too_many_arguments)]
pub fn secrets_read(
    binding: u32,
    fp: u32,
    fl: u32,
    up: u32,
    ul: u32,
    value: u32,
    capacity: u32,
    value_len: u32,
) -> i32 {
    IMPORT_HEAP.with_borrow(|heap| match (heap, SECRETS.lock()) {
        (Some(heap), Ok(secrets)) => secrets.read(heap, binding, (fp, fl), (up, ul), value, capacity, value_len),
        _ => -1,
    })
}
