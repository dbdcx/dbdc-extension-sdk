//! The test host in browsers: the host core of `dbdcx-test-core`, compiled to wasm32 with wasm-bindgen.
//!
//! It runs in the host worker of the page. The extension's instances run in instance workers on one shared
//! `WebAssembly.Memory`; `src/engine.ts` passes them in as a [`JsEngine`] whose calls are promises, so calls on
//! different instances run in parallel. The extension's HTTP imports reach the `http_*` exports of this module through
//! the host worker, into one table per run.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard};

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{Array as _, ArrayRef};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_ipc::reader::StreamReader;
use dbdcx_test_core::coroutine::{self, Options, Run};
use dbdcx_test_core::functions::{self, Kind};
use dbdcx_test_core::http::RawRequest;
use dbdcx_test_core::interfaces::functions::table_function::{
    Executor, WorkStep, WorkStepLocal, executor, work_step_local,
};
use dbdcx_test_core::{
    Call, Engine, EngineExt, Error, ExternalSourceFile, ExternalSourceTable, Heap, Host, HttpRequest, HttpResponse,
    HttpTable, Resource, ResourceTable, SecretTable, Status, Transport, Value, Wait,
};
use js_sys::{Array, BigInt, Object, Promise, Reflect, Uint8Array, WebAssembly};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::{JsFuture, future_to_promise};

#[wasm_bindgen]
extern "C" {
    /// The extension's instances in their Web Workers (src/engine.ts).
    #[derive(Clone)]
    pub type JsEngine;

    #[wasm_bindgen(method, getter)]
    fn memory(this: &JsEngine) -> WebAssembly::Memory;

    #[wasm_bindgen(method, getter)]
    fn instances(this: &JsEngine) -> u32;

    #[wasm_bindgen(method, js_name = yieldFlag)]
    fn yield_flag(this: &JsEngine, instance: u32) -> u32;

    /// Calls an export of the extension with numbers and, for 64 bits, bigints; resolves with its result, or 0.
    #[wasm_bindgen(method)]
    fn call(this: &JsEngine, instance: u32, name: &str, arguments: Array) -> Promise;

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

    fn resources(&self) -> &Mutex<ResourceTable> {
        &RESOURCES
    }

    fn yield_flag(&self, instance: usize) -> u32 {
        self.js.yield_flag(instance as u32)
    }

    fn call(&self, instance: usize, export: &str, arguments: &[Value]) -> Call<'_, u32> {
        let arguments = arguments.iter().map(|argument| match argument {
            Value::I32(value) => JsValue::from(*value),
            Value::I64(value) => BigInt::from(*value).into(),
        });
        let promise = self.js.call(instance as u32, export, arguments.collect());
        Box::pin(async move { Ok(number(promise).await? as i64 as u32) })
    }
}

/// HTTP through the engine's `fetch`. It applies no secrets. A request that cannot be sent gets the status 599 with the
/// reason as its body, like in the native test host.
struct FetchTransport(JsEngine);

async fn fetch(engine: JsEngine, request: HttpRequest) -> dbdcx_test_core::Result<HttpResponse> {
    if request.secret.is_some() {
        return Err(Error::new("the HTTP client of the test host applies no secrets"));
    }
    let pair = |(name, value): (String, String)| Array::of2(&name.into(), &value.into());
    let headers: Array = request.headers.into_iter().map(pair).collect();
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

/// The resources of the extension under test; reset by every run.
static RESOURCES: LazyLock<Mutex<ResourceTable>> = LazyLock::new(Mutex::default);

/// The secrets that the extension under test can read; reset by every run.
static SECRETS: LazyLock<Mutex<SecretTable>> = LazyLock::new(Mutex::default);

/// The external sources that the extension under test can read; reset by every run.
static EXTERNAL_SOURCES: LazyLock<Mutex<ExternalSourceTable>> = LazyLock::new(Mutex::default);

thread_local! {
    /// The heap that the functions of the host read and write.
    static IMPORT_HEAP: RefCell<Option<JsHeap>> = const { RefCell::new(None) };
}

/// Runs a function of the host on the heap of the extension.
fn with_heap(f: impl FnOnce(&dyn Heap) -> dbdcx_test_core::Result<()>) -> Result<(), JsError> {
    IMPORT_HEAP
        .with_borrow(|heap| match heap {
            Some(heap) => f(heap),
            None => Err(Error::new("no extension runs")),
        })
        .map_err(|error| JsError::new(&error.0))
}

fn http_table() -> dbdcx_test_core::Result<MutexGuard<'static, HttpTable>> {
    HTTP.lock().map_err(|_| Error::new("the HTTP table is poisoned"))
}

fn external_sources() -> dbdcx_test_core::Result<MutexGuard<'static, ExternalSourceTable>> {
    EXTERNAL_SOURCES
        .lock()
        .map_err(|_| Error::new("the external sources are poisoned"))
}

/// Runs a function of the host that does not need the heap on the external sources.
fn with_external_sources<T>(
    f: impl FnOnce(&mut ExternalSourceTable) -> dbdcx_test_core::Result<T>,
) -> Result<T, JsError> {
    external_sources()
        .and_then(|mut table| f(&mut table))
        .map_err(|error| JsError::new(&error.0))
}

/// Prepares a run: fresh tables and the heap of its engine.
fn begin(js: &JsEngine) -> WebEngine {
    if let Ok(mut table) = HTTP.lock() {
        *table = HttpTable::default();
    }
    if let Ok(mut table) = SECRETS.lock() {
        *table = SecretTable::default();
    }
    if let Ok(mut table) = EXTERNAL_SOURCES.lock() {
        *table = ExternalSourceTable::default();
    }
    if let Ok(mut table) = RESOURCES.lock() {
        *table = ResourceTable::default();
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
    set(
        summary,
        "liveResources",
        RESOURCES.lock().map(|t| t.live()).unwrap_or_default() as u32,
    );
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
    for metric in run.reports.iter().flat_map(|report| &report.metrics) {
        *totals.entry(metric.id).or_default() += metric.value;
    }
    let metrics = Object::new();
    for (id, total) in totals {
        set(&metrics, &id.to_string(), total as f64);
    }
    set(&summary, "metrics", metrics);
    set(&summary, "calls", run.calls as u32);
    set(&summary, "httpWaits", run.http_waits as u32);
    set(&summary, "externalSourceWaits", run.external_source_waits as u32);
    set(&summary, "yields", run.yields as u32);
    set(&summary, "migrations", run.migrations as u32);
    set(&summary, "maxWaiting", run.max_waiting as u32);
    set(&summary, "maxRunning", run.max_running as u32);
    set(
        &summary,
        "liveExternalSources",
        EXTERNAL_SOURCES.lock().map(|t| t.live()).unwrap_or_default() as u32,
    );
    requests(&summary);
    summary
}

fn to_js(error: Error) -> JsValue {
    JsError::new(&error.0).into()
}

/// An executor, its first work step and one local of it.
type CallSite = (Resource<Executor>, Resource<WorkStep>, Resource<WorkStepLocal>);

/// Prepares a call site.
async fn call_site(engine: &WebEngine, metadata: &[u8]) -> dbdcx_test_core::Result<CallSite> {
    let transport = FetchTransport(engine.js.clone());
    let host = Host {
        engine,
        http: &HTTP,
        transport: &transport,
        external_sources: &EXTERNAL_SOURCES,
    };
    let executor = functions::prepare_executor(host, executor::PREPARE, metadata).await?;
    let first = host.complete(executor::BEGIN_WORK, executor, &[]).await?;
    let step = first.ok_or_else(|| Error::new("no work step"))?.step;
    let locals = functions::prepare_work_step(host, step, 1).await?;
    let local = locals.first().copied().ok_or_else(|| Error::new("no local"))?;
    Ok((executor, step, local))
}

/// The memory limits of an extension module: `[minimum, maximum]` pages of its shared `env.memory`.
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
        let metadata = functions::metadata(&name, &values).map_err(to_js)?;
        let transport = FetchTransport(js);
        let options = Options {
            kind: if scalar { Kind::Scalar } else { Kind::Table },
            locals: locals as usize,
            inputs: input_batches(&inputs).map_err(to_js)?,
        };
        let host = Host {
            engine: &engine,
            http: &HTTP,
            transport: &transport,
            external_sources: &EXTERNAL_SOURCES,
        };
        let run = coroutine::run_call_site(host, &metadata, &options)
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

/// The external sources of an argument: an array of `{path, content, sequential}`.
fn external_source_files(files: &Array) -> dbdcx_test_core::Result<Vec<ExternalSourceFile>> {
    let file = |file: JsValue| {
        let get = |key: &str| Reflect::get(&file, &key.into()).map_err(js_error);
        let path = get("path")?.as_string();
        let path = path.ok_or_else(|| Error::new("an external source has no path"))?;
        let content = get("content")?;
        Ok(ExternalSourceFile {
            path,
            content: match content.as_string() {
                Some(text) => Some(text.into_bytes()),
                None if content.is_undefined() => None,
                None => Some(Uint8Array::new(&content).to_vec()),
            },
            random_access: !get("sequential")?.is_truthy(),
        })
    };
    files.iter().map(file).collect()
}

/// Runs a table function on the coroutine scheduler; resolves to a summary with the `rows` of the result as text. Its
/// arguments are strings or external sources (arrays of files), its settings strings (`{name: value}`), and it can read
/// the secrets (`{type: {scope, fields}}`).
#[wasm_bindgen(js_name = runTableCall)]
pub fn run_table_call(
    js: JsEngine,
    name: String,
    arguments: Array,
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
            let strings: Vec<String> = arguments.iter().filter_map(|argument| argument.as_string()).collect();
            let strings: Vec<&str> = strings.iter().map(String::as_str).collect();
            let bindings: Vec<(&str, u32)> = bindings
                .iter()
                .map(|(name, binding)| (name.as_str(), *binding))
                .collect();
            let mut metadata = functions::table_metadata(&name, &strings, &borrowed(&settings), &bindings)?;
            for (position, argument) in arguments.iter().enumerate() {
                if argument.is_string() {
                    continue;
                }
                let files = external_source_files(&Array::from(&argument))?;
                let binding = position as u32 + 1;
                metadata = functions::with_external_sources(&metadata, position, binding, Some(&files))?;
                external_sources()?.bind(binding, Some(files));
            }
            let options = Options {
                locals: locals as usize,
                ..Options::default()
            };
            let host = Host {
                engine: &engine,
                http: &HTTP,
                transport: &FetchTransport(js),
                external_sources: &EXTERNAL_SOURCES,
            };
            coroutine::run_call_site(host, &metadata, &options).await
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

/// Starts a morsel that waits on HTTP on instance 0.
async fn start_http_wait(engine: &WebEngine, local: Resource<WorkStepLocal>) -> dbdcx_test_core::Result<()> {
    let status = engine.start(0, work_step_local::WORK, local, &[]).await?;
    match status.wait() {
        Some(Wait::Http(_)) => Ok(()),
        _ => Err(Error::new(format!("expected an HTTP wait, got {status:?}"))),
    }
}

/// Starts a morsel that waits on HTTP and cancels it on another instance, by dropping its local; resolves to the
/// request counts.
#[wasm_bindgen(js_name = cancelHttpWait)]
pub fn cancel_http_wait(js: JsEngine) -> Promise {
    future_to_promise(async move {
        let engine = begin(&js);
        let run = async {
            let metadata = functions::metadata("fetch_pages", &[("pages", 1)])?;
            let (executor, step, local) = call_site(&engine, &metadata).await?;
            start_http_wait(&engine, local).await?;
            let other = 1 % engine.instances();
            engine.drop(other, local).await?;
            engine.drop(0, step).await?;
            engine.drop(0, executor).await?;
            let summary = Object::new();
            requests(&summary);
            Ok(summary)
        };
        Ok(run.await.map_err(to_js)?.into())
    })
}

/// Starts a morsel that waits on HTTP on instance 0, sends its request and resumes it on instance 1, which reads the
/// response that instance 0 asked for; resolves to `{output}`.
#[wasm_bindgen(js_name = resumeOnAnotherInstance)]
pub fn resume_on_another_instance(js: JsEngine) -> Promise {
    future_to_promise(async move {
        let engine = begin(&js);
        let run = async {
            let metadata = functions::metadata("fetch_pages", &[("pages", 1)])?;
            let (executor, step, local) = call_site(&engine, &metadata).await?;
            start_http_wait(&engine, local).await?;
            let started = http_table()?.take_started();
            let transport = FetchTransport(js.clone());
            for (id, request) in started {
                let response = transport.send(request).await;
                http_table()?.complete(id, response);
            }
            let other = 1 % engine.instances();
            let output = match engine.resume(other, work_step_local::WORK, local).await? {
                Status::Output(output) => output,
                other => return Err(Error::new(format!("expected output, got {other:?}"))),
            };
            match engine.resume(other, work_step_local::WORK, local).await? {
                Status::Done(_) => {}
                other => return Err(Error::new(format!("expected the end of the morsel, got {other:?}"))),
            }
            engine.drop(0, local).await?;
            engine.drop(0, step).await?;
            engine.drop(0, executor).await?;
            let summary = Object::new();
            set(&summary, "output", String::from_utf8_lossy(&output).into_owned());
            Ok(summary)
        };
        Ok(run.await.map_err(to_js)?.into())
    })
}

// The interface `dbdcx:runtime/http`, called by the host worker on behalf of the instance workers. The arguments are
// the core values of the function; its result goes to the address in the last one.

#[wasm_bindgen]
#[allow(clippy::too_many_arguments)]
pub fn http_start(
    method: u32,
    method_length: u32,
    url: u32,
    url_length: u32,
    headers: u32,
    headers_length: u32,
    has_body: u32,
    body: u32,
    body_length: u32,
    has_secret: u32,
    secret: u32,
    result: u32,
) -> Result<(), JsError> {
    let request = RawRequest {
        method: (method, method_length),
        url: (url, url_length),
        headers: (headers, headers_length),
        body: (has_body, body, body_length),
        secret: (has_secret, secret),
    };
    with_heap(|heap| http_table()?.start(heap, request, result))
}

#[wasm_bindgen]
pub fn http_get_response(id: u32, headers: u32, length: u32, result: u32) -> Result<(), JsError> {
    with_heap(|heap| http_table()?.get_response(heap, id, (headers, length), result))
}

#[wasm_bindgen]
pub fn http_read_body(id: u32, into: u32, length: u32, result: u32) -> Result<(), JsError> {
    with_heap(|heap| http_table()?.read_body(heap, id, (into, length), result))
}

#[wasm_bindgen]
pub fn http_close(id: u32) -> Result<(), JsError> {
    with_heap(|_| {
        http_table()?.close(id);
        Ok(())
    })
}

/// The interface `dbdcx:runtime/secrets`.
#[wasm_bindgen]
#[allow(clippy::too_many_arguments)]
pub fn secrets_read(
    binding: u32,
    field: u32,
    field_length: u32,
    has_url: u32,
    url: u32,
    url_length: u32,
    into: u32,
    length: u32,
    result: u32,
) -> Result<(), JsError> {
    with_heap(|heap| {
        let secrets = SECRETS.lock().map_err(|_| Error::new("the secrets are poisoned"))?;
        let url = (has_url, url, url_length);
        secrets.read(heap, binding, (field, field_length), url, (into, length), result)
    })
}

// The interface `dbdcx:runtime/external-sources`. The functions that open or start something return its handle.

#[wasm_bindgen]
pub fn external_sources_open_random_reader(binding: u32, index: u32) -> Result<u32, JsError> {
    with_external_sources(|table| Ok(table.open_random_reader(binding, index)))
}

#[wasm_bindgen]
pub fn external_sources_open_stream_reader(binding: u32, index: u32) -> Result<u32, JsError> {
    with_external_sources(|table| Ok(table.open_stream_reader(binding, index)))
}

#[wasm_bindgen]
pub fn external_sources_opened(reader: u32, result: u32) -> Result<(), JsError> {
    with_heap(|heap| external_sources()?.opened(heap, reader, result))
}

#[wasm_bindgen]
pub fn external_sources_size(reader: u32, result: u32) -> Result<(), JsError> {
    with_heap(|heap| external_sources()?.size(heap, reader, result))
}

#[wasm_bindgen]
pub fn external_sources_start_read(reader: u32, offset: u64, length: u32) -> Result<u32, JsError> {
    with_external_sources(|table| table.start_read(reader, offset, length))
}

#[wasm_bindgen]
pub fn external_sources_get_read(read: u32, into: u32, length: u32, result: u32) -> Result<(), JsError> {
    with_heap(|heap| external_sources()?.get_read(heap, read, (into, length), result))
}

#[wasm_bindgen]
pub fn external_sources_next(stream: u32, into: u32, length: u32, result: u32) -> Result<(), JsError> {
    with_heap(|heap| external_sources()?.next(heap, stream, (into, length), result))
}

#[wasm_bindgen]
pub fn external_sources_start_skip(stream: u32, length: u64) -> Result<u32, JsError> {
    with_external_sources(|table| table.start_skip(stream, length))
}

#[wasm_bindgen]
pub fn external_sources_get_skip(skip: u32, result: u32) -> Result<(), JsError> {
    with_heap(|heap| external_sources()?.get_skip(heap, skip, result))
}

#[wasm_bindgen]
pub fn external_sources_release(handle: u32) -> Result<(), JsError> {
    with_external_sources(|table| {
        table.release(handle);
        Ok(())
    })
}

// The resources of the extension, called by the host worker like the functions above; these return a number. The
// id is the type of the resource, `resource_id` of the host core.

#[wasm_bindgen]
pub fn resource_new(id: &str, address: u32) -> Result<u32, JsError> {
    let mut resources = RESOURCES
        .lock()
        .map_err(|_| JsError::new("the resources are poisoned"))?;
    Ok(resources.insert(id, address))
}

#[wasm_bindgen]
pub fn resource_rep(id: &str, handle: u32) -> Result<u32, JsError> {
    let resources = RESOURCES
        .lock()
        .map_err(|_| JsError::new("the resources are poisoned"))?;
    resources.address(id, handle).map_err(|error| JsError::new(&error.0))
}

/// Removes a resource; returns the address for its destructor.
#[wasm_bindgen]
pub fn resource_remove(id: &str, handle: u32) -> Result<u32, JsError> {
    let mut resources = RESOURCES
        .lock()
        .map_err(|_| JsError::new("the resources are poisoned"))?;
    resources.remove(id, handle).map_err(|error| JsError::new(&error.0))
}
