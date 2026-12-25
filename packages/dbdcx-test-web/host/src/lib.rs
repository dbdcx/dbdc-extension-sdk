//! The test host in browsers: the host core of `dbdcx-test-core`, compiled to wasm32 with wasm-bindgen.
//!
//! It runs in the host worker of the page. The extension is a component that jco transpiled; each of its instances runs
//! in an instance worker with a memory of its own. `src/engine.ts` passes them in as a [`JsEngine`] whose calls are
//! promises, so calls on different instances run in parallel. The functions of the host that the extension imports
//! reach [`call_import`] through the host worker, with one set of tables per run.

mod convert;
mod imports;
mod values;

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{Array as _, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_ipc::reader::StreamReader;
use arrow_schema::{Field, Schema};
use dbdcx_manifest::{Argument as ParameterKind, Manifest};
use dbdcx_test_core::binding::{Binder, convert_batch};
use dbdcx_test_core::execution::Phase;
use dbdcx_test_core::federation::{PUBLIC_PARAMETERS, REMOTE_PARAMETERS, Source, join};
use dbdcx_test_core::functions::{self, Description, Kind, QualifiedName, Value};
use dbdcx_test_core::scheduler::{self, Options, Run};
use dbdcx_test_core::types::LogLevel;
use dbdcx_test_core::{
    Call, Create, Engine, Error, ExternalSourceFile, Handle, Host, HttpRequest, HttpResponse, Imports, Status,
    Transport, Wait,
};
use js_sys::{Array, Object, Promise, Reflect, Uint8Array};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::{JsFuture, future_to_promise};

use crate::convert::{js_error, set};

#[wasm_bindgen]
extern "C" {
    /// The extension's instances in their Web Workers (src/engine.ts).
    #[derive(Clone)]
    pub type JsEngine;

    #[wasm_bindgen(method, getter)]
    fn instances(this: &JsEngine) -> u32;

    /// The file of the extension, whose manifest declares its functions.
    #[wasm_bindgen(method, getter)]
    fn component(this: &JsEngine) -> Uint8Array;

    /// Creates a resource, `{resource, kind, bytes}` or `{resource, body, bytes}`; resolves with its handle.
    #[wasm_bindgen(method)]
    fn create(this: &JsEngine, instance: u32, create: Object) -> Promise;

    /// Calls the function of a resource, or its `-resume`; resolves with what it returned.
    #[wasm_bindgen(method)]
    fn call(this: &JsEngine, instance: u32, handle: u32, resume: bool) -> Promise;

    #[wasm_bindgen(method)]
    fn drop(this: &JsEngine, instance: u32, handle: u32) -> Promise;

    /// Sends a request with `[name, value]` headers: resolves to `{status, headers, body: Uint8Array}`.
    #[wasm_bindgen(method)]
    fn fetch(this: &JsEngine, method: &str, url: &str, headers: Array, body: Uint8Array) -> Promise;
}

/// The engine of the host core on top of the instance workers.
struct WebEngine {
    js: JsEngine,
    extension: Rc<Extension>,
}

impl WebEngine {
    fn host<'a>(&'a self, transport: &'a dyn Transport) -> Host<'a> {
        Host {
            engine: self,
            imports: &self.extension.imports,
            transport,
        }
    }

    async fn status(&self, instance: usize, resource: Handle, resume: bool) -> dbdcx_test_core::Result<Status> {
        let promise = self.js.call(instance as u32, resource.0, resume);
        convert::status(&JsFuture::from(promise).await.map_err(js_error)?)
    }
}

impl Engine for WebEngine {
    fn instances(&self) -> usize {
        self.js.instances() as usize
    }

    fn create(&self, instance: usize, create: Create) -> Call<'_, Handle> {
        let object = Object::new();
        let kind = |kind| if kind == Kind::Scalar { "scalar" } else { "table" };
        let (resource, bytes) = match create {
            Create::Planner(of, metadata) => {
                set(&object, "kind", kind(of));
                ("planner", metadata)
            }
            Create::Executor(of, metadata) => {
                set(&object, "kind", kind(of));
                ("executor", metadata)
            }
            Create::Worker(body, state) => {
                set(&object, "body", body);
                ("worker", state)
            }
            Create::MorselGenerator(body, state) => {
                set(&object, "body", body);
                ("morsel-generator", state)
            }
        };
        set(&object, "resource", resource);
        set(&object, "bytes", Uint8Array::from(bytes.as_slice()));
        let promise = self.js.create(instance as u32, object);
        Box::pin(async move {
            let handle = convert::u32(&JsFuture::from(promise).await.map_err(js_error)?)?;
            self.extension.live.set(self.extension.live.get() + 1);
            Ok(Handle(handle))
        })
    }

    fn start(&self, instance: usize, resource: Handle) -> Call<'_, Status> {
        Box::pin(self.status(instance, resource, false))
    }

    fn resume(&self, instance: usize, resource: Handle) -> Call<'_, Status> {
        Box::pin(self.status(instance, resource, true))
    }

    fn drop(&self, instance: usize, resource: Handle) -> Call<'_, ()> {
        let promise = self.js.drop(instance as u32, resource.0);
        Box::pin(async move {
            JsFuture::from(promise).await.map_err(js_error)?;
            self.extension.live.set(self.extension.live.get() - 1);
            Ok(())
        })
    }
}

/// HTTP through the engine's `fetch`. A request that cannot be sent gets the status 599 with the
/// reason as its body, like in the native test host.
struct FetchTransport(JsEngine);

async fn fetch(engine: JsEngine, request: HttpRequest) -> dbdcx_test_core::Result<HttpResponse> {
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

/// The extension of a run: what its imports work on, and how many of its resources live.
struct Extension {
    imports: Imports,
    live: Cell<usize>,
}

thread_local! {
    /// The extension of the last run, for the functions that it imports.
    static EXTENSION: RefCell<Option<Rc<Extension>>> = const { RefCell::new(None) };
}

/// Prepares a run, with fresh tables.
fn begin(js: &JsEngine) -> WebEngine {
    let extension = Rc::new(Extension {
        imports: Imports::default(),
        live: Cell::new(0),
    });
    EXTENSION.set(Some(extension.clone()));
    WebEngine {
        js: js.clone(),
        extension,
    }
}

fn requests(engine: &WebEngine, summary: &Object) {
    let Extension { imports, live } = &*engine.extension;
    let (requests, dropped) = imports.http().map(|t| (t.live(), t.dropped())).unwrap_or_default();
    set(summary, "liveRequests", requests as u32);
    set(summary, "droppedRequests", dropped as u32);
    set(summary, "liveResources", live.get() as u32);
}

fn summarize(engine: &WebEngine, run: &Run) -> Object {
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
        .map(|output| functions::text_output(output).map_or(JsValue::NULL, JsValue::from))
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
    set(&summary, "workSubmissions", run.work_submissions as u32);
    set(&summary, "workers", run.workers as u32);
    set(&summary, "httpWaits", run.http_waits as u32);
    set(&summary, "externalSourceWaits", run.external_source_waits as u32);
    set(&summary, "yields", run.yields as u32);
    set(&summary, "maxWaiting", run.max_waiting as u32);
    set(&summary, "maxRunning", run.max_running as u32);
    set(
        &summary,
        "liveExternalSources",
        engine
            .extension
            .imports
            .external_sources()
            .map(|t| t.live())
            .unwrap_or_default() as u32,
    );
    let logs = engine
        .extension
        .imports
        .logs()
        .map(|logs| logs.clone())
        .unwrap_or_default();
    let logs: Array = logs
        .into_iter()
        .map(|log| {
            let level = match log.level {
                LogLevel::Trace => "trace",
                LogLevel::Info => "info",
                LogLevel::Warning => "warning",
                LogLevel::Error => "error",
            };
            JsValue::from(Array::of3(&level.into(), &log.topic.into(), &log.json.into()))
        })
        .collect();
    set(&summary, "logs", logs);
    requests(engine, &summary);
    summary
}

fn to_js(error: Error) -> JsValue {
    JsError::new(&error.0).into()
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

/// Runs a scalar or table function with BigInt arguments (an array of numbers) and table inputs (arrays of batches,
/// which are arrays of numbers) on the scheduler; resolves to a summary.
#[wasm_bindgen(js_name = runCallSite)]
pub fn run_call_site(
    js: JsEngine,
    name: String,
    scalar: bool,
    arguments: Array,
    parallelism: u32,
    inputs: Array,
) -> Promise {
    future_to_promise(async move {
        let engine = begin(&js);
        let values: Option<Vec<i64>> = arguments.iter().map(|value| value.as_f64().map(|v| v as i64)).collect();
        let values = values.ok_or_else(|| to_js(Error::new("an argument is no number")))?;
        let metadata = functions::metadata(&name, &values);
        let transport = FetchTransport(js);
        let options = Options {
            kind: if scalar { Kind::Scalar } else { Kind::Table },
            parallelism: parallelism as usize,
            inputs: input_batches(&inputs).map_err(to_js)?,
            ..Options::default()
        };
        let run = scheduler::run_call_site(engine.host(&transport), &metadata, &options)
            .await
            .map_err(to_js)?;
        Ok(summarize(&engine, &run).into())
    })
}

/// Inspect a plan, run a direct call, or combine a pair of table requests on this extension.
#[wasm_bindgen(js_name = federation)]
pub async fn federation(js: JsEngine, name: String, requests: Array, direct: bool) -> Result<JsValue, JsValue> {
    let engine = begin(&js);
    let transport = FetchTransport(js);
    let host = engine.host(&transport);
    let options = Options::default();
    let result = Object::new();
    let plans = Array::new();
    let parameters = match name.as_str() {
        "remote_query" => REMOTE_PARAMETERS,
        "public_query" => PUBLIC_PARAMETERS,
        _ => return Err(JsError::new("unknown federation function").into()),
    };
    let mut calls = Vec::new();
    for request in requests.iter() {
        let table = Reflect::get(&request, &"table".into())?.as_string();
        let arguments = Array::from(&Reflect::get(&request, &"arguments".into())?);
        let mut values = Vec::new();
        for value in arguments.iter() {
            values.push(if value.is_null() {
                None
            } else {
                Some(
                    value
                        .as_string()
                        .ok_or_else(|| JsError::new("expected a string or NULL"))?,
                )
            });
        }
        calls.push((table, values));
    }
    let mut sources = Vec::new();
    for (table, values) in &calls {
        let source = Source {
            extension: "federation",
            access: "user",
            function: &name,
            table: table.as_ref().map(|name| QualifiedName {
                table: name.clone(),
                ..Default::default()
            }),
            parameters,
            arguments: values.iter().map(|value| Value::Text(value.as_deref())).collect(),
        };
        let request = source.request().map_err(to_js)?;
        let description = scheduler::plan_call_site(host, &request, &options)
            .await
            .map_err(to_js)?;
        source.target(&description).map_err(to_js)?;
        let plan = Object::new();
        set(&plan, "dialect", description.dialect.as_deref());
        if let Some(resolved) = &description.qualified_name {
            set(&plan, "schema", resolved.schema.as_deref());
            set(&plan, "table", resolved.table.as_str());
        }
        if let Some(names) = &description.target_properties {
            set(&plan, "target", names.iter().map(JsValue::from).collect::<Array>());
        }
        set(
            &plan,
            "nativeTypes",
            description
                .native_types
                .iter()
                .map(|s| s.as_deref().map_or(JsValue::NULL, JsValue::from))
                .collect::<Array>(),
        );
        plans.push(&plan);
        sources.push((source, description));
    }
    set(&result, "plans", plans);
    let execution = match sources.as_slice() {
        [(source, description)] if direct && source.table.is_none() => {
            Some((description.clone(), source.request().map_err(to_js)?))
        }
        [(left, a), (right, b)] => join((left, a), (right, b))
            .map_err(to_js)?
            .map(|bytes| (Description::default(), bytes)),
        _ => None,
    };
    if let Some((description, bytes)) = execution {
        let run = scheduler::run_planned(host, description, &bytes, &options)
            .await
            .map_err(to_js)?;
        let rows = Array::new();
        for output in run.outputs {
            for row in text_rows(&output).map_err(to_js)? {
                rows.push(&row);
            }
        }
        set(&result, "rows", rows);
    }
    Ok(result.into())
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

/// The manifest of the extension.
fn manifest(js: &JsEngine) -> dbdcx_test_core::Result<Manifest> {
    let (manifest, _) = dbdcx_manifest::read(&js.component().to_vec()).map_err(|e| Error::new(format!("{e:#}")))?;
    Ok(manifest)
}

/// Runs a table function on the scheduler; resolves to a summary with the `rows` of the result as text. Its arguments
/// are values ([`values::column`]) or external sources (arrays of files), bound to the parameters of the function in
/// the manifest as hosts bind them: a value gets the type of its parameter, and optional parameters may be left out.
#[wasm_bindgen(js_name = runTableCall)]
pub fn run_table_call(js: JsEngine, name: String, arguments: Array, parallelism: u32) -> Promise {
    future_to_promise(async move {
        let engine = begin(&js);
        let run = async {
            let manifest = manifest(&js)?;
            let mut binder = Binder::new(&manifest, Kind::Table, &name)?;
            for (index, argument) in arguments.iter().enumerate() {
                if binder.next_kind() == Some(ParameterKind::ExternalSource) {
                    let files = external_source_files(&Array::from(&argument))?;
                    let binding = binder.position() as u32 + 1;
                    let sources = functions::external_source_argument(binding, Some(&files));
                    engine.extension.imports.external_sources()?.bind(binding, Some(files));
                    binder.external_source(sources)?;
                } else {
                    binder.constant(&values::constant(&argument, &format!("argument {}", index + 1))?)?;
                }
            }
            let metadata = functions::encode_metadata(&binder.finish()?);
            let options = Options {
                parallelism: parallelism as usize,
                ..Options::default()
            };
            let transport = FetchTransport(js);
            scheduler::run_call_site(engine.host(&transport), &metadata, &options).await
        };
        let run = run.await.map_err(to_js)?;
        let rows = Array::new();
        for output in &run.outputs {
            for row in text_rows(output).map_err(to_js)? {
                rows.push(&row);
            }
        }
        let summary = summarize(&engine, &run);
        set(&summary, "rows", rows);
        Ok(summary.into())
    })
}

/// Runs a scalar function on rows of arguments, arrays of values ([`values::column`]), which are its varying arguments,
/// in one batch, and then constants, the arguments of the next parameters; resolves to a summary with the `results` as
/// text, one for each row, in their order. The arguments are bound like those of [`run_table_call`].
#[wasm_bindgen(js_name = runScalarCall)]
pub fn run_scalar_call(js: JsEngine, name: String, rows: Array, constants: Array, parallelism: u32) -> Promise {
    future_to_promise(async move {
        let engine = begin(&js);
        let run = async {
            let manifest = manifest(&js)?;
            let mut binder = Binder::new(&manifest, Kind::Scalar, &name)?;
            let rows: Vec<Array> = rows.iter().map(|row| Array::from(&row)).collect();
            let width = rows.first().map_or(0, Array::length) as usize;
            if rows.iter().any(|row| row.length() as usize != width) {
                return Err(Error::new("the rows must have the same number of arguments"));
            }
            let mut fields = vec![];
            let mut columns = vec![];
            for index in 0..width {
                let values: Vec<JsValue> = rows.iter().map(|row| row.get(index as u32)).collect();
                let column = values::column(&values, &format!("argument {}", index + 1))?;
                fields.push(Field::new(
                    format!("argument{}", index + 1),
                    column.data_type().clone(),
                    true,
                ));
                columns.push(column);
            }
            let given = Arc::new(Schema::new(fields));
            let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
            let batch = RecordBatch::try_new_with_options(given.clone(), columns, &options).map_err(Error::other)?;
            let schema = binder.columns(&given)?;
            let batch = convert_batch(&batch, &schema)?;
            for (index, constant) in constants.iter().enumerate() {
                let what = format!("argument {}", width + index + 1);
                binder.constant(&values::constant(&constant, &what)?)?;
            }
            let metadata = functions::encode_metadata(&binder.finish()?);
            let options = Options {
                kind: Kind::Scalar,
                parallelism: parallelism as usize,
                inputs: vec![vec![functions::stream(&schema, Some(&batch))?]],
                ..Options::default()
            };
            // The metadata is complete: run_call_site would add the input once more, for unbound metadata
            let transport = FetchTransport(js);
            let host = engine.host(&transport);
            let description = scheduler::describe(host, metadata.clone(), &options, &()).await?;
            scheduler::run_with_plan(host, description, &metadata, &options, &()).await
        };
        let run = run.await.map_err(to_js)?;
        let results = Array::new();
        for output in &run.outputs {
            for row in text_rows(output).map_err(to_js)? {
                results.push(&row.get(0));
            }
        }
        let summary = summarize(&engine, &run);
        set(&summary, "results", results);
        Ok(summary.into())
    })
}

/// Starts a call that waits on HTTP and cancels it, by dropping its executor; resolves to the request counts.
#[wasm_bindgen(js_name = cancelHttpWait)]
pub fn cancel_http_wait(js: JsEngine) -> Promise {
    future_to_promise(async move {
        let engine = begin(&js);
        let run = async {
            engine.extension.imports.execution()?.begin(Phase::Running {
                scalar: false,
                inputs: vec![],
            });
            let metadata = functions::metadata("fetch_around_work", &[]);
            let call = engine.create(0, Create::Executor(Kind::Table, metadata)).await?;
            let status = engine.start(0, call).await?;
            let Some(Wait::Http(_)) = status.wait() else {
                return Err(Error::new(format!("expected an HTTP wait, got {status:?}")));
            };
            Engine::drop(&engine, 0, call).await?;
            let summary = Object::new();
            requests(&engine, &summary);
            Ok(summary)
        };
        Ok(run.await.map_err(to_js)?.into())
    })
}

/// Calls a function that the extension imports, on behalf of an instance worker: `<interface>#<function>` with the
/// arguments as jco gives them. Returns `{ok}`, or `{err}` with the error case of its `result`; throws if the extension
/// made a mistake.
#[wasm_bindgen(js_name = callImport)]
pub fn call_import(instance: u32, name: &str, args: Array) -> Result<Object, JsError> {
    let extension = EXTENSION.with_borrow(|extension| extension.clone());
    let extension = extension.ok_or_else(|| JsError::new("no extension runs"))?;
    let returned = imports::call(&extension.imports, instance as usize, name, &args).map_err(|e| JsError::new(&e.0))?;
    let result = Object::new();
    match returned {
        Ok(value) => set(&result, "ok", value),
        Err(error) => set(&result, "err", error),
    }
    Ok(result)
}
