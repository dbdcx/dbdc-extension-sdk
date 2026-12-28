//! Run a dbdcx component with Wasmtime, native Hyper or Hyper Wasm in Chromium, Firefox or WebKit.

#[cfg(any(feature = "hyper", feature = "hyper_wasm"))]
mod hyper;
mod metadata;

use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_ipc::reader::StreamReader;
use arrow_schema::Schema;
use dbdcx_manifest::Manifest;
use dbdcx_test_core::Transport;
use dbdcx_test_core::functions::rows;
use dbdcx_test_core::scheduler::{self, Observer, Options};
use dbdcx_test_native::{Runtime, RuntimeOptions, pool::InstancePool};
use wasmtime::{Config, OptLevel, WasmBacktraceDetails};

pub use dbdcx_test_core::functions::Kind;
pub use dbdcx_test_core::scheduler::ExecutionEvent;
pub use dbdcx_test_core::types::LogEvent;
pub use dbdcx_test_core::{Error, ExternalSourceFile, HttpRequest, HttpResponse, Result};
pub use dbdcx_test_native::client::HttpClient;

/// A constant, a complete Arrow IPC input stream, or a set of external sources. The driver binds a call to the signature
/// of its function in the manifest, as hosts do: a constant gets the type of its parameter if SQL converts it, e.g. an
/// integer for a double, and an optional parameter that a call leaves out gets NULL.
#[derive(Debug)]
pub enum Argument {
    /// NULL of the type of its parameter
    Null,
    Text(String),
    Integer(i64),
    Boolean(bool),
    Float(f64),
    /// One Arrow value, preserving its SQL type (including decimal precision and scale).
    Constant(ArrayRef),
    Input(Vec<u8>),
    /// Resolve a named set through the host.
    Sources(String),
    /// Provide in-memory sources directly.
    Files(Vec<ExternalSourceFile>),
    /// Plan against one set of files, then execute the same plan against another.
    ChangingFiles {
        planned: Vec<ExternalSourceFile>,
        executed: Vec<ExternalSourceFile>,
    },
}

/// One SQL call site. The argument order is the order seen by the extension.
pub struct Call {
    pub function: String,
    pub kind: Kind,
    pub arguments: Vec<Argument>,
    /// The columns that the query needs of a table function, by their numbers. Only the execution gets them.
    pub projection: Option<Vec<u32>>,
    /// Maximum concurrent workers, including workers waiting for I/O.
    pub parallelism: usize,
}

impl Call {
    pub fn new(kind: Kind, function: impl Into<String>) -> Self {
        Self {
            function: function.into(),
            kind,
            arguments: vec![],
            projection: None,
            parallelism: 1,
        }
    }
}

/// The host supplies data explicitly. No request is sent to a real server by default.
pub trait Host {
    /// Opt in to real requests. Hyper requires a client with explicit origins.
    fn http_client(&self) -> Option<&HttpClient> {
        None
    }

    fn http(&self, request: HttpRequest) -> Result<HttpResponse> {
        Err(Error::new(format!(
            "unhandled HTTP request: {} {}",
            request.method, request.url
        )))
    }

    /// Override to overlap requests. The future runs on the scheduler thread.
    fn start_http(&self, request: HttpRequest) -> Result<Pin<Box<dyn Future<Output = HttpResponse>>>> {
        if let Some(client) = self.http_client() {
            return client.dispatch(request);
        }
        Ok(Box::pin(std::future::ready(self.http(request)?)))
    }

    /// Resolve a set once per invocation. The SDK serves range and streaming reads from these files.
    fn sources(&self, name: &str) -> Result<Vec<ExternalSourceFile>> {
        Err(Error::new(format!("unbound external source set: {name}")))
    }

    /// An error stops further delivery. With Wasmtime it also stops the emitting worker.
    fn event(&self, _event: ExecutionEvent<'_>) -> Result<()> {
        Ok(())
    }
}

impl Host for () {}

/// Only an explicit HTTP client sends requests to a real server.
impl Host for HttpClient {
    fn http_client(&self) -> Option<&HttpClient> {
        Some(self)
    }
}

struct Services<'a>(&'a dyn Host);

impl Observer for Services<'_> {
    fn event(&self, event: ExecutionEvent<'_>) -> Result<()> {
        self.0.event(event)
    }
}

impl Transport for Services<'_> {
    fn send(&self, request: HttpRequest) -> Pin<Box<dyn Future<Output = HttpResponse>>> {
        self.0.start_http(request).unwrap_or_else(|error| {
            Box::pin(std::future::ready(HttpResponse {
                status: 599,
                body: error.0.into_bytes(),
                ..Default::default()
            }))
        })
    }

    fn dispatch(&self, request: HttpRequest) -> Result<Pin<Box<dyn Future<Output = HttpResponse>>>> {
        self.0.start_http(request)
    }
}

/// Select once when loading an extension. An explicit selection takes precedence over DBDCX_BACKEND.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Backend {
    #[default]
    Wasmtime,
    /// Use the bundled hyperd unless HYPERD_PATH or an explicit executable is supplied.
    Hyper(Option<PathBuf>),
    /// Use the bundled hyperdb-wasm package unless HYPER_WASM_PATH or a package directory is supplied.
    HyperWasm(Option<PathBuf>),
}

impl std::str::FromStr for Backend {
    type Err = Error;

    fn from_str(name: &str) -> Result<Self> {
        match name {
            "wasmtime" => Ok(Self::Wasmtime),
            "hyper" => Ok(Self::Hyper(None)),
            "hyper-wasm" => Ok(Self::HyperWasm(None)),
            _ => Err(Error::new(format!(
                "unknown dbdcx backend {name:?}, expected wasmtime, hyper or hyper-wasm"
            ))),
        }
    }
}

impl Backend {
    pub fn from_env() -> Result<Self> {
        match std::env::var("DBDCX_BACKEND") {
            Ok(name) => name.parse(),
            Err(std::env::VarError::NotPresent) => Ok(Self::default()),
            Err(error) => Err(Error::other(error)),
        }
    }
}

enum Engine {
    Wasmtime(Box<Runtime>),
    #[cfg(any(feature = "hyper", feature = "hyper_wasm"))]
    Hyper(Arc<hyper::Component>),
}

/// A loaded component and its manifest. The selected engine controls compilation and caching.
pub struct Extension {
    engine: Engine,
    manifest: Arc<Manifest>,
}

#[derive(Debug)]
pub struct Output {
    run: scheduler::Run,
    pub logs: Vec<LogEvent>,
    /// Bytes returned by range and streaming reads across planning and execution.
    pub source_bytes_read: u64,
    /// External source handles still open when execution finished.
    pub live_external_sources: usize,
    /// HTTP requests the guest has not dropped at the end of the call.
    pub live_http_requests: usize,
}

/// Decode every record batch in an Arrow IPC stream.
pub fn decode_batches(bytes: &[u8]) -> Result<Vec<RecordBatch>> {
    StreamReader::try_new(bytes, None)
        .map_err(Error::other)?
        .collect::<std::result::Result<_, _>>()
        .map_err(Error::other)
}

impl Output {
    /// Raw Arrow IPC streams in emission order.
    pub fn outputs(&self) -> &[Vec<u8>] {
        &self.run.outputs
    }

    /// The result schema, including field metadata, even when there are no rows.
    pub fn schema(&self) -> &Schema {
        &self.run.description.schema
    }

    /// Names of the columns inferred during planning, even for an empty result.
    pub fn columns(&self) -> &[String] {
        &self.run.description.columns
    }

    /// Decode all batches in emission order, including multiple batches in one stream.
    pub fn batches(&self) -> Result<Vec<RecordBatch>> {
        let mut batches = Vec::new();
        for stream in self.outputs() {
            batches.extend(decode_batches(stream)?);
        }
        Ok(batches)
    }

    /// Total progress reported by workers, in the units of the extension.
    pub fn progress(&self) -> u64 {
        self.run.reports.iter().map(|report| report.progress).sum()
    }

    /// Peak number of calls waiting on HTTP at once.
    pub fn max_waiting(&self) -> usize {
        self.run.max_waiting
    }

    /// Count rows without keeping every decoded batch in memory.
    pub fn row_count(&self) -> Result<usize> {
        self.outputs().iter().map(|stream| rows(stream)).sum()
    }

    /// Require a single emission containing a single batch.
    pub fn one_batch(&self) -> Result<RecordBatch> {
        let [stream] = self.outputs() else {
            return Err(Error::new(format!("expected one output, got {}", self.outputs().len())));
        };
        let mut batches = decode_batches(stream)?;
        if batches.len() != 1 {
            return Err(Error::new(format!("expected one batch, got {}", batches.len())));
        }
        Ok(batches.remove(0))
    }
}

impl Extension {
    /// Load a component from a file, for example a Bazel test runfile.
    pub fn load_file(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let bytes = std::fs::read(path).map_err(|error| Error::new(format!("{}: {error}", path.display())))?;
        Self::load(&bytes)
    }

    pub fn load(bytes: &[u8]) -> Result<Self> {
        Self::load_with_backend(bytes, Backend::from_env()?)
    }

    pub fn load_with_backend(bytes: &[u8], backend: Backend) -> Result<Self> {
        match backend {
            Backend::Wasmtime => Self::compile(bytes, Config::new()),
            #[cfg(not(feature = "hyper"))]
            Backend::Hyper(_) => Err(Error::new(
                "Hyper support is disabled. Build with --//packages/dbdcx-driver:hyper",
            )),
            #[cfg(not(feature = "hyper_wasm"))]
            Backend::HyperWasm(_) => Err(Error::new(
                "Hyper Wasm support is disabled. Build with --//packages/dbdcx-driver:hyper_wasm",
            )),
            #[cfg(any(feature = "hyper", feature = "hyper_wasm"))]
            backend => {
                let manifest = read_manifest(bytes)?;
                let component = hyper::Component::load(bytes, backend)?;
                Ok(Self {
                    engine: Engine::Hyper(Arc::new(component)),
                    manifest,
                })
            }
        }
    }

    /// Register guest code with the native debugger and retain source locations on traps.
    pub fn debug(bytes: &[u8]) -> Result<Self> {
        let mut config = Config::new();
        config
            .debug_info(true)
            .cranelift_opt_level(OptLevel::None)
            .wasm_backtrace_details(WasmBacktraceDetails::Enable);
        Self::compile(bytes, config)
    }

    fn compile(bytes: &[u8], config: Config) -> Result<Self> {
        let manifest = read_manifest(bytes)?;
        let runtime = Runtime::compile(bytes, RuntimeOptions::default(), config)
            .map_err(|error| Error::new(format!("{error:#}")))?;
        Ok(Self {
            engine: Engine::Wasmtime(Box::new(runtime)),
            manifest,
        })
    }

    /// The manifest of the extension, which declares its functions.
    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    /// The selected backend, with its executable or package path resolved at load time.
    pub fn backend(&self) -> &Backend {
        match &self.engine {
            Engine::Wasmtime(_) => &Backend::Wasmtime,
            #[cfg(any(feature = "hyper", feature = "hyper_wasm"))]
            Engine::Hyper(component) => &component.backend,
        }
    }

    /// The resolved server executable, available only for native Hyper.
    pub fn hyperd(&self) -> Option<&Path> {
        match self.backend() {
            Backend::Hyper(path) => path.as_deref(),
            _ => None,
        }
    }

    /// Blocking entry point for native callers. Use run_async from a Tokio runtime.
    pub fn run(&self, call: &Call, host: &dyn Host) -> Result<Output> {
        block_on(self.run_async(call, host))
    }

    pub async fn run_async(&self, call: &Call, host: &dyn Host) -> Result<Output> {
        if call.parallelism == 0 {
            return Err(Error::new("parallelism must be positive"));
        }
        self.session(call.parallelism)?.run_async(call, host).await
    }

    /// Keep Wasmtime guest memory across serial calls. Hyper manages its own instances.
    pub fn session(&self, instances: usize) -> Result<Session> {
        if instances == 0 {
            return Err(Error::new("the number of instances must be positive"));
        }
        let engine = match &self.engine {
            Engine::Wasmtime(runtime) => {
                let runtime = runtime.isolated();
                let pool = InstancePool::new(&runtime, instances - 1).map_err(Error::other)?;
                SessionEngine::Wasmtime(Box::new(NativeSession {
                    runtime,
                    instances,
                    pool: Some(pool),
                }))
            }
            #[cfg(any(feature = "hyper", feature = "hyper_wasm"))]
            Engine::Hyper(component) => SessionEngine::Hyper(component.clone()),
        };
        Ok(Session {
            engine,
            manifest: self.manifest.clone(),
        })
    }
}

fn read_manifest(bytes: &[u8]) -> Result<Arc<Manifest>> {
    let (manifest, _) = dbdcx_manifest::read(bytes).map_err(|error| Error::new(format!("{error:#}")))?;
    Ok(Arc::new(manifest))
}

fn block_on<T>(future: impl Future<Output = Result<T>>) -> Result<T> {
    if tokio::runtime::Handle::try_current().is_ok() {
        return Err(Error::new("use run_async inside Tokio"));
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .map_err(Error::other)?
        .block_on(future)
}

struct NativeSession {
    runtime: Runtime,
    instances: usize,
    pool: Option<InstancePool>,
}

enum SessionEngine {
    Wasmtime(Box<NativeSession>),
    #[cfg(any(feature = "hyper", feature = "hyper_wasm"))]
    Hyper(Arc<hyper::Component>),
}

/// Serial calls. Wasmtime reuses guest instances until a call fails. Hyper manages its own instances.
pub struct Session {
    engine: SessionEngine,
    manifest: Arc<Manifest>,
}

impl Session {
    pub fn run(&mut self, call: &Call, host: &dyn Host) -> Result<Output> {
        block_on(self.run_async(call, host))
    }

    pub async fn run_async(&mut self, call: &Call, host: &dyn Host) -> Result<Output> {
        if call.parallelism == 0 {
            return Err(Error::new("parallelism must be positive"));
        }
        match &mut self.engine {
            SessionEngine::Wasmtime(native) => native.run(&self.manifest, call, host).await,
            #[cfg(any(feature = "hyper", feature = "hyper_wasm"))]
            SessionEngine::Hyper(component) => {
                if call.projection.is_some() {
                    return Err(Error::new(
                        "Hyper takes the projection from its query, not from the call",
                    ));
                }
                component.run(&self.manifest, call, host).await
            }
        }
    }
}

impl NativeSession {
    async fn run(&mut self, manifest: &Manifest, call: &Call, host: &dyn Host) -> Result<Output> {
        // Keep the pool only after a successful call. A trap or a cancelled future can leave
        // guest resources and pending work behind, so the next call needs fresh stores.
        let pool = match self.pool.take() {
            Some(pool) => pool,
            None => {
                self.runtime = self.runtime.isolated();
                InstancePool::new(&self.runtime, self.instances - 1).map_err(Error::other)?
            }
        };
        let runtime = &self.runtime;
        let mut options = Options {
            kind: call.kind,
            parallelism: call.parallelism,
            ..Default::default()
        };
        let metadata = metadata::prepare(call, manifest, host, runtime, &mut options)?;
        let services = Services(host);
        let host = scheduler::Host {
            engine: &pool,
            imports: runtime.imports(),
            transport: &services,
        };
        let description = scheduler::describe(host, metadata.planning(), &options, &services).await?;
        let execution = metadata.execution(runtime)?;
        let run = scheduler::run_with_plan(host, description, &execution, &options, &services).await?;
        let logs = std::mem::take(&mut *runtime.imports().logs()?);
        let sources = std::mem::take(&mut *runtime.imports().external_sources()?);
        let http = std::mem::take(&mut *runtime.imports().http()?);
        if sources.live() == 0 && http.live() == 0 && runtime.live_resources() == 0 {
            self.pool = Some(pool);
        }
        Ok(Output {
            run,
            logs,
            source_bytes_read: sources.bytes_read(),
            live_external_sources: sources.live(),
            live_http_requests: http.live(),
        })
    }
}
