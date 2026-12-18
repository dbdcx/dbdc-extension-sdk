//! Run a dbdcx component through the SDK's native planner and task scheduler.

mod metadata;

use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_ipc::reader::StreamReader;
use dbdcx_manifest::Manifest;
use dbdcx_test_core::Transport;
use dbdcx_test_core::functions::rows;
use dbdcx_test_core::scheduler::{self, Observer, Options};
use dbdcx_test_native::{Runtime, RuntimeOptions, pool::InstancePool};
use wasmtime::{Config, OptLevel, WasmBacktraceDetails};

pub use dbdcx_test_core::functions::Kind;
pub use dbdcx_test_core::scheduler::{ExecutionEvent, Run};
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
    /// Maximum concurrent workers, including workers waiting for I/O.
    pub parallelism: usize,
}

impl Call {
    pub fn new(kind: Kind, function: impl Into<String>) -> Self {
        Self {
            function: function.into(),
            kind,
            arguments: vec![],
            parallelism: 1,
        }
    }
}

/// The host supplies data explicitly. No request is sent to a real server by default.
pub trait Host {
    fn http(&self, request: HttpRequest) -> Result<HttpResponse> {
        Err(Error::new(format!(
            "unhandled HTTP request: {} {}",
            request.method, request.url
        )))
    }

    /// Override to overlap requests. The future runs on the scheduler thread.
    fn start_http(&self, request: HttpRequest) -> Result<Pin<Box<dyn Future<Output = HttpResponse>>>> {
        Ok(Box::pin(std::future::ready(self.http(request)?)))
    }

    /// Resolve a set once per invocation. The SDK serves range and streaming reads from these files.
    fn sources(&self, name: &str) -> Result<Vec<ExternalSourceFile>> {
        Err(Error::new(format!("unbound external source set: {name}")))
    }

    /// Returning an error stops the call before the emitting worker resumes.
    fn event(&self, _event: ExecutionEvent<'_>) -> Result<()> {
        Ok(())
    }
}

impl Host for () {}

/// Only an explicit HTTP client sends requests to a real server.
impl Host for HttpClient {
    fn start_http(&self, request: HttpRequest) -> Result<Pin<Box<dyn Future<Output = HttpResponse>>>> {
        Ok(self.send(request))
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

/// A compiled component and its manifest. Calls share machine code and get fresh stores, logs and host resources.
pub struct Extension {
    runtime: Runtime,
    manifest: Arc<Manifest>,
}

#[derive(Debug)]
pub struct Output {
    pub run: Run,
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
    /// Names of the columns inferred during planning, even for an empty result.
    pub fn columns(&self) -> &[String] {
        &self.run.description.columns
    }

    /// Decode all batches in emission order, including multiple batches in one stream.
    pub fn batches(&self) -> Result<Vec<RecordBatch>> {
        let mut batches = Vec::new();
        for stream in &self.run.outputs {
            batches.extend(decode_batches(stream)?);
        }
        Ok(batches)
    }

    /// Total progress reported by workers, in the units of the extension.
    pub fn progress(&self) -> u64 {
        self.run.reports.iter().map(|report| report.progress).sum()
    }

    /// Count rows without keeping every decoded batch in memory.
    pub fn row_count(&self) -> Result<usize> {
        self.run.outputs.iter().map(|stream| rows(stream)).sum()
    }

    /// Require a single emission containing a single batch.
    pub fn one_batch(&self) -> Result<RecordBatch> {
        let [stream] = self.run.outputs.as_slice() else {
            return Err(Error::new(format!(
                "expected one output, got {}",
                self.run.outputs.len()
            )));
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
        Self::compile(bytes, Config::new())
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
        let (manifest, _) = dbdcx_manifest::read(bytes).map_err(|error| Error::new(format!("{error:#}")))?;
        let runtime = Runtime::compile(bytes, RuntimeOptions::default(), config)
            .map_err(|error| Error::new(format!("{error:#}")))?;
        Ok(Self {
            runtime,
            manifest: Arc::new(manifest),
        })
    }

    /// The manifest of the extension, which declares its functions.
    pub fn manifest(&self) -> &Manifest {
        &self.manifest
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

    /// Keep the guest's memory across serial calls, e.g. for expensive instance-local caches.
    pub fn session(&self, instances: usize) -> Result<Session> {
        if instances == 0 {
            return Err(Error::new("the number of instances must be positive"));
        }
        let runtime = self.runtime.isolated();
        let pool = InstancePool::new(&runtime, instances - 1).map_err(Error::other)?;
        Ok(Session {
            runtime,
            manifest: self.manifest.clone(),
            instances,
            pool: Some(pool),
        })
    }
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

/// Reuses guest instances until a call fails. Only use this for calls that can share guest state.
pub struct Session {
    runtime: Runtime,
    manifest: Arc<Manifest>,
    instances: usize,
    pool: Option<InstancePool>,
}

impl Session {
    pub fn run(&mut self, call: &Call, host: &dyn Host) -> Result<Output> {
        block_on(self.run_async(call, host))
    }

    pub async fn run_async(&mut self, call: &Call, host: &dyn Host) -> Result<Output> {
        if call.parallelism == 0 {
            return Err(Error::new("parallelism must be positive"));
        }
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
        let metadata = metadata::prepare(call, &self.manifest, host, runtime, &mut options)?;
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
