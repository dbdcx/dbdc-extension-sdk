//! Run a dbdcx component through the SDK's native planner and task scheduler.

mod metadata;

use std::collections::BTreeMap;
use std::pin::Pin;

use dbdcx_test_core::Transport;
use dbdcx_test_core::scheduler::{self, Observer, Options};
use dbdcx_test_native::{Runtime, RuntimeOptions, pool::Pool};
use wasmtime::{Config, OptLevel, WasmBacktraceDetails};

pub use dbdcx_test_core::functions::Kind;
pub use dbdcx_test_core::scheduler::{ExecutionEvent, Run};
pub use dbdcx_test_core::types::LogEvent;
pub use dbdcx_test_core::{Error, ExternalSourceFile, HttpRequest, HttpResponse, Result};

/// A constant, a complete Arrow IPC input stream, or the name of a source set supplied by the host.
#[derive(Debug)]
pub enum Argument {
    Text(String),
    Integer(i64),
    Boolean(bool),
    Float(f64),
    Input(Vec<u8>),
    Sources(String),
}

/// One SQL call site. The argument order is the order seen by the extension.
pub struct Call {
    pub function: String,
    pub kind: Kind,
    pub arguments: Vec<Argument>,
    pub settings: BTreeMap<String, String>,
    pub parallelism: usize,
}

impl Call {
    pub fn new(kind: Kind, function: impl Into<String>) -> Self {
        Self {
            function: function.into(),
            kind,
            arguments: vec![],
            settings: BTreeMap::new(),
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

/// A compiled component. Calls share machine code and get fresh stores, logs and host resources.
pub struct Extension(Runtime);

#[derive(Debug)]
pub struct Output {
    pub run: Run,
    pub logs: Vec<LogEvent>,
}

impl Extension {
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
        Runtime::compile(bytes, RuntimeOptions::default(), config)
            .map(Self)
            .map_err(|error| Error::new(format!("{error:#}")))
    }

    /// Blocking entry point for native callers. Use run_async from a Tokio runtime.
    pub fn run(&self, call: &Call, host: &dyn Host) -> Result<Output> {
        if tokio::runtime::Handle::try_current().is_ok() {
            return Err(Error::new("use run_async inside Tokio"));
        }
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .map_err(Error::other)?
            .block_on(self.run_async(call, host))
    }

    pub async fn run_async(&self, call: &Call, host: &dyn Host) -> Result<Output> {
        if call.parallelism == 0 {
            return Err(Error::new("parallelism must be positive"));
        }
        let runtime = self.0.isolated();
        let mut options = Options {
            kind: call.kind,
            parallelism: call.parallelism,
            ..Default::default()
        };
        let metadata = metadata::prepare(call, host, &runtime, &mut options)?;
        let pool = Pool::new(&runtime, call.parallelism - 1).map_err(Error::other)?;
        let services = Services(host);
        let host = scheduler::Host {
            engine: &pool,
            imports: runtime.imports(),
            transport: &services,
        };
        let run = scheduler::run_with_metadata(host, metadata, &options, &services).await?;
        let logs = std::mem::take(&mut *runtime.imports().logs()?);
        Ok(Output { run, logs })
    }
}
