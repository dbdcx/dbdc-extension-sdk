//! The functions capability: scalar and table functions as operators made of steps, worked on in morsels
//! (functions contract).
//!
//! Authors implement [`Function`] and register it with [`export!`](crate::export). An operation on a local leases the
//! local's state: the operation's task owns it while it runs or is suspended, and returns it when it completes or is
//! canceled, so a local runs one morsel at a time.

mod model;

use std::any::Any;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

pub use model::{Description, Metadata, MetricDescriptor, MetricKind, Morsel, Step, StepKind, Unit};

use crate::worker::abi::{self, Error, Terminal, WorkerResult};
use crate::worker::http::{self, Request, Response};
use crate::worker::registry::Registry;
use crate::worker::task;

pub const OP_DESCRIBE: u32 = 0x0100;
pub const OP_CREATE_SHARED: u32 = 0x0101;
pub const OP_START: u32 = 0x0102;
pub const OP_CREATE_LOCAL: u32 = 0x0103;
pub const OP_CONSUME: u32 = 0x0104;
pub const OP_WORK: u32 = 0x0105;
pub const OP_FINISH_LOCAL: u32 = 0x0106;
pub const OP_DROP_LOCAL: u32 = 0x0107;
pub const OP_FINISH_STEP: u32 = 0x0108;
pub const OP_DROP_SHARED: u32 = 0x0109;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Scalar,
    Table,
}

/// A scalar or table function. `Self` is the shared state of a call site; [`Function::Local`] the state of one local.
pub trait Function: Sized + Send + Sync + 'static {
    type Local: Send + 'static;

    /// Planning: the output schema, the pipeline shape and the metrics.
    fn describe(metadata: &Metadata) -> Result<Description, Error>;
    fn create_shared(metadata: &Metadata) -> Result<Self, Error>;
    /// The first step.
    fn start(&self) -> Result<Step, Error>;
    fn create_local(&self, step: u32, metadata: &Metadata) -> Result<Self::Local, Error>;

    /// One input morsel: an Arrow IPC stream.
    fn consume(
        &self,
        _local: &mut Self::Local,
        _cx: &mut Context,
        _input: &[u8],
    ) -> impl Future<Output = Result<(), Error>> {
        async { Err(Error::new("this function consumes no input")) }
    }

    /// One extension-claimed morsel.
    fn work(&self, _local: &mut Self::Local, _cx: &mut Context) -> impl Future<Output = Result<Morsel, Error>> {
        async { Err(Error::new("this function has no work steps")) }
    }

    /// The local leaves its step: flush, or merge into the shared state.
    fn finish_local(&self, _local: &mut Self::Local, _cx: &mut Context) -> impl Future<Output = Result<(), Error>> {
        async { Ok(()) }
    }

    /// The barrier after every local of a step finished: the next step, or none when done.
    fn finish_step(&self, _step: u32) -> Result<Option<Step>, Error> {
        Ok(None)
    }
}

/// What a morsel reports and how it reaches the host: output, HTTP, yielding.
#[derive(Debug, Default)]
pub struct Context {
    progress: u64,
    estimated_total: Option<u64>,
    metrics: Vec<(u32, u64)>,
    status: Option<String>,
}

impl Context {
    /// Adds work done, in the step's unit.
    pub fn progress(&mut self, delta: u64) {
        self.progress += delta;
    }

    /// Revises the step's estimated total.
    pub fn estimate(&mut self, total: u64) {
        self.estimated_total = Some(total);
    }

    /// Adds to a counter declared in the description.
    pub fn add_metric(&mut self, id: u32, delta: u64) {
        match self.metrics.iter_mut().find(|(m, _)| *m == id) {
            Some((_, value)) => *value += delta,
            None => self.metrics.push((id, delta)),
        }
    }

    /// Sets a gauge or maximum declared in the description.
    pub fn set_metric(&mut self, id: u32, value: u64) {
        match self.metrics.iter_mut().find(|(m, _)| *m == id) {
            Some((_, current)) => *current = value,
            None => self.metrics.push((id, value)),
        }
    }

    pub fn status(&mut self, status: impl Into<String>) {
        self.status = Some(status.into());
    }

    /// Whether the host wants this instance back; check it in long computations.
    pub fn should_yield(&self) -> bool {
        task::should_yield()
    }

    /// Hands the instance back to the host; the morsel continues when the host resumes it.
    pub async fn yield_now(&self) {
        task::yield_now().await
    }

    /// Offers one output stream and waits until the host has taken it.
    pub async fn emit(&mut self, stream: Vec<u8>) -> Result<(), Error> {
        task::offer(stream).await
    }

    /// Sends an HTTP request through the host.
    pub async fn http(&self, request: Request) -> Result<Response, Error> {
        http::send(request).await
    }
}

/// A function registered with [`export!`](crate::export).
pub struct Registration {
    name: &'static str,
    kind: Kind,
    describe: fn(&Metadata) -> Result<Description, Error>,
    create: fn(&Metadata) -> Result<Arc<dyn Erased>, Error>,
}

impl Registration {
    pub const fn new<F: Function>(name: &'static str, kind: Kind) -> Self {
        Self {
            name,
            kind,
            describe: F::describe,
            create: create_shared::<F>,
        }
    }
}

fn create_shared<F: Function>(metadata: &Metadata) -> Result<Arc<dyn Erased>, Error> {
    Ok(Arc::new(Implementation(F::create_shared(metadata)?)))
}

/// Registers the functions of a worker: `dbdcx::export! { table "integers" => Integers, scalar "double" => Double }`.
#[macro_export]
macro_rules! export {
    ($($kind:ident $name:literal => $function:ty),* $(,)?) => {
        #[unsafe(no_mangle)]
        pub fn __dbdcx_functions() -> &'static [$crate::functions::Registration] {
            static REGISTRATIONS: &[$crate::functions::Registration] = &[
                $($crate::functions::Registration::new::<$function>($name, $crate::__dbdcx_kind!($kind))),*
            ];
            REGISTRATIONS
        }
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __dbdcx_kind {
    (scalar) => {
        $crate::functions::Kind::Scalar
    };
    (table) => {
        $crate::functions::Kind::Table
    };
}

#[cfg(target_arch = "wasm32")]
unsafe extern "Rust" {
    /// Defined by `dbdcx::export!` in the worker crate.
    fn __dbdcx_functions() -> &'static [Registration];
}

fn registrations() -> &'static [Registration] {
    #[cfg(target_arch = "wasm32")]
    // SAFETY: defined by export! with this signature
    return unsafe { __dbdcx_functions() };
    #[cfg(not(target_arch = "wasm32"))]
    &[]
}

fn registration(metadata: &Metadata) -> Result<&'static Registration, Error> {
    let (name, kind) = (metadata.name(), metadata.kind()?);
    registrations()
        .iter()
        .find(|r| r.name == name && r.kind == kind)
        .ok_or_else(|| Error::new(format!("no {kind:?} function named {name:?}")))
}

#[derive(Clone, Copy)]
enum LocalOperation {
    Consume,
    Work,
    FinishLocal,
}

/// The shared state of a call site, with its function's type erased.
trait Erased: Send + Sync {
    fn start(&self) -> Result<Step, Error>;
    fn create_local(&self, step: u32, metadata: &Metadata) -> Result<Box<dyn Any + Send>, Error>;
    fn finish_step(&self, step: u32) -> Result<Option<Step>, Error>;
    fn operate(
        self: Arc<Self>,
        operation: LocalOperation,
        lease: Lease,
    ) -> Pin<Box<dyn Future<Output = Result<Terminal, Error>>>>;
}

struct Implementation<F>(F);

impl<F: Function> Erased for Implementation<F> {
    fn start(&self) -> Result<Step, Error> {
        self.0.start()
    }

    fn create_local(&self, step: u32, metadata: &Metadata) -> Result<Box<dyn Any + Send>, Error> {
        Ok(Box::new(self.0.create_local(step, metadata)?))
    }

    fn finish_step(&self, step: u32) -> Result<Option<Step>, Error> {
        self.0.finish_step(step)
    }

    fn operate(
        self: Arc<Self>,
        operation: LocalOperation,
        mut lease: Lease,
    ) -> Pin<Box<dyn Future<Output = Result<Terminal, Error>>>> {
        Box::pin(async move {
            let mut cx = Context::default();
            let done = {
                let LocalState {
                    state,
                    input,
                    input_length,
                    ..
                } = &mut lease.state;
                let local = state
                    .downcast_mut::<F::Local>()
                    .ok_or_else(|| Error::new("the local belongs to another function"))?;
                match operation {
                    LocalOperation::Consume => {
                        let input = input
                            .get(..*input_length)
                            .ok_or_else(|| Error::new("input out of range"))?;
                        self.0.consume(local, &mut cx, input).await.map(|()| false)?
                    }
                    LocalOperation::Work => matches!(self.0.work(local, &mut cx).await?, Morsel::Done),
                    LocalOperation::FinishLocal => self.0.finish_local(local, &mut cx).await.map(|()| false)?,
                }
            };
            let report = lease.state.write_report(&cx, done);
            Ok(Terminal {
                report,
                ..Terminal::default()
            })
        })
    }
}

/// The state of a local between operations.
struct LocalState {
    state: Box<dyn Any + Send>,
    input: Vec<u8>,
    input_length: usize,
    /// The report of the last operation, 8-byte aligned; valid until the next operation on the local
    report: Vec<u64>,
    status: String,
}

impl LocalState {
    fn new(state: Box<dyn Any + Send>) -> Self {
        Self {
            state,
            input: Vec::new(),
            input_length: 0,
            report: Vec::new(),
            status: String::new(),
        }
    }

    /// Writes the report layout of the worker contract and returns its address.
    fn write_report(&mut self, cx: &Context, done: bool) -> u32 {
        let has_status = match &cx.status {
            Some(status) => {
                self.status.clone_from(status);
                true
            }
            None => false,
        };
        let flags = u32::from(done) | (u32::from(cx.estimated_total.is_some()) << 1) | (u32::from(has_status) << 2);
        let status_length = if has_status { self.status.len() as u32 } else { 0 };
        let mut bytes = Vec::with_capacity(32 + 16 * cx.metrics.len());
        bytes.extend(flags.to_le_bytes());
        bytes.extend((cx.metrics.len() as u32).to_le_bytes());
        bytes.extend(cx.progress.to_le_bytes());
        bytes.extend(cx.estimated_total.unwrap_or(0).to_le_bytes());
        bytes.extend((self.status.as_ptr() as usize as u32).to_le_bytes());
        bytes.extend(status_length.to_le_bytes());
        for (id, value) in &cx.metrics {
            bytes.extend(id.to_le_bytes());
            bytes.extend(0u32.to_le_bytes());
            bytes.extend(value.to_le_bytes());
        }
        // Every field is a multiple of 8 bytes in total, so there is no remainder
        self.report = bytes
            .as_chunks::<8>()
            .0
            .iter()
            .map(|word| u64::from_le_bytes(*word))
            .collect();
        self.report.as_ptr() as usize as u32
    }
}

struct LocalEntry {
    shared: Arc<dyn Erased>,
    /// None while an operation holds the lease.
    idle: Option<LocalState>,
}

/// Exclusive use of a local's state by one operation; returned to the local when dropped.
struct Lease {
    handle: u32,
    state: LocalState,
}

impl Drop for Lease {
    fn drop(&mut self) {
        let state = std::mem::replace(&mut self.state, LocalState::new(Box::new(())));
        LOCALS.with(self.handle, |entry| entry.idle = Some(state));
    }
}

static SHARED: Registry<Arc<dyn Erased>> = Registry::new();
static LOCALS: Registry<LocalEntry> = Registry::new();

/// `dbdcx_worker_input` for locals.
pub(crate) fn reserve_input(handle: u32, length: usize) -> Option<u32> {
    LOCALS
        .with(handle, |entry| {
            let state = entry.idle.as_mut()?;
            if state.input.len() < length {
                state.input.resize(length, 0);
            }
            Some(state.input.as_ptr() as usize as u32)
        })
        .flatten()
}

fn shared(handle: u32) -> Result<Arc<dyn Erased>, Error> {
    SHARED
        .with(handle, |shared| shared.clone())
        .ok_or_else(|| Error::new(format!("unknown shared state {handle}")))
}

/// Copies an operation input; the guest keeps nothing that points into it.
fn input_bytes(input: u32, length: u32) -> Vec<u8> {
    if input == 0 || length == 0 {
        return Vec::new();
    }
    // SAFETY: the host passes a range of the shared heap that stays valid during the operation
    unsafe { std::slice::from_raw_parts(input as usize as *const u8, length as usize) }.to_vec()
}

pub(crate) fn dispatch(operation: u32, handle: u32, input: u32, length: u32, result: &mut WorkerResult) -> i32 {
    let outcome = match operation {
        OP_DESCRIBE => Metadata::parse(input_bytes(input, length)).and_then(|metadata| {
            let description = (registration(&metadata)?.describe)(&metadata)?;
            Terminal::payload(&description.encode())
        }),
        OP_CREATE_SHARED => Metadata::parse(input_bytes(input, length)).and_then(|metadata| {
            let shared = (registration(&metadata)?.create)(&metadata)?;
            Ok(Terminal::handle(SHARED.insert(shared)))
        }),
        OP_START => shared(handle).and_then(|shared| Terminal::payload(&shared.start()?.encode())),
        OP_CREATE_LOCAL => create_local(handle, input_bytes(input, length)),
        OP_CONSUME | OP_WORK | OP_FINISH_LOCAL => {
            let local_operation = match operation {
                OP_CONSUME => LocalOperation::Consume,
                OP_WORK => LocalOperation::Work,
                _ => LocalOperation::FinishLocal,
            };
            return match lease(handle, local_operation, input, length) {
                Ok((shared, lease)) => task::run(shared.operate(local_operation, lease), result),
                Err(error) => abi::complete(result, Err(error)),
            };
        }
        OP_DROP_LOCAL => match LOCALS.with(handle, |entry| entry.idle.is_some()) {
            Some(true) => {
                LOCALS.remove(handle);
                Ok(Terminal::default())
            }
            Some(false) => Err(Error::new(format!(
                "local {handle} has an operation in flight; cancel it first"
            ))),
            None => Err(Error::new(format!("unknown local {handle}"))),
        },
        OP_FINISH_STEP => shared(handle).and_then(|shared| match shared.finish_step(input)? {
            Some(step) => Terminal::payload(&step.encode()),
            None => Ok(Terminal::default()),
        }),
        OP_DROP_SHARED => match SHARED.remove(handle) {
            Some(_) => Ok(Terminal::default()),
            None => Err(Error::new(format!("unknown shared state {handle}"))),
        },
        _ => Err(Error::new(format!("unknown functions operation {operation:#06x}"))),
    };
    abi::complete(result, outcome)
}

fn create_local(handle: u32, input: Vec<u8>) -> Result<Terminal, Error> {
    let shared = shared(handle)?;
    let header: [u8; 4] = input
        .get(..4)
        .and_then(|h| h.try_into().ok())
        .ok_or_else(|| Error::new("no step id"))?;
    let step = u32::from_le_bytes(header);
    let metadata = Metadata::parse(input.get(8..).map(<[u8]>::to_vec).unwrap_or_default())?;
    let state = shared.create_local(step, &metadata)?;
    Ok(Terminal::handle(LOCALS.insert(LocalEntry {
        shared,
        idle: Some(LocalState::new(state)),
    })))
}

fn lease(handle: u32, operation: LocalOperation, input: u32, length: u32) -> Result<(Arc<dyn Erased>, Lease), Error> {
    let (shared, mut state) = LOCALS
        .with(handle, |entry| {
            entry.idle.take().map(|state| (entry.shared.clone(), state))
        })
        .ok_or_else(|| Error::new(format!("unknown local {handle}")))?
        .ok_or_else(|| Error::new(format!("local {handle} has an operation in flight")))?;
    if let LocalOperation::Consume = operation {
        if input != state.input.as_ptr() as usize as u32 || length as usize > state.input.len() {
            LOCALS.with(handle, |entry| entry.idle = Some(state));
            return Err(Error::new("consume needs the input buffer of dbdcx_worker_input"));
        }
        state.input_length = length as usize;
    }
    Ok((shared, Lease { handle, state }))
}
