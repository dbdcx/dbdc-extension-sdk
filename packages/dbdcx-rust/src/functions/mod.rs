//! The functions capability: scalar and table functions as operators made of steps, worked on in parallel morsels
//! (functions contract).
//!
//! Authors implement [`ScalarFunction`] or, for table functions, [`Function`] and its steps, [`InputStep`] and
//! [`WorkStep`], and register the function with [`export!`](crate::export). A function that only generates rows is its
//! own step. State lives at three levels: the query (the function), a step (shared by its locals) and a local
//! ([`WorkStep::LocalState`]). An operation on a local leases the local's state: the operation's task owns it while it
//! runs or is suspended, and returns it when it completes or is canceled, so a local runs one morsel at a time.
//! Destroying a level is dropping its state.
//!
//! An operation that waits may go on in another instance, on another thread. So what it keeps across an await must be
//! `Send`. An `Arc` is:
//!
//! ```
//! # use dbdcx::{Error, arrow_schema::DataType};
//! # use dbdcx::functions::{Description, Function, HostContext, Metadata};
//! # struct Yields;
//! # impl Function for Yields {
//! async fn describe_call(_: &Metadata, cx: &HostContext) -> Result<Description, Error> {
//!     let kept = std::sync::Arc::new(DataType::Int64);
//!     cx.yield_now().await;
//!     Description::scalar(DataType::clone(&kept))
//! }
//! #     async fn prepare_query(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
//! #         Ok(Self)
//! #     }
//! # }
//! ```
//!
//! An `Rc` is not, nor is the guard of a lock, and the function does not compile:
//!
//! ```compile_fail
//! # use dbdcx::{Error, arrow_schema::DataType};
//! # use dbdcx::functions::{Description, Function, HostContext, Metadata};
//! # struct Yields;
//! # impl Function for Yields {
//! async fn describe_call(_: &Metadata, cx: &HostContext) -> Result<Description, Error> {
//!     let kept = std::rc::Rc::new(DataType::Int64);
//!     cx.yield_now().await;
//!     Description::scalar(DataType::clone(&kept))
//! }
//! #     async fn prepare_query(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
//! #         Ok(Self)
//! #     }
//! # }
//! ```

mod model;
mod scalar;
mod step;

use arrow_array::RecordBatch;
use dbdcx_schemas::functions as fb_ops;
use std::any::Any;
use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

pub use model::{
    Description, InputDescriptor, InputMode, LocalStepSetup, Metadata, MetricDescriptor, MetricKind, Morsel,
    StepOptions, StepSetup, Unit, read_batch,
};
pub use scalar::ScalarFunction;
pub use step::{BoxedInputStep, BoxedWorkStep, InputStep, WorkStep};

use step::{AnyQuery, LocalOperation, Operation, Query, RunningStep};

use crate::worker::abi::{self, Error, Terminal, WorkerResult};
use crate::worker::http::{self, Request, Response, ResponseStream};
use crate::worker::registry::Registry;
use crate::worker::{memory, secrets, task};

// The operation numbers come from the schema (functions.fbs, Operation)
pub const OP_DESCRIBE_CALL: u32 = fb_ops::Operation::DescribeCall.0 as u32;
pub const OP_PREPARE_QUERY: u32 = fb_ops::Operation::PrepareQuery.0 as u32;
pub const OP_BEGIN_WORK: u32 = fb_ops::Operation::BeginWork.0 as u32;
pub const OP_PREPARE_STEP: u32 = fb_ops::Operation::PrepareStep.0 as u32;
pub const OP_PREPARE_LOCAL_STEP_STATE: u32 = fb_ops::Operation::PrepareLocalStepState.0 as u32;
pub const OP_CONSUME: u32 = fb_ops::Operation::Consume.0 as u32;
pub const OP_WORK: u32 = fb_ops::Operation::Work.0 as u32;
pub const OP_FINISH_LOCAL_STEP_STATE: u32 = fb_ops::Operation::FinishLocalStepState.0 as u32;
pub const OP_DESTROY_LOCAL_STEP_STATE: u32 = fb_ops::Operation::DestroyLocalStepState.0 as u32;
pub const OP_FINISH_STEP: u32 = fb_ops::Operation::FinishStep.0 as u32;
pub const OP_DESTROY_STEP: u32 = fb_ops::Operation::DestroyStep.0 as u32;
pub const OP_DESTROY_QUERY: u32 = fb_ops::Operation::DestroyQuery.0 as u32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Scalar,
    Table,
}

/// A table function with any number of inputs and steps. `Self` is the query state of a call site: it creates the steps
/// of the inputs and then becomes the first work step, or makes one. Scalar functions are a [`ScalarFunction`].
///
/// A function without inputs usually is its own first step. It implements [`WorkStep`] too, and `begin_work` returns
/// `Ok(Some(self.boxed()))`.
pub trait Function: Sized + Send + Sync + 'static {
    /// Planning one call: the output schema, how each table input is consumed, the metrics, and plan data for
    /// `prepare_query`. May infer the schema over HTTP, e.g. from the header of a remote file.
    fn describe_call(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<Description, Error>> + Send;

    /// The query state. Load here what every step needs, e.g. a model over HTTP. `Metadata::plan_data` holds what
    /// `describe_call` left for the execution.
    fn prepare_query(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<Self, Error>> + Send;

    /// The step that consumes a table input, numbered from 0. Pipelined inputs start when every breaking input and its
    /// tail are done. The step shares with the function what it needs or leaves behind, e.g. an `Arc<OnceLock<_>>`.
    fn input_step(&self, input: u32) -> Result<BoxedInputStep, Error> {
        Err(Error::new(format!("this function has no input {input}")))
    }

    /// Called once, when every input step and its tail are done; without table inputs, right after `prepare_query`.
    /// Returns the first work step, or none; the `finish` of each step returns the next one. No input step uses the
    /// function anymore, so it can move into the step.
    fn begin_work(self, _cx: &HostContext) -> impl Future<Output = Result<Option<BoxedWorkStep>, Error>> + Send {
        async { Ok(None) }
    }
}

/// What every asynchronous operation can ask of the host: HTTP and yielding. `describe_call`, the prepare operations,
/// `begin_work` and the `finish` of a step get only this: they neither emit nor report.
#[derive(Debug, Default)]
pub struct HostContext(());

impl HostContext {
    /// Whether the host wants this instance back; check it in long computations.
    pub fn should_yield(&self) -> bool {
        task::should_yield()
    }

    /// Hands the instance back to the host; the operation continues when the host resumes it.
    pub async fn yield_now(&self) {
        task::yield_now().await
    }

    /// Sends an HTTP request through the host.
    pub async fn http(&self, request: Request) -> Result<Response, Error> {
        http::send(request).await
    }

    /// Sends an HTTP request and returns when the body of the response begins. For large bodies: the heap of the worker
    /// is small, and the bodies of every morsel in flight are in it.
    pub async fn http_stream(&self, request: Request) -> Result<ResponseStream, Error> {
        http::open(request).await
    }

    /// Reads a field of a secret, e.g. for a login whose request body holds it; the type of the secret and the secret
    /// must be readable. `binding` is from [`Metadata::secret`], `url` is what the value is used for: it selects the
    /// secret unless the user named one. Prefer [`Request::secret`], which keeps the value out of the extension.
    pub fn read_secret(&self, binding: u32, field: &str, url: &str) -> Result<String, Error> {
        secrets::read(binding, field, url)
    }
}

/// What a morsel reports and how it reaches the host: output, and HTTP and yielding through [`HostContext`].
#[derive(Debug, Default)]
pub struct Reporter {
    host: HostContext,
    progress: u64,
    estimated_total: Option<u64>,
    metrics: Vec<(u32, u64)>,
    status: Option<String>,
}

impl Reporter {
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
}

impl Deref for Reporter {
    type Target = HostContext;

    fn deref(&self) -> &HostContext {
        &self.host
    }
}

/// A [`Reporter`] that can also emit.
#[derive(Debug, Default)]
pub struct Context {
    reporter: Reporter,
}

impl Context {
    /// Offers one output stream and waits until the host has taken it.
    pub async fn emit(&mut self, stream: Vec<u8>) -> Result<(), Error> {
        task::offer(stream).await
    }

    /// Offers one record batch and waits until the host has taken it.
    pub async fn emit_batch(&mut self, batch: &RecordBatch) -> Result<(), Error> {
        self.emit(model::write_stream(&batch.schema(), Some(batch))?).await
    }
}

impl Deref for Context {
    type Target = Reporter;

    fn deref(&self) -> &Reporter {
        &self.reporter
    }
}

impl DerefMut for Context {
    fn deref_mut(&mut self) -> &mut Reporter {
        &mut self.reporter
    }
}

/// A function registered with [`export!`](crate::export).
pub struct Registration {
    name: &'static str,
    kind: Kind,
    describe_call: fn(Metadata) -> Operation<Description>,
    prepare: fn(Metadata) -> Operation<Arc<dyn AnyQuery>>,
}

impl Registration {
    /// A table function.
    pub const fn table<F: Function>(name: &'static str) -> Self {
        Self::new::<F>(name, Kind::Table)
    }

    /// A scalar function.
    pub const fn scalar<S: ScalarFunction>(name: &'static str) -> Self {
        Self::new::<scalar::Scalar<S>>(name, Kind::Scalar)
    }

    const fn new<F: Function>(name: &'static str, kind: Kind) -> Self {
        Self {
            name,
            kind,
            describe_call: describe_call::<F>,
            prepare: prepare_query::<F>,
        }
    }
}

fn describe_call<F: Function>(metadata: Metadata) -> Operation<Description> {
    Box::pin(async move { F::describe_call(&metadata, &HostContext::default()).await })
}

fn prepare_query<F: Function>(metadata: Metadata) -> Operation<Arc<dyn AnyQuery>> {
    Box::pin(async move {
        let query = F::prepare_query(&metadata, &HostContext::default()).await?;
        Ok(Arc::new(Query::new(query)) as Arc<dyn AnyQuery>)
    })
}

/// Registers the functions of a worker with their SQL kind and form:
///
/// ```ignore
/// dbdcx::export! {
///     scalar "double" => Double,     // ScalarFunction
///     table "enrich" => Enrich,      // Function
/// }
/// ```
#[macro_export]
macro_rules! export {
    ($($kind:ident $name:literal => $function:ty),* $(,)?) => {
        /// Performs one operation (worker contract, Step ABI).
        #[unsafe(no_mangle)]
        pub extern "C" fn dbdcx_worker_step(operation: u32, handle: u32, input: u32, length: u32, result: u32) -> i32 {
            static FUNCTIONS: &[$crate::functions::Registration] = &[
                $($crate::functions::Registration::$kind::<$function>($name)),*
            ];
            $crate::worker::step(FUNCTIONS, operation, handle, input, length, result)
        }
    };
}

fn registration(functions: &'static [Registration], metadata: &Metadata) -> Result<&'static Registration, Error> {
    let (name, kind) = (metadata.name(), metadata.kind()?);
    functions
        .iter()
        .find(|r| r.name == name && r.kind == kind)
        .ok_or_else(|| Error::new(format!("no {kind:?} function named {name:?}")))
}

/// Runs an operation of a step on a local and writes its report.
async fn operate(step: Arc<dyn RunningStep>, operation: LocalOperation, mut lease: Lease) -> Result<Terminal, Error> {
    let mut cx = Context::default();
    let LocalState {
        state,
        input,
        input_length,
        ..
    } = &mut lease.state;
    let input = input
        .get(..*input_length)
        .ok_or_else(|| Error::new("input out of range"))?;
    let done = step.operate(operation, state.as_mut(), &mut cx, input).await?;
    let report = lease.state.write_report(&cx, done);
    Ok(Terminal {
        report,
        ..Terminal::default()
    })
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

struct StepEntry {
    /// Keeps the query from being destroyed before its steps
    _query: Arc<dyn AnyQuery>,
    /// None once `finish-step` started: it consumes the step
    step: Option<Arc<dyn RunningStep>>,
    /// Shared with the step's locals and operations: the step is in use while there is another reference
    users: Arc<()>,
}

struct LocalEntry {
    step: Arc<dyn RunningStep>,
    _user: Arc<()>,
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

static QUERIES: Registry<Arc<dyn AnyQuery>> = Registry::new();
static STEPS: Registry<StepEntry> = Registry::new();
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

fn query(handle: u32) -> Result<Arc<dyn AnyQuery>, Error> {
    QUERIES
        .with(handle, |query| query.clone())
        .ok_or_else(|| Error::new(format!("unknown query {handle}")))
}

/// A step for an operation on it, with the reference that marks it as used.
fn step(handle: u32) -> Result<(Arc<dyn RunningStep>, Arc<()>), Error> {
    STEPS
        .with(handle, |entry| Some((entry.step.clone()?, entry.users.clone())))
        .ok_or_else(|| Error::new(format!("unknown step {handle}")))?
        .ok_or_else(|| Error::new(format!("step {handle} is finished")))
}

/// Takes a step that nothing else uses, to finish it. The reference marks it as used until the operation ended.
fn take_step(handle: u32) -> Result<(Arc<dyn RunningStep>, Arc<()>), Error> {
    STEPS
        .with(handle, |entry| {
            if Arc::strong_count(&entry.users) > 1 {
                return Err(step_in_use(handle));
            }
            let step = entry.step.take();
            let step = step.ok_or_else(|| Error::new(format!("step {handle} is finished")))?;
            Ok((step, entry.users.clone()))
        })
        .ok_or_else(|| Error::new(format!("unknown step {handle}")))?
}

fn step_in_use(handle: u32) -> Error {
    Error::new(format!(
        "step {handle} still has locals or an operation in flight; destroy or cancel them first"
    ))
}

/// Copies an operation input; the guest keeps nothing that points into it.
fn input_bytes(input: u32, length: u32) -> Result<Vec<u8>, Error> {
    if input == 0 || length == 0 {
        return Ok(Vec::new());
    }
    memory::read(input, length as usize).ok_or_else(|| Error::new("the input is not in an allocation of the worker"))
}

/// The payload of an encoded step, or none.
fn next_step(step: Option<Vec<u8>>) -> Result<Terminal, Error> {
    match step {
        Some(step) => Terminal::payload(&step),
        None => Ok(Terminal::default()),
    }
}

/// Runs an operation that may suspend, unless its arguments were invalid.
fn run(
    operation: Result<impl Future<Output = Result<Terminal, Error>> + Send + 'static, Error>,
    result: &mut WorkerResult,
) -> i32 {
    match operation {
        Ok(operation) => task::run(operation, result),
        Err(error) => abi::complete(result, Err(error)),
    }
}

pub(crate) fn dispatch(
    functions: &'static [Registration],
    operation: u32,
    handle: u32,
    input: u32,
    length: u32,
    result: &mut WorkerResult,
) -> i32 {
    let outcome = match operation {
        OP_DESCRIBE_CALL => {
            let operation = input_bytes(input, length)
                .and_then(Metadata::parse)
                .and_then(|metadata| {
                    let registration = registration(functions, &metadata)?;
                    Ok(async move {
                        let description = (registration.describe_call)(metadata).await?;
                        Terminal::payload(&description.encode())
                    })
                });
            return run(operation, result);
        }
        OP_PREPARE_QUERY => {
            let operation = input_bytes(input, length)
                .and_then(Metadata::parse)
                .and_then(|metadata| {
                    let registration = registration(functions, &metadata)?;
                    Ok(async move {
                        let query = (registration.prepare)(metadata).await?;
                        Ok(Terminal::handle(QUERIES.insert(query)))
                    })
                });
            return run(operation, result);
        }
        OP_BEGIN_WORK => {
            let operation = query(handle).map(|query| async move { next_step(query.begin_work().await?) });
            return run(operation, result);
        }
        OP_PREPARE_STEP => {
            let operation = query(handle).and_then(|query| {
                let (kind, setup) = StepSetup::decode(&input_bytes(input, length)?)?;
                Ok(async move {
                    let step = Some(query.clone().prepare_step(kind, setup).await?);
                    let users = Arc::new(());
                    Ok(Terminal::handle(STEPS.insert(StepEntry {
                        _query: query,
                        step,
                        users,
                    })))
                })
            });
            return run(operation, result);
        }
        OP_PREPARE_LOCAL_STEP_STATE => {
            let operation = step(handle).and_then(|(step, _user)| {
                let setup = LocalStepSetup::decode(&input_bytes(input, length)?)?;
                Ok(async move {
                    let state = step.clone().prepare_local_state(setup).await?;
                    let idle = Some(LocalState::new(state));
                    Ok(Terminal::handle(LOCALS.insert(LocalEntry { step, _user, idle })))
                })
            });
            return run(operation, result);
        }
        OP_CONSUME | OP_WORK | OP_FINISH_LOCAL_STEP_STATE => {
            let local_operation = match operation {
                OP_CONSUME => LocalOperation::Consume,
                OP_WORK => LocalOperation::Work,
                _ => LocalOperation::FinishLocalState,
            };
            let operation = lease(handle, local_operation, input, length)
                .map(|(step, lease)| operate(step, local_operation, lease));
            return run(operation, result);
        }
        OP_DESTROY_LOCAL_STEP_STATE => match LOCALS.with(handle, |entry| entry.idle.is_some()) {
            Some(true) => {
                LOCALS.remove(handle);
                Ok(Terminal::default())
            }
            Some(false) => Err(Error::new(format!(
                "local {handle} has an operation in flight; cancel it first"
            ))),
            None => Err(Error::new(format!("unknown local {handle}"))),
        },
        OP_FINISH_STEP => {
            let operation = take_step(handle).map(|(step, user)| async move {
                let next = step.finish().await;
                drop(user);
                next_step(next?)
            });
            return run(operation, result);
        }
        // A step is shared with its locals and operations, a query with its steps and operations: children go first
        OP_DESTROY_STEP => match STEPS.with(handle, |entry| Arc::strong_count(&entry.users)) {
            Some(1) => {
                STEPS.remove(handle);
                Ok(Terminal::default())
            }
            Some(_) => Err(step_in_use(handle)),
            None => Err(Error::new(format!("unknown step {handle}"))),
        },
        OP_DESTROY_QUERY => match QUERIES.with(handle, |query| Arc::strong_count(query)) {
            Some(1) => {
                QUERIES.remove(handle);
                Ok(Terminal::default())
            }
            Some(_) => Err(Error::new(format!(
                "query {handle} still has steps or an operation in flight; destroy or cancel them first"
            ))),
            None => Err(Error::new(format!("unknown query {handle}"))),
        },
        _ => Err(Error::new(format!("unknown functions operation {operation:#06x}"))),
    };
    abi::complete(result, outcome)
}

fn lease(
    handle: u32,
    operation: LocalOperation,
    input: u32,
    length: u32,
) -> Result<(Arc<dyn RunningStep>, Lease), Error> {
    let (step, mut state) = LOCALS
        .with(handle, |entry| {
            entry.idle.take().map(|state| (entry.step.clone(), state))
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
    Ok((step, Lease { handle, state }))
}
