//! The functions capability: scalar and table functions as operators made of steps, worked on in parallel morsels
//! (functions contract).
//!
//! Authors implement [`Function`] and register it with [`export!`](crate::export). State lives at three levels: the
//! query (`Self`), a started step ([`Function::StepState`], shared by the step's locals) and a local
//! ([`Function::LocalStepState`]). An operation on a local leases the local's state: the operation's task owns it
//! while it runs or is suspended, and returns it when it completes or is canceled, so a local runs one morsel at a
//! time.
//! Destroying a level is dropping its state.

mod model;

use dbdcx_schemas::functions as fb_ops;
use std::any::Any;
use std::future::Future;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::Arc;

pub use model::{
    Description, InputDescriptor, InputMode, LocalStepSetup, Metadata, MetricDescriptor, MetricKind, Morsel, Step,
    StepKind, StepSetup, Unit,
};

use crate::worker::abi::{self, Error, Terminal, WorkerResult};
use crate::worker::http::{self, Request, Response};
use crate::worker::registry::Registry;
use crate::worker::task;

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

/// A scalar or table function. `Self` is the query state of a call site, used by every running step at the same time.
pub trait Function: Sized + Send + Sync + 'static {
    /// The state of a started step, used by the step's locals at the same time and alone in `finish_step`.
    type StepState: Send + Sync + 'static;
    /// The state of one local: one morsel at a time.
    type LocalStepState: Send + 'static;

    /// Planning one call: the output schema, how each table input is consumed, the metrics, and plan data for
    /// `prepare_query`. May infer the schema over HTTP, e.g. from the header of a remote file.
    fn describe_call(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<Description, Error>>;

    /// The query state. Load here what every step needs, e.g. a model over HTTP. `Metadata::plan_data` holds what
    /// `describe_call` left for the execution.
    fn prepare_query(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<Self, Error>>;

    /// Called once, when every input step and its tail are done; without table inputs, right after `prepare_query`.
    /// Returns the first work step, or none; `finish_step` names the next ones.
    fn begin_work(&self, _cx: &HostContext) -> impl Future<Output = Result<Option<Step>, Error>> {
        async { Ok(None) }
    }

    fn prepare_step(&self, setup: &StepSetup, cx: &HostContext)
    -> impl Future<Output = Result<Self::StepState, Error>>;

    fn prepare_local_step_state(
        &self,
        step: &Self::StepState,
        setup: &LocalStepSetup,
        cx: &HostContext,
    ) -> impl Future<Output = Result<Self::LocalStepState, Error>>;

    /// One input morsel of an input step: an Arrow IPC stream.
    fn consume(
        &self,
        _step: &Self::StepState,
        _local: &mut Self::LocalStepState,
        _cx: &mut Context,
        _input: &[u8],
    ) -> impl Future<Output = Result<(), Error>> {
        async { Err(Error::new("this function consumes no input")) }
    }

    /// One extension-claimed morsel of a work step.
    fn work(
        &self,
        _step: &Self::StepState,
        _local: &mut Self::LocalStepState,
        _cx: &mut Context,
    ) -> impl Future<Output = Result<Morsel, Error>> {
        async { Err(Error::new("this function has no work steps")) }
    }

    /// The local leaves its step on the success path: flush, or merge into the step state.
    fn finish_local_step_state(
        &self,
        _step: &Self::StepState,
        _local: &mut Self::LocalStepState,
        _cx: &mut Context,
    ) -> impl Future<Output = Result<(), Error>> {
        async { Ok(()) }
    }

    /// The barrier of a step on the success path, after every local finished: the next work step, or none.
    fn finish_step(
        &self,
        _step: &Self::StepState,
        _cx: &HostContext,
    ) -> impl Future<Output = Result<Option<Step>, Error>> {
        async { Ok(None) }
    }
}

/// What every asynchronous operation can ask of the host: HTTP and yielding. `describe_call`, the prepare operations,
/// `begin_work` and `finish_step` get only this: they neither emit nor report.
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
}

/// What a morsel reports and how it reaches the host: output, and HTTP and yielding through [`HostContext`].
#[derive(Debug, Default)]
pub struct Context {
    host: HostContext,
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

    /// Offers one output stream and waits until the host has taken it.
    pub async fn emit(&mut self, stream: Vec<u8>) -> Result<(), Error> {
        task::offer(stream).await
    }
}

impl Deref for Context {
    type Target = HostContext;

    fn deref(&self) -> &HostContext {
        &self.host
    }
}

/// An operation that may suspend. It owns what it uses, so its parents stay until it completes or is canceled.
type Operation<T> = Pin<Box<dyn Future<Output = Result<T, Error>>>>;

/// A function registered with [`export!`](crate::export).
pub struct Registration {
    name: &'static str,
    kind: Kind,
    describe_call: fn(Metadata) -> Operation<Description>,
    prepare: fn(Metadata) -> Operation<Arc<dyn Erased>>,
}

impl Registration {
    pub const fn new<F: Function>(name: &'static str, kind: Kind) -> Self {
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

fn prepare_query<F: Function>(metadata: Metadata) -> Operation<Arc<dyn Erased>> {
    Box::pin(async move {
        let query = F::prepare_query(&metadata, &HostContext::default()).await?;
        Ok(Arc::new(Implementation(query)) as Arc<dyn Erased>)
    })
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
    FinishLocalStepState,
}

type StepState = Arc<dyn Any + Send + Sync>;

/// The query state of a call site, with its function's type erased.
trait Erased: Send + Sync {
    fn begin_work(self: Arc<Self>) -> Operation<Option<Step>>;
    fn prepare_step(self: Arc<Self>, setup: StepSetup) -> Operation<StepState>;
    fn prepare_local_step_state(
        self: Arc<Self>,
        step: StepState,
        setup: LocalStepSetup,
    ) -> Operation<Box<dyn Any + Send>>;
    fn finish_step(self: Arc<Self>, step: StepState) -> Operation<Option<Step>>;
    fn operate(self: Arc<Self>, operation: LocalOperation, step: StepState, lease: Lease) -> Operation<Terminal>;
}

struct Implementation<F>(F);

fn step_of<F: Function>(step: &StepState) -> Result<&F::StepState, Error> {
    step.downcast_ref::<F::StepState>()
        .ok_or_else(|| Error::new("the step belongs to another function"))
}

impl<F: Function> Erased for Implementation<F> {
    fn begin_work(self: Arc<Self>) -> Operation<Option<Step>> {
        Box::pin(async move { self.0.begin_work(&HostContext::default()).await })
    }

    fn prepare_step(self: Arc<Self>, setup: StepSetup) -> Operation<StepState> {
        Box::pin(async move {
            let state = self.0.prepare_step(&setup, &HostContext::default()).await?;
            Ok(Arc::new(state) as StepState)
        })
    }

    fn prepare_local_step_state(
        self: Arc<Self>,
        step: StepState,
        setup: LocalStepSetup,
    ) -> Operation<Box<dyn Any + Send>> {
        Box::pin(async move {
            let (step, cx) = (step_of::<F>(&step)?, HostContext::default());
            let state = self.0.prepare_local_step_state(step, &setup, &cx).await?;
            Ok(Box::new(state) as Box<dyn Any + Send>)
        })
    }

    fn finish_step(self: Arc<Self>, step: StepState) -> Operation<Option<Step>> {
        Box::pin(async move { self.0.finish_step(step_of::<F>(&step)?, &HostContext::default()).await })
    }

    fn operate(self: Arc<Self>, operation: LocalOperation, step: StepState, mut lease: Lease) -> Operation<Terminal> {
        Box::pin(async move {
            let mut cx = Context::default();
            let done = {
                let step = step_of::<F>(&step)?;
                let LocalStepState {
                    state,
                    input,
                    input_length,
                    ..
                } = &mut lease.state;
                let local = state
                    .downcast_mut::<F::LocalStepState>()
                    .ok_or_else(|| Error::new("the local belongs to another function"))?;
                match operation {
                    LocalOperation::Consume => {
                        let input = input
                            .get(..*input_length)
                            .ok_or_else(|| Error::new("input out of range"))?;
                        self.0.consume(step, local, &mut cx, input).await.map(|()| false)?
                    }
                    LocalOperation::Work => matches!(self.0.work(step, local, &mut cx).await?, Morsel::Done),
                    LocalOperation::FinishLocalStepState => self
                        .0
                        .finish_local_step_state(step, local, &mut cx)
                        .await
                        .map(|()| false)?,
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
struct LocalStepState {
    state: Box<dyn Any + Send>,
    input: Vec<u8>,
    input_length: usize,
    /// The report of the last operation, 8-byte aligned; valid until the next operation on the local
    report: Vec<u64>,
    status: String,
}

impl LocalStepState {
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
    query: Arc<dyn Erased>,
    state: StepState,
}

struct LocalEntry {
    query: Arc<dyn Erased>,
    step: StepState,
    /// None while an operation holds the lease.
    idle: Option<LocalStepState>,
}

/// Exclusive use of a local's state by one operation; returned to the local when dropped.
struct Lease {
    handle: u32,
    state: LocalStepState,
}

impl Drop for Lease {
    fn drop(&mut self) {
        let state = std::mem::replace(&mut self.state, LocalStepState::new(Box::new(())));
        LOCALS.with(self.handle, |entry| entry.idle = Some(state));
    }
}

static QUERIES: Registry<Arc<dyn Erased>> = Registry::new();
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

fn query(handle: u32) -> Result<Arc<dyn Erased>, Error> {
    QUERIES
        .with(handle, |query| query.clone())
        .ok_or_else(|| Error::new(format!("unknown query {handle}")))
}

fn step(handle: u32) -> Result<(Arc<dyn Erased>, StepState), Error> {
    STEPS
        .with(handle, |entry| (entry.query.clone(), entry.state.clone()))
        .ok_or_else(|| Error::new(format!("unknown step {handle}")))
}

/// Copies an operation input; the guest keeps nothing that points into it.
fn input_bytes(input: u32, length: u32) -> Vec<u8> {
    if input == 0 || length == 0 {
        return Vec::new();
    }
    // SAFETY: the host passes a range of the shared heap that stays valid during the operation
    unsafe { std::slice::from_raw_parts(input as usize as *const u8, length as usize) }.to_vec()
}

/// A step payload, or none.
fn next_step(step: Option<Step>) -> Result<Terminal, Error> {
    match step {
        Some(step) => Terminal::payload(&step.encode()),
        None => Ok(Terminal::default()),
    }
}

/// Runs an operation that may suspend, unless its arguments were invalid.
fn run(
    operation: Result<impl Future<Output = Result<Terminal, Error>> + 'static, Error>,
    result: &mut WorkerResult,
) -> i32 {
    match operation {
        Ok(operation) => task::run(operation, result),
        Err(error) => abi::complete(result, Err(error)),
    }
}

pub(crate) fn dispatch(operation: u32, handle: u32, input: u32, length: u32, result: &mut WorkerResult) -> i32 {
    let outcome = match operation {
        OP_DESCRIBE_CALL => {
            let operation = Metadata::parse(input_bytes(input, length)).and_then(|metadata| {
                let registration = registration(&metadata)?;
                Ok(async move {
                    let description = (registration.describe_call)(metadata).await?;
                    Terminal::payload(&description.encode())
                })
            });
            return run(operation, result);
        }
        OP_PREPARE_QUERY => {
            let operation = Metadata::parse(input_bytes(input, length)).and_then(|metadata| {
                let registration = registration(&metadata)?;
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
                let setup = StepSetup::decode(&input_bytes(input, length))?;
                Ok(async move {
                    let state = query.clone().prepare_step(setup).await?;
                    Ok(Terminal::handle(STEPS.insert(StepEntry { query, state })))
                })
            });
            return run(operation, result);
        }
        OP_PREPARE_LOCAL_STEP_STATE => {
            let operation = step(handle).and_then(|(query, step)| {
                let setup = LocalStepSetup::decode(&input_bytes(input, length))?;
                Ok(async move {
                    let state = query.clone().prepare_local_step_state(step.clone(), setup).await?;
                    let idle = Some(LocalStepState::new(state));
                    Ok(Terminal::handle(LOCALS.insert(LocalEntry { query, step, idle })))
                })
            });
            return run(operation, result);
        }
        OP_CONSUME | OP_WORK | OP_FINISH_LOCAL_STEP_STATE => {
            let local_operation = match operation {
                OP_CONSUME => LocalOperation::Consume,
                OP_WORK => LocalOperation::Work,
                _ => LocalOperation::FinishLocalStepState,
            };
            let operation = lease(handle, local_operation, input, length)
                .map(|(query, step, lease)| query.operate(local_operation, step, lease));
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
            let operation = step(handle).map(|(query, step)| async move { next_step(query.finish_step(step).await?) });
            return run(operation, result);
        }
        // A step state is shared with its locals and operations, a query state also with its steps: children go first
        OP_DESTROY_STEP => match STEPS.with(handle, |entry| Arc::strong_count(&entry.state)) {
            Some(1) => {
                STEPS.remove(handle);
                Ok(Terminal::default())
            }
            Some(_) => Err(Error::new(format!(
                "step {handle} still has locals or an operation in flight; destroy or cancel them first"
            ))),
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
) -> Result<(Arc<dyn Erased>, StepState, Lease), Error> {
    let (query, step, mut state) = LOCALS
        .with(handle, |entry| {
            entry
                .idle
                .take()
                .map(|state| (entry.query.clone(), entry.step.clone(), state))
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
    Ok((query, step, Lease { handle, state }))
}
