//! The functions capability: scalar and table functions as operators made of steps, worked on in parallel morsels
//! (functions contract).
//!
//! Authors implement [`Function`] and register it with [`export!`](crate::export). State lives at three levels: the
//! query (`Self`), a started step ([`Function::StepState`], shared by the step's locals) and a local
//! ([`Function::LocalStepState`]). An operation on a local leases the local's state: the operation's task owns it while it
//! runs or is suspended, and returns it when it completes or is canceled, so a local runs one morsel at a time.
//! Destroying a level is dropping its state.

mod model;

use dbdcx_schemas::functions as fb_ops;
use std::any::Any;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

pub use model::{
    Description, InputMode, LocalStepSetup, Metadata, MetricDescriptor, MetricKind, Morsel, Step, StepKind, StepSetup,
    Unit,
};

use crate::worker::abi::{self, Error, Terminal, WorkerResult};
use crate::worker::http::{self, Request, Response};
use crate::worker::registry::Registry;
use crate::worker::task;

// The operation numbers come from the schema (functions.fbs, Operation)
pub const OP_DESCRIBE: u32 = fb_ops::Operation::Describe.0 as u32;
pub const OP_PREPARE_QUERY: u32 = fb_ops::Operation::PrepareQuery.0 as u32;
pub const OP_FIRST_WORK_STEP: u32 = fb_ops::Operation::FirstWorkStep.0 as u32;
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

    /// Planning: the output schema, how each table input is consumed, and the metrics.
    fn describe(metadata: &Metadata) -> Result<Description, Error>;
    fn prepare_query(metadata: &Metadata) -> Result<Self, Error>;

    /// The first work step once every input step and its tail are done, or none; `finish_step` names the next ones.
    fn first_work_step(&self) -> Result<Option<Step>, Error> {
        Ok(None)
    }

    fn prepare_step(&self, setup: &StepSetup) -> Result<Self::StepState, Error>;
    fn prepare_local_step_state(
        &self,
        step: &Self::StepState,
        setup: &LocalStepSetup,
    ) -> Result<Self::LocalStepState, Error>;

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
    fn finish_step(&self, _step: &Self::StepState) -> Result<Option<Step>, Error> {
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
    setup: fn(&Metadata) -> Result<Arc<dyn Erased>, Error>,
}

impl Registration {
    pub const fn new<F: Function>(name: &'static str, kind: Kind) -> Self {
        Self {
            name,
            kind,
            describe: F::describe,
            setup: prepare_query::<F>,
        }
    }
}

fn prepare_query<F: Function>(metadata: &Metadata) -> Result<Arc<dyn Erased>, Error> {
    Ok(Arc::new(Implementation(F::prepare_query(metadata)?)))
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
    fn first_work_step(&self) -> Result<Option<Step>, Error>;
    fn prepare_step(&self, setup: &StepSetup) -> Result<StepState, Error>;
    fn prepare_local_step_state(&self, step: &StepState, setup: &LocalStepSetup) -> Result<Box<dyn Any + Send>, Error>;
    fn finish_step(&self, step: &StepState) -> Result<Option<Step>, Error>;
    fn operate(
        self: Arc<Self>,
        operation: LocalOperation,
        step: StepState,
        lease: Lease,
    ) -> Pin<Box<dyn Future<Output = Result<Terminal, Error>>>>;
}

struct Implementation<F>(F);

fn step_of<F: Function>(step: &StepState) -> Result<&F::StepState, Error> {
    step.downcast_ref::<F::StepState>()
        .ok_or_else(|| Error::new("the step belongs to another function"))
}

impl<F: Function> Erased for Implementation<F> {
    fn first_work_step(&self) -> Result<Option<Step>, Error> {
        self.0.first_work_step()
    }

    fn prepare_step(&self, setup: &StepSetup) -> Result<StepState, Error> {
        Ok(Arc::new(self.0.prepare_step(setup)?))
    }

    fn prepare_local_step_state(&self, step: &StepState, setup: &LocalStepSetup) -> Result<Box<dyn Any + Send>, Error> {
        Ok(Box::new(self.0.prepare_local_step_state(step_of::<F>(step)?, setup)?))
    }

    fn finish_step(&self, step: &StepState) -> Result<Option<Step>, Error> {
        self.0.finish_step(step_of::<F>(step)?)
    }

    fn operate(
        self: Arc<Self>,
        operation: LocalOperation,
        step: StepState,
        mut lease: Lease,
    ) -> Pin<Box<dyn Future<Output = Result<Terminal, Error>>>> {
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

pub(crate) fn dispatch(operation: u32, handle: u32, input: u32, length: u32, result: &mut WorkerResult) -> i32 {
    let outcome = match operation {
        OP_DESCRIBE => Metadata::parse(input_bytes(input, length)).and_then(|metadata| {
            let description = (registration(&metadata)?.describe)(&metadata)?;
            Terminal::payload(&description.encode())
        }),
        OP_PREPARE_QUERY => Metadata::parse(input_bytes(input, length)).and_then(|metadata| {
            let query = (registration(&metadata)?.setup)(&metadata)?;
            Ok(Terminal::handle(QUERIES.insert(query)))
        }),
        OP_FIRST_WORK_STEP => query(handle).and_then(|query| next_step(query.first_work_step()?)),
        OP_PREPARE_STEP => query(handle).and_then(|query| {
            let state = query.prepare_step(&StepSetup::decode(&input_bytes(input, length))?)?;
            Ok(Terminal::handle(STEPS.insert(StepEntry { query, state })))
        }),
        OP_PREPARE_LOCAL_STEP_STATE => step(handle).and_then(|(query, step)| {
            let state = query.prepare_local_step_state(&step, &LocalStepSetup::decode(&input_bytes(input, length))?)?;
            let entry = LocalEntry {
                query,
                step,
                idle: Some(LocalStepState::new(state)),
            };
            Ok(Terminal::handle(LOCALS.insert(entry)))
        }),
        OP_CONSUME | OP_WORK | OP_FINISH_LOCAL_STEP_STATE => {
            let local_operation = match operation {
                OP_CONSUME => LocalOperation::Consume,
                OP_WORK => LocalOperation::Work,
                _ => LocalOperation::FinishLocalStepState,
            };
            return match lease(handle, local_operation, input, length) {
                Ok((query, step, lease)) => task::run(query.operate(local_operation, step, lease), result),
                Err(error) => abi::complete(result, Err(error)),
            };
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
        OP_FINISH_STEP => step(handle).and_then(|(query, step)| next_step(query.finish_step(&step)?)),
        // A step state is shared with its locals, a query state with its steps and locals: children go first
        OP_DESTROY_STEP => match STEPS.with(handle, |entry| Arc::strong_count(&entry.state)) {
            Some(1) => {
                STEPS.remove(handle);
                Ok(Terminal::default())
            }
            Some(_) => Err(Error::new(format!(
                "step {handle} still has locals; destroy them first"
            ))),
            None => Err(Error::new(format!("unknown step {handle}"))),
        },
        OP_DESTROY_QUERY => match QUERIES.with(handle, |query| Arc::strong_count(query)) {
            Some(1) => {
                QUERIES.remove(handle);
                Ok(Terminal::default())
            }
            Some(_) => Err(Error::new(format!(
                "query {handle} still has steps; destroy them first"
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
