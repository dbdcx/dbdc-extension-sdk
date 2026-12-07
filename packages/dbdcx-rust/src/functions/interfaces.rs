//! The interfaces of `spec/functions/functions.wit`, for every [`Extension`]: one type per resource.
//!
//! A resource holds what its functions need and the call that waits. Children keep the parts of their parents that they
//! use, so a host may drop a parent first. Dropping a resource cancels its call.

use std::any::Any;
use std::marker::PhantomData;
use std::sync::{Arc, Mutex, MutexGuard};

use super::model::{LocalStepSetup, Metadata, StepSetup};
use super::scalar::AnyScalar;
use super::step::{AnyOperator, BoxedInputStep, BoxedWorkStep, LocalOperation, RunningStep, StepObject};
use super::{Context, Extension, Prepared, Registration, Reporter};
use crate::bindings::dbdcx::functions::types as wit;
use crate::bindings::dbdcx::runtime::types::Buffer;
use crate::bindings::exports::dbdcx::functions::{execution, planning};
use crate::runtime::Error;
use crate::runtime::memory::{self, Document};
use crate::runtime::task::{self, InFlight, Operation, Progress, Task};

const NO_BUFFER: Buffer = Buffer { offset: 0, length: 0 };
const NO_OUTPUT: &str = "this function must not offer output";

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

/// The metadata of a call and the function that it names. The metadata are copied: nothing keeps the buffer.
fn metadata<E: Extension>(buffer: Buffer) -> Result<(&'static Registration, Metadata), Error> {
    let bytes = memory::read(buffer.offset, buffer.length as usize)
        .ok_or_else(|| Error::new("the metadata are not in an allocation of the heap"))?;
    let metadata = Metadata::parse(bytes)?;
    let (name, kind) = (metadata.name(), metadata.kind()?);
    let registration = E::functions()
        .iter()
        .find(|r| r.name == name && r.kind == kind)
        .ok_or_else(|| Error::new(format!("no {kind:?} function named {name:?}")))?;
    Ok((registration, metadata))
}

// ---------------------------------------------------------------------------------------------------------------------
// Progress as the variants of the interfaces

impl From<Progress<()>> for wit::Completion {
    fn from(progress: Progress<()>) -> Self {
        match progress {
            Progress::Done(()) => Self::Done,
            Progress::Waiting(wait) => Self::Waiting(wait),
            Progress::Failed(message) => Self::Failed(message),
            Progress::Output(_) => Self::Failed(NO_OUTPUT.into()),
        }
    }
}

impl From<Progress<Option<BoxedWorkStep>>> for execution::NextStep {
    fn from(progress: Progress<Option<BoxedWorkStep>>) -> Self {
        match progress {
            Progress::Done(step) => Self::Done(step.map(announce)),
            Progress::Waiting(wait) => Self::Waiting(wait),
            Progress::Failed(message) => Self::Failed(message),
            Progress::Output(_) => Self::Failed(NO_OUTPUT.into()),
        }
    }
}

impl From<Progress<execution::Column>> for execution::Evaluated {
    fn from(progress: Progress<execution::Column>) -> Self {
        match progress {
            Progress::Done(column) => Self::Done(column),
            Progress::Waiting(wait) => Self::Waiting(wait),
            Progress::Failed(message) => Self::Failed(message),
            Progress::Output(_) => Self::Failed(NO_OUTPUT.into()),
        }
    }
}

impl From<Progress<wit::Report>> for execution::Reported {
    fn from(progress: Progress<wit::Report>) -> Self {
        match progress {
            Progress::Done(report) => Self::Done(report),
            Progress::Waiting(wait) => Self::Waiting(wait),
            Progress::Failed(message) => Self::Failed(message),
            Progress::Output(_) => Self::Failed(NO_OUTPUT.into()),
        }
    }
}

impl From<Progress<Done>> for execution::Emitted {
    fn from(progress: Progress<Done>) -> Self {
        match progress {
            Progress::Done(done) => Self::Done(done.report),
            Progress::Output(output) => Self::Output(output),
            Progress::Waiting(wait) => Self::Waiting(wait),
            Progress::Failed(message) => Self::Failed(message),
        }
    }
}

impl From<Progress<Done>> for execution::Worked {
    fn from(progress: Progress<Done>) -> Self {
        match progress {
            Progress::Done(done) if done.exhausted => Self::Done(done.report),
            Progress::Done(done) => Self::More(done.report),
            Progress::Output(output) => Self::Output(output),
            Progress::Waiting(wait) => Self::Waiting(wait),
            Progress::Failed(message) => Self::Failed(message),
        }
    }
}

/// A work step for the host, which owns it from now on.
fn announce(step: BoxedWorkStep) -> execution::AnnouncedStep {
    let BoxedWorkStep { options, step } = step;
    execution::AnnouncedStep {
        step: execution::WorkStep::new(WorkStep(StepState::new(Source::Work(step)))),
        label: options.label,
        emits: options.emits,
        serial: options.serial,
        progress: options.unit.into(),
        estimated_total: options.estimated_total,
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// planning

impl<E: Extension> planning::Guest for E {
    type Call = Call<E>;
}

pub struct Call<E> {
    metadata: Buffer,
    in_flight: InFlight,
    describe: Task<Document>,
    description: Mutex<Option<Document>>,
    extension: PhantomData<fn() -> E>,
}

impl<E> Call<E> {
    /// Keeps the description until the call is dropped.
    fn described(&self, progress: Progress<Document>) -> planning::Described {
        match progress {
            Progress::Done(document) => {
                let buffer = document.buffer();
                *lock(&self.description) = Some(document);
                planning::Described::Done(buffer)
            }
            Progress::Waiting(wait) => planning::Described::Waiting(wait),
            Progress::Failed(message) => planning::Described::Failed(message),
            Progress::Output(_) => planning::Described::Failed(NO_OUTPUT.into()),
        }
    }
}

impl<E: Extension> planning::GuestCall for Call<E> {
    fn new(metadata: Buffer) -> Self {
        Self {
            metadata,
            in_flight: InFlight::default(),
            describe: Task::default(),
            description: Mutex::new(None),
            extension: PhantomData,
        }
    }

    fn describe(&self) -> planning::Described {
        self.described(self.describe.start(&self.in_flight, || {
            let (registration, metadata) = metadata::<E>(self.metadata)?;
            Ok(Box::pin(async move {
                let description = (registration.describe_call)(metadata).await?;
                Document::new(&description.encode()).ok_or_else(|| Error::new("no memory for the description"))
            }))
        }))
    }

    fn describe_resume(&self) -> planning::Described {
        self.described(self.describe.resume(&self.in_flight))
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// execution: the operator

impl<E: Extension> execution::Guest for E {
    type Operator = Operator<E>;
    type ScalarStep = ScalarStep;
    type ScalarStepLocal = ScalarStepLocal;
    type InputStep = InputStep;
    type InputStepLocal = InputStepLocal;
    type WorkStep = WorkStep;
    type WorkStepLocal = WorkStepLocal;
}

pub struct Operator<E> {
    metadata: Buffer,
    in_flight: InFlight,
    prepare: Task<()>,
    begin_work: Task<Option<BoxedWorkStep>>,
    /// Set by `prepare`
    prepared: Arc<Mutex<Option<Prepared>>>,
    extension: PhantomData<fn() -> E>,
}

impl<E: Extension> Operator<E> {
    fn table(&self) -> Result<Arc<dyn AnyOperator>, Error> {
        match lock(&self.prepared).as_ref() {
            Some(Prepared::Table(operator)) => Ok(operator.clone()),
            Some(Prepared::Scalar(_)) => Err(Error::new("a scalar function has only a scalar step")),
            None => Err(Error::new("the operator is not prepared")),
        }
    }

    fn scalar(&self) -> Result<Arc<dyn AnyScalar>, Error> {
        match lock(&self.prepared).as_ref() {
            Some(Prepared::Scalar(operator)) => Ok(operator.clone()),
            Some(Prepared::Table(_)) => Err(Error::new("a table function has no scalar step")),
            None => Err(Error::new("the operator is not prepared")),
        }
    }
}

impl<E: Extension> execution::GuestOperator for Operator<E> {
    fn new(metadata: Buffer) -> Self {
        Self {
            metadata,
            in_flight: InFlight::default(),
            prepare: Task::default(),
            begin_work: Task::default(),
            prepared: Arc::default(),
            extension: PhantomData,
        }
    }

    fn prepare(&self) -> wit::Completion {
        let started = self.prepare.start(&self.in_flight, || {
            if lock(&self.prepared).is_some() {
                return Err(Error::new("the operator is prepared already"));
            }
            let (registration, metadata) = metadata::<E>(self.metadata)?;
            let slot = self.prepared.clone();
            Ok(Box::pin(async move {
                let prepared = (registration.prepare_operator)(metadata).await?;
                *lock(&slot) = Some(prepared);
                Ok(())
            }))
        });
        started.into()
    }

    fn prepare_resume(&self) -> wit::Completion {
        self.prepare.resume(&self.in_flight).into()
    }

    fn create_scalar_step(&self, _locals: u32) -> execution::ScalarStep {
        execution::ScalarStep::new(ScalarStep::new(self.scalar()))
    }

    fn create_input_step(&self, input: u32, locals: u32, estimated_rows: Option<u64>) -> execution::InputStep {
        let setup = StepSetup {
            parallelism: locals,
            estimated_rows,
        };
        let source = Source::Input {
            operator: self.table(),
            input,
            setup,
        };
        execution::InputStep::new(InputStep(StepState::new(source)))
    }

    fn begin_work(&self) -> execution::NextStep {
        let started = self.begin_work.start(&self.in_flight, || self.table()?.begin_work());
        started.into()
    }

    fn begin_work_resume(&self) -> execution::NextStep {
        self.begin_work.resume(&self.in_flight).into()
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// execution: input steps and work steps

/// Where a step that is not prepared comes from.
enum Source {
    /// The operator of a table function makes the step of an input
    Input {
        operator: Result<Arc<dyn AnyOperator>, Error>,
        input: u32,
        setup: StepSetup,
    },
    /// The step before it, or `begin-work`, returned it
    Work(Box<dyn StepObject>),
}

/// A prepared step: None before `prepare` and after `finish`, which consumes it.
type StepSlot = Arc<Mutex<Option<Arc<dyn RunningStep>>>>;

struct StepState {
    /// None once `prepare` started
    source: Mutex<Option<Source>>,
    in_flight: InFlight,
    prepare: Task<()>,
    finish: Task<Option<BoxedWorkStep>>,
    running: StepSlot,
}

impl StepState {
    fn new(source: Source) -> Self {
        Self {
            source: Mutex::new(Some(source)),
            in_flight: InFlight::default(),
            prepare: Task::default(),
            finish: Task::default(),
            running: StepSlot::default(),
        }
    }

    /// `locals` is for a work step; an input step got it when it was created.
    fn prepare(&self, locals: u32) -> Progress<()> {
        self.prepare.start(&self.in_flight, || {
            let source = lock(&self.source).take();
            let preparing = match source {
                Some(Source::Input { operator, input, setup }) => {
                    let BoxedInputStep(step) = operator?.input_step(input)?;
                    step.prepare(setup)
                }
                Some(Source::Work(step)) => step.prepare(StepSetup {
                    parallelism: locals,
                    estimated_rows: None,
                }),
                None => return Err(Error::new("the step is prepared already")),
            };
            let slot = self.running.clone();
            Ok(Box::pin(async move {
                let running = preparing.await?;
                *lock(&slot) = Some(running);
                Ok(())
            }))
        })
    }

    fn finish(&self) -> Progress<Option<BoxedWorkStep>> {
        self.finish
            .start(&self.in_flight, || Ok(take_unused(&self.running)?.finish()))
    }

    fn create_local(&self, index: u32) -> StepLocal {
        StepLocal {
            step: lock(&self.running).clone(),
            index,
            in_flight: InFlight::default(),
            prepare: Task::default(),
            morsel: Task::default(),
            finish: Task::default(),
            data: LocalSlot::default(),
        }
    }
}

/// Takes a prepared step to finish it, unless it has locals: they use it until they are dropped.
fn take_unused<S: ?Sized>(slot: &Mutex<Option<Arc<S>>>) -> Result<Arc<S>, Error> {
    let mut slot = lock(slot);
    match slot.take() {
        Some(running) if Arc::strong_count(&running) == 1 => Ok(running),
        Some(running) => {
            *slot = Some(running);
            Err(Error::new("the step still has locals; drop them first"))
        }
        None => Err(Error::new("the step is not prepared, or is finished")),
    }
}

pub struct InputStep(StepState);

impl execution::GuestInputStep for InputStep {
    fn prepare(&self) -> wit::Completion {
        self.0.prepare(0).into()
    }

    fn prepare_resume(&self) -> wit::Completion {
        self.0.prepare.resume(&self.0.in_flight).into()
    }

    fn create_local(&self, index: u32) -> execution::InputStepLocal {
        execution::InputStepLocal::new(InputStepLocal(self.0.create_local(index)))
    }

    fn finish(&self) -> execution::NextStep {
        self.0.finish().into()
    }

    fn finish_resume(&self) -> execution::NextStep {
        self.0.finish.resume(&self.0.in_flight).into()
    }
}

pub struct WorkStep(StepState);

impl execution::GuestWorkStep for WorkStep {
    fn prepare(&self, locals: u32) -> wit::Completion {
        self.0.prepare(locals).into()
    }

    fn prepare_resume(&self) -> wit::Completion {
        self.0.prepare.resume(&self.0.in_flight).into()
    }

    fn create_local(&self, index: u32) -> execution::WorkStepLocal {
        execution::WorkStepLocal::new(WorkStepLocal(self.0.create_local(index)))
    }

    fn finish(&self) -> execution::NextStep {
        self.0.finish().into()
    }

    fn finish_resume(&self) -> execution::NextStep {
        self.0.finish.resume(&self.0.in_flight).into()
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The data of locals

/// What a local keeps between its morsels.
struct LocalData {
    state: Box<dyn Any + Send>,
    /// The buffer of the batches; its length never shrinks
    input: Vec<u8>,
    input_length: usize,
    /// The last result of a scalar function
    output: Vec<u8>,
}

/// The data of a local: None before it is prepared and while a call uses them.
type LocalSlot = Arc<Mutex<Option<LocalData>>>;

/// A call's exclusive use of the data of its local. They go back when it is done.
struct Lease {
    slot: LocalSlot,
    data: Option<LocalData>,
}

impl Lease {
    fn take(slot: &LocalSlot) -> Result<Self, Error> {
        let data = lock(slot).take();
        match data {
            Some(_) => Ok(Self {
                slot: slot.clone(),
                data,
            }),
            None => Err(Error::new("the local is not prepared")),
        }
    }

    /// Takes the data for a batch, which must be in the buffer of `reserve`.
    fn with_input(slot: &LocalSlot, batch: Buffer) -> Result<Self, Error> {
        let mut lease = Self::take(slot)?;
        let data = lease.data()?;
        if batch.offset != data.input.as_ptr() as usize as u32 || batch.length as usize > data.input.len() {
            return Err(Error::new("the batch is not in the buffer of `reserve`"));
        }
        data.input_length = batch.length as usize;
        Ok(lease)
    }

    fn data(&mut self) -> Result<&mut LocalData, Error> {
        self.data.as_mut().ok_or_else(|| Error::new("the local has no data"))
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        *lock(&self.slot) = self.data.take();
    }
}

fn reserve(slot: &LocalSlot, length: u32) -> Buffer {
    let mut slot = lock(slot);
    let Some(data) = slot.as_mut().filter(|_| length > 0) else {
        return NO_BUFFER;
    };
    if data.input.len() < length as usize {
        data.input.resize(length as usize, 0);
    }
    Buffer {
        offset: data.input.as_mut_ptr() as usize as u32,
        length,
    }
}

fn prepare_local(slot: &LocalSlot, state: Operation<Box<dyn Any + Send>>) -> Result<Operation<()>, Error> {
    if lock(slot).is_some() {
        return Err(Error::new("the local is prepared already"));
    }
    let slot = slot.clone();
    Ok(Box::pin(async move {
        let state = state.await?;
        *lock(&slot) = Some(LocalData {
            state,
            input: Vec::new(),
            input_length: 0,
            output: Vec::new(),
        });
        Ok(())
    }))
}

// ---------------------------------------------------------------------------------------------------------------------
// execution: the locals of input steps and work steps

struct StepLocal {
    /// None if the step was not prepared, or was finished, when the host created the local
    step: Option<Arc<dyn RunningStep>>,
    index: u32,
    in_flight: InFlight,
    prepare: Task<()>,
    morsel: Task<Done>,
    finish: Task<Done>,
    data: LocalSlot,
}

/// The end of a morsel, or of a local.
struct Done {
    /// The local of a work step claims no further morsels
    exhausted: bool,
    report: wit::Report,
}

impl StepLocal {
    fn step(&self) -> Result<Arc<dyn RunningStep>, Error> {
        self.step
            .clone()
            .ok_or_else(|| Error::new("the step of the local was not prepared, or was finished"))
    }

    fn prepare(&self) -> Progress<()> {
        self.prepare.start(&self.in_flight, || {
            let setup = LocalStepSetup { index: self.index };
            prepare_local(&self.data, self.step()?.prepare_local_state(setup))
        })
    }

    fn operate(&self, operation: LocalOperation, mut lease: Lease) -> Result<Operation<Done>, Error> {
        let step = self.step()?;
        Ok(Box::pin(async move {
            let mut cx = Context::default();
            let data = lease.data()?;
            let input = data.input.get(..data.input_length).unwrap_or_default();
            let exhausted = step.operate(operation, data.state.as_mut(), &mut cx, input).await?;
            Ok(Done {
                exhausted,
                report: cx.reporter.report(),
            })
        }))
    }

    /// `consume` with the batch, `work` without.
    fn morsel(&self, batch: Option<Buffer>) -> Progress<Done> {
        self.morsel.start(&self.in_flight, || {
            let lease = match batch {
                Some(batch) => Lease::with_input(&self.data, batch)?,
                None => Lease::take(&self.data)?,
            };
            self.operate(LocalOperation::Morsel, lease)
        })
    }

    fn finish(&self) -> Progress<Done> {
        self.finish.start(&self.in_flight, || {
            self.operate(LocalOperation::Finish, Lease::take(&self.data)?)
        })
    }
}

pub struct InputStepLocal(StepLocal);

impl execution::GuestInputStepLocal for InputStepLocal {
    fn prepare(&self) -> wit::Completion {
        self.0.prepare().into()
    }

    fn prepare_resume(&self) -> wit::Completion {
        self.0.prepare.resume(&self.0.in_flight).into()
    }

    fn reserve(&self, length: u32) -> Buffer {
        reserve(&self.0.data, length)
    }

    fn consume(&self, batch: Buffer) -> execution::Emitted {
        self.0.morsel(Some(batch)).into()
    }

    fn consume_resume(&self) -> execution::Emitted {
        self.0.morsel.resume(&self.0.in_flight).into()
    }

    fn finish(&self) -> execution::Emitted {
        self.0.finish().into()
    }

    fn finish_resume(&self) -> execution::Emitted {
        self.0.finish.resume(&self.0.in_flight).into()
    }
}

pub struct WorkStepLocal(StepLocal);

impl execution::GuestWorkStepLocal for WorkStepLocal {
    fn prepare(&self) -> wit::Completion {
        self.0.prepare().into()
    }

    fn prepare_resume(&self) -> wit::Completion {
        self.0.prepare.resume(&self.0.in_flight).into()
    }

    fn work(&self) -> execution::Worked {
        self.0.morsel(None).into()
    }

    fn work_resume(&self) -> execution::Worked {
        self.0.morsel.resume(&self.0.in_flight).into()
    }

    fn finish(&self) -> execution::Emitted {
        self.0.finish().into()
    }

    fn finish_resume(&self) -> execution::Emitted {
        self.0.finish.resume(&self.0.in_flight).into()
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// execution: scalar steps and their locals

/// A prepared scalar step, shared with its locals: the function has no state of its own for it.
struct RunningScalar(Arc<dyn AnyScalar>);

pub struct ScalarStep {
    /// None once `prepare` started
    operator: Mutex<Option<Result<Arc<dyn AnyScalar>, Error>>>,
    in_flight: InFlight,
    prepare: Task<()>,
    finish: Task<()>,
    running: Arc<Mutex<Option<Arc<RunningScalar>>>>,
}

impl ScalarStep {
    fn new(operator: Result<Arc<dyn AnyScalar>, Error>) -> Self {
        Self {
            operator: Mutex::new(Some(operator)),
            in_flight: InFlight::default(),
            prepare: Task::default(),
            finish: Task::default(),
            running: Arc::default(),
        }
    }
}

impl execution::GuestScalarStep for ScalarStep {
    fn prepare(&self) -> wit::Completion {
        let started = self.prepare.start(&self.in_flight, || {
            let operator = lock(&self.operator).take();
            let operator = operator.ok_or_else(|| Error::new("the step is prepared already"))??;
            *lock(&self.running) = Some(Arc::new(RunningScalar(operator)));
            Ok(Box::pin(async { Ok(()) }))
        });
        started.into()
    }

    fn prepare_resume(&self) -> wit::Completion {
        self.prepare.resume(&self.in_flight).into()
    }

    fn create_local(&self, index: u32) -> execution::ScalarStepLocal {
        execution::ScalarStepLocal::new(ScalarStepLocal {
            step: lock(&self.running).clone(),
            index,
            in_flight: InFlight::default(),
            prepare: Task::default(),
            evaluate: Task::default(),
            finish: Task::default(),
            data: LocalSlot::default(),
        })
    }

    fn finish(&self) -> wit::Completion {
        let started = self.finish.start(&self.in_flight, || {
            take_unused(&self.running)?;
            Ok(Box::pin(async { Ok(()) }))
        });
        started.into()
    }

    fn finish_resume(&self) -> wit::Completion {
        self.finish.resume(&self.in_flight).into()
    }
}

pub struct ScalarStepLocal {
    /// None if the step was not prepared, or was finished, when the host created the local
    step: Option<Arc<RunningScalar>>,
    index: u32,
    in_flight: InFlight,
    prepare: Task<()>,
    evaluate: Task<execution::Column>,
    finish: Task<wit::Report>,
    data: LocalSlot,
}

impl ScalarStepLocal {
    fn function(&self) -> Result<Arc<dyn AnyScalar>, Error> {
        match &self.step {
            Some(step) => Ok(step.0.clone()),
            None => Err(Error::new("the step of the local was not prepared, or was finished")),
        }
    }
}

impl execution::GuestScalarStepLocal for ScalarStepLocal {
    fn prepare(&self) -> wit::Completion {
        let started = self.prepare.start(&self.in_flight, || {
            let setup = LocalStepSetup { index: self.index };
            prepare_local(&self.data, self.function()?.prepare_local_state(setup))
        });
        started.into()
    }

    fn prepare_resume(&self) -> wit::Completion {
        self.prepare.resume(&self.in_flight).into()
    }

    fn reserve(&self, length: u32) -> Buffer {
        reserve(&self.data, length)
    }

    fn evaluate(&self, batch: Buffer) -> execution::Evaluated {
        let started = self.evaluate.start(&self.in_flight, || {
            let (function, mut lease) = (self.function()?, Lease::with_input(&self.data, batch)?);
            Ok(Box::pin(async move {
                let mut cx = Reporter::default();
                let data = lease.data()?;
                let input = data.input.get(..data.input_length).unwrap_or_default();
                data.output = function.evaluate(data.state.as_mut(), input, &mut cx).await?;
                Ok(execution::Column {
                    values: task::buffer(&data.output)?,
                    report: cx.report(),
                })
            }))
        });
        started.into()
    }

    fn evaluate_resume(&self) -> execution::Evaluated {
        self.evaluate.resume(&self.in_flight).into()
    }

    fn finish(&self) -> execution::Reported {
        let started = self.finish.start(&self.in_flight, || {
            let (function, mut lease) = (self.function()?, Lease::take(&self.data)?);
            Ok(Box::pin(async move {
                let mut cx = Reporter::default();
                function
                    .finish_local_state(lease.data()?.state.as_mut(), &mut cx)
                    .await?;
                Ok(cx.report())
            }))
        });
        started.into()
    }

    fn finish_resume(&self) -> execution::Reported {
        self.finish.resume(&self.in_flight).into()
    }
}
