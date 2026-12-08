//! Steps: the traits that authors implement, and steps with their types erased for the interfaces.

use std::any::Any;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};

use super::model::{LocalStepSetup, Morsel, StepOptions, StepSetup};
use super::{Context, Function, HostContext};
use crate::runtime::Error;
use crate::runtime::task::Operation;

/// A step without input: its locals claim morsels in `work` until there are none. Returned by [`Function::begin_work`]
/// and by the `finish` of the step before it.
///
/// `Self` is the state of the step, shared by its locals. It owns what the step needs, usually the result of the step
/// before it.
pub trait WorkStep: Sized + Send + Sync + 'static {
    /// The state of one local: one morsel at a time. `()` for none. It is dropped with the local, also after an error or a
    /// cancellation, when `finish_local_state` is not called.
    type LocalState: Send + 'static;

    /// What the host learns about the step before it runs.
    fn options(&self) -> StepOptions;

    /// Before the first local, once the host knows how it runs the step.
    fn prepare(&mut self, _setup: &StepSetup, _cx: &HostContext) -> impl Future<Output = Result<(), Error>> + Send {
        async { Ok(()) }
    }

    /// The state of a new local. Can be left out if `LocalState` is `()`.
    fn prepare_local_state(
        &self,
        _setup: &LocalStepSetup,
        _cx: &HostContext,
    ) -> impl Future<Output = Result<Self::LocalState, Error>> + Send {
        async { no_state() }
    }

    /// Claims one morsel and does it, or returns [`Morsel::Done`].
    fn work(
        &self,
        local: &mut Self::LocalState,
        cx: &mut Context,
    ) -> impl Future<Output = Result<Morsel, Error>> + Send;

    /// The local leaves the step on the success path: flush, or merge into the step.
    fn finish_local_state(
        &self,
        _local: &mut Self::LocalState,
        _cx: &mut Context,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        async { Ok(()) }
    }

    /// The barrier of the step on the success path, after every local is gone: the next work step, or none. The step
    /// can move its state into the next one. The last step of an input's tail leaves its result in what it shares with
    /// the function.
    fn finish(self, _cx: &HostContext) -> impl Future<Output = Result<Option<BoxedWorkStep>, Error>> + Send {
        async { Ok(None) }
    }

    fn boxed(self) -> BoxedWorkStep {
        BoxedWorkStep {
            options: self.options(),
            step: Box::new(Work(self)),
        }
    }
}

/// The step of a table input: its locals consume the batches that the host delivers. Returned by
/// [`Function::input_step`]. `Self` is the state of the step, shared by its locals.
pub trait InputStep: Sized + Send + Sync + 'static {
    /// The state of one local: one batch at a time. `()` for none. It is dropped with the local, also after an error or a
    /// cancellation, when `finish_local_state` is not called.
    type LocalState: Send + 'static;

    /// Before the first local, once the host knows how it runs the step.
    fn prepare(&mut self, _setup: &StepSetup, _cx: &HostContext) -> impl Future<Output = Result<(), Error>> + Send {
        async { Ok(()) }
    }

    /// The state of a new local. Can be left out if `LocalState` is `()`.
    fn prepare_local_state(
        &self,
        _setup: &LocalStepSetup,
        _cx: &HostContext,
    ) -> impl Future<Output = Result<Self::LocalState, Error>> + Send {
        async { no_state() }
    }

    /// One batch of the input: an Arrow IPC stream.
    fn consume(
        &self,
        local: &mut Self::LocalState,
        cx: &mut Context,
        input: &[u8],
    ) -> impl Future<Output = Result<(), Error>> + Send;

    /// The input is exhausted and the local leaves the step on the success path: flush, or merge into the step.
    fn finish_local_state(
        &self,
        _local: &mut Self::LocalState,
        _cx: &mut Context,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        async { Ok(()) }
    }

    /// The barrier of the step on the success path, after every local is gone: the first work step of the input's tail,
    /// or none. What [`Function::begin_work`] needs goes into what the step shares with the function.
    fn finish(self, _cx: &HostContext) -> impl Future<Output = Result<Option<BoxedWorkStep>, Error>> + Send {
        async { Ok(None) }
    }

    fn boxed(self) -> BoxedInputStep {
        BoxedInputStep(Box::new(Input(self)))
    }
}

/// A work step of any type: [`WorkStep::boxed`].
pub struct BoxedWorkStep {
    pub(super) options: StepOptions,
    pub(super) step: Box<dyn StepObject>,
}

/// An input step of any type: [`InputStep::boxed`].
pub struct BoxedInputStep(pub(super) Box<dyn StepObject>);

/// A function of a local that reports.
#[derive(Clone, Copy)]
pub(super) enum LocalOperation {
    /// `consume` of an input step, `work` of a work step, `evaluate` of a scalar function
    Morsel,
    Finish,
}

/// How a function of a local ended.
pub(super) enum Operated {
    More,
    /// The local claims no further morsels
    Done,
    /// An Arrow stream with the results of a scalar function
    Column(Vec<u8>),
}

/// The state if a function or a step leaves out the hook that prepares it: only `()`. Another type does not compile,
/// unless it has no size; then it is an error at runtime.
pub(super) fn no_state<T: 'static>() -> Result<T, Error> {
    const {
        assert!(
            size_of::<T>() == 0,
            "this state is not (): implement the hook that prepares it"
        )
    }
    (Box::new(()) as Box<dyn Any>)
        .downcast::<T>()
        .map(|state| *state)
        .map_err(|_| Error::new("a state is not (), but the hook that prepares it is missing"))
}

/// What all steps have in common.
pub(super) trait Hooks: Sized + Send + Sync + 'static {
    type LocalState: Send + 'static;

    fn prepare(&mut self, setup: &StepSetup, cx: &HostContext) -> impl Future<Output = Result<(), Error>> + Send;
    fn prepare_local_state(
        &self,
        setup: &LocalStepSetup,
        cx: &HostContext,
    ) -> impl Future<Output = Result<Self::LocalState, Error>> + Send;
    fn operate(
        &self,
        operation: LocalOperation,
        local: &mut Self::LocalState,
        cx: &mut Context,
        input: &[u8],
    ) -> impl Future<Output = Result<Operated, Error>> + Send;
    fn finish(self, cx: &HostContext) -> impl Future<Output = Result<Option<BoxedWorkStep>, Error>> + Send;
}

struct Work<S>(S);

impl<S: WorkStep> Hooks for Work<S> {
    type LocalState = S::LocalState;

    async fn prepare(&mut self, setup: &StepSetup, cx: &HostContext) -> Result<(), Error> {
        self.0.prepare(setup, cx).await
    }

    async fn prepare_local_state(&self, setup: &LocalStepSetup, cx: &HostContext) -> Result<S::LocalState, Error> {
        self.0.prepare_local_state(setup, cx).await
    }

    async fn operate(
        &self,
        operation: LocalOperation,
        local: &mut S::LocalState,
        cx: &mut Context,
        _: &[u8],
    ) -> Result<Operated, Error> {
        match operation {
            LocalOperation::Morsel => Ok(match self.0.work(local, cx).await? {
                Morsel::More => Operated::More,
                Morsel::Done => Operated::Done,
            }),
            LocalOperation::Finish => self.0.finish_local_state(local, cx).await.map(|()| Operated::More),
        }
    }

    async fn finish(self, cx: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        self.0.finish(cx).await
    }
}

struct Input<S>(S);

impl<S: InputStep> Hooks for Input<S> {
    type LocalState = S::LocalState;

    async fn prepare(&mut self, setup: &StepSetup, cx: &HostContext) -> Result<(), Error> {
        self.0.prepare(setup, cx).await
    }

    async fn prepare_local_state(&self, setup: &LocalStepSetup, cx: &HostContext) -> Result<S::LocalState, Error> {
        self.0.prepare_local_state(setup, cx).await
    }

    async fn operate(
        &self,
        operation: LocalOperation,
        local: &mut S::LocalState,
        cx: &mut Context,
        input: &[u8],
    ) -> Result<Operated, Error> {
        match operation {
            LocalOperation::Morsel => self.0.consume(local, cx, input).await.map(|()| Operated::More),
            LocalOperation::Finish => self.0.finish_local_state(local, cx).await.map(|()| Operated::More),
        }
    }

    async fn finish(self, cx: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        self.0.finish(cx).await
    }
}

/// A step of a function that is not prepared yet, with the type of the step erased.
pub(super) trait StepObject: Send + Sync {
    /// Prepares the step, after which its locals can use it.
    fn prepare(self: Box<Self>, setup: StepSetup) -> Operation<Arc<dyn RunningStep>>;
}

impl<H: Hooks> StepObject for H {
    fn prepare(mut self: Box<Self>, setup: StepSetup) -> Operation<Arc<dyn RunningStep>> {
        Box::pin(async move {
            Hooks::prepare(&mut *self, &setup, &HostContext::default()).await?;
            Ok(Arc::new(Running(*self)) as Arc<dyn RunningStep>)
        })
    }
}

/// A prepared step with its type erased.
pub(super) trait RunningStep: Send + Sync {
    fn prepare_local_state(self: Arc<Self>, setup: LocalStepSetup) -> Operation<Box<dyn Any + Send>>;
    fn operate<'a>(
        &'a self,
        operation: LocalOperation,
        local: &'a mut (dyn Any + Send),
        cx: &'a mut Context,
        input: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = Result<Operated, Error>> + Send + 'a>>;
    /// Consumes the step; returns the next step, or none. The caller holds the only reference.
    fn finish(self: Arc<Self>) -> Operation<Option<BoxedWorkStep>>;
}

struct Running<H>(H);

impl<H: Hooks> RunningStep for Running<H> {
    fn prepare_local_state(self: Arc<Self>, setup: LocalStepSetup) -> Operation<Box<dyn Any + Send>> {
        Box::pin(async move {
            let local = self.0.prepare_local_state(&setup, &HostContext::default()).await?;
            Ok(Box::new(local) as Box<dyn Any + Send>)
        })
    }

    fn operate<'a>(
        &'a self,
        operation: LocalOperation,
        local: &'a mut (dyn Any + Send),
        cx: &'a mut Context,
        input: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = Result<Operated, Error>> + Send + 'a>> {
        Box::pin(async move {
            let local = local
                .downcast_mut::<H::LocalState>()
                .ok_or_else(|| Error::new("the local belongs to another step"))?;
            self.0.operate(operation, local, cx, input).await
        })
    }

    fn finish(self: Arc<Self>) -> Operation<Option<BoxedWorkStep>> {
        Box::pin(async move {
            let Running(hooks) = Arc::try_unwrap(self).map_err(|_| Error::new("the step is still in use"))?;
            hooks.finish(&HostContext::default()).await
        })
    }
}

/// The executor of a function with its type erased.
pub trait AnyExecutor: Send + Sync {
    fn input_step(&self, input: u32) -> Result<BoxedInputStep, Error>;
    /// Consumes the function; returns the first work step, or none.
    fn begin_work(&self) -> Result<Operation<Option<BoxedWorkStep>>, Error>;
}

/// The function of a call site: None once `begin-work` started, which consumes it.
pub(super) struct Executor<F>(Mutex<Option<F>>);

const BEGAN: &str = "the work of the executor began already";

impl<F: Function> Executor<F> {
    pub(super) fn new(function: F) -> Self {
        Self(Mutex::new(Some(function)))
    }

    fn lock(&self) -> MutexGuard<'_, Option<F>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl<F: Function> AnyExecutor for Executor<F> {
    fn input_step(&self, input: u32) -> Result<BoxedInputStep, Error> {
        self.lock().as_ref().ok_or_else(|| Error::new(BEGAN))?.input_step(input)
    }

    fn begin_work(&self) -> Result<Operation<Option<BoxedWorkStep>>, Error> {
        let function = self.lock().take().ok_or_else(|| Error::new(BEGAN))?;
        Ok(Box::pin(
            async move { function.begin_work(&HostContext::default()).await },
        ))
    }
}
