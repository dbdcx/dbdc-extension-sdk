//! Steps: the traits that authors implement, and steps with their types erased for the dispatch.

use std::any::Any;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};

use super::model::{LocalStepSetup, Morsel, StepKind, StepOptions, StepSetup};
use super::{Context, Function, HostContext};
use crate::worker::abi::Error;

/// A step without input: its locals claim morsels in `work` until there are none. Returned by [`Function::begin_work`]
/// and by the `finish` of the step before it.
///
/// `Self` is the state of the step, shared by its locals. It owns what the step needs, usually the result of the step
/// before it.
pub trait WorkStep: Sized + Send + Sync + 'static {
    /// The state of one local: one morsel at a time. `()` for none.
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
    /// The state of one local: one batch at a time. `()` for none.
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
    options: StepOptions,
    step: Box<dyn StepObject>,
}

/// An input step of any type: [`InputStep::boxed`].
pub struct BoxedInputStep(Box<dyn StepObject>);

/// An operation that may suspend. It owns what it uses, so its parents stay until it completes or is canceled.
pub(super) type Operation<T> = Pin<Box<dyn Future<Output = Result<T, Error>> + Send>>;

/// An operation on a local that has a report.
#[derive(Clone, Copy)]
pub(super) enum LocalOperation {
    Consume,
    Work,
    FinishLocalState,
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

/// What both kinds of steps have in common.
trait Hooks: Sized + Send + Sync + 'static {
    type LocalState: Send + 'static;

    fn prepare(&mut self, setup: &StepSetup, cx: &HostContext) -> impl Future<Output = Result<(), Error>> + Send;
    fn prepare_local_state(
        &self,
        setup: &LocalStepSetup,
        cx: &HostContext,
    ) -> impl Future<Output = Result<Self::LocalState, Error>> + Send;
    /// Returns whether the local claims no further morsels.
    fn operate(
        &self,
        operation: LocalOperation,
        local: &mut Self::LocalState,
        cx: &mut Context,
        input: &[u8],
    ) -> impl Future<Output = Result<bool, Error>> + Send;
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
    ) -> Result<bool, Error> {
        match operation {
            LocalOperation::Consume => Err(Error::new("a work step consumes no input")),
            LocalOperation::Work => Ok(self.0.work(local, cx).await? == Morsel::Done),
            LocalOperation::FinishLocalState => self.0.finish_local_state(local, cx).await.map(|()| false),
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
    ) -> Result<bool, Error> {
        match operation {
            LocalOperation::Consume => self.0.consume(local, cx, input).await.map(|()| false),
            LocalOperation::Work => Err(Error::new("an input step has no work")),
            LocalOperation::FinishLocalState => self.0.finish_local_state(local, cx).await.map(|()| false),
        }
    }

    async fn finish(self, cx: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        self.0.finish(cx).await
    }
}

/// A step of a function that is not prepared yet, with the type of the step erased.
trait StepObject: Send + Sync {
    fn prepare<'a>(&'a mut self, setup: &'a StepSetup) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;
    fn start(self: Box<Self>, query: Arc<dyn AnyQuery>) -> Arc<dyn RunningStep>;
}

impl<H: Hooks> StepObject for H {
    fn prepare<'a>(&'a mut self, setup: &'a StepSetup) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async move { Hooks::prepare(self, setup, &HostContext::default()).await })
    }

    fn start(self: Box<Self>, query: Arc<dyn AnyQuery>) -> Arc<dyn RunningStep> {
        Arc::new(Running { hooks: *self, query })
    }
}

/// A prepared step with the types of the step and its function erased.
pub(super) trait RunningStep: Send + Sync {
    fn prepare_local_state(self: Arc<Self>, setup: LocalStepSetup) -> Operation<Box<dyn Any + Send>>;
    /// Returns whether the local claims no further morsels.
    fn operate<'a>(
        &'a self,
        operation: LocalOperation,
        local: &'a mut (dyn Any + Send),
        cx: &'a mut Context,
        input: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = Result<bool, Error>> + Send + 'a>>;
    /// Consumes the step; returns the encoded next step, or none. The caller holds the only reference.
    fn finish(self: Arc<Self>) -> Operation<Option<Vec<u8>>>;
}

struct Running<H> {
    hooks: H,
    query: Arc<dyn AnyQuery>,
}

impl<H: Hooks> RunningStep for Running<H> {
    fn prepare_local_state(self: Arc<Self>, setup: LocalStepSetup) -> Operation<Box<dyn Any + Send>> {
        Box::pin(async move {
            let local = self.hooks.prepare_local_state(&setup, &HostContext::default()).await?;
            Ok(Box::new(local) as Box<dyn Any + Send>)
        })
    }

    fn operate<'a>(
        &'a self,
        operation: LocalOperation,
        local: &'a mut (dyn Any + Send),
        cx: &'a mut Context,
        input: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = Result<bool, Error>> + Send + 'a>> {
        Box::pin(async move {
            let local = local
                .downcast_mut::<H::LocalState>()
                .ok_or_else(|| Error::new("the local belongs to another step"))?;
            self.hooks.operate(operation, local, cx, input).await
        })
    }

    fn finish(self: Arc<Self>) -> Operation<Option<Vec<u8>>> {
        Box::pin(async move {
            let Running { hooks, query } = Arc::try_unwrap(self).map_err(|_| Error::new("the step is still in use"))?;
            let next = hooks.finish(&HostContext::default()).await?;
            query.announce(next)
        })
    }
}

/// The query of a call site with its function's type erased.
pub(super) trait AnyQuery: Send + Sync {
    /// Returns the encoded first work step, or none.
    fn begin_work(self: Arc<Self>) -> Operation<Option<Vec<u8>>>;
    fn prepare_step(self: Arc<Self>, kind: StepKind, setup: StepSetup) -> Operation<Arc<dyn RunningStep>>;
    /// Gives a step the id by which the host prepares it, and encodes it.
    fn announce(&self, step: Option<BoxedWorkStep>) -> Result<Option<Vec<u8>>, Error>;
}

/// The function of a call site and the work steps that the host knows but has not prepared.
pub(super) struct Query<F> {
    /// None once `begin-work` started: it consumes the function
    function: Mutex<Option<F>>,
    announced: Mutex<Announced>,
}

#[derive(Default)]
struct Announced {
    last_id: u32,
    steps: HashMap<u32, Box<dyn StepObject>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

impl<F: Function> Query<F> {
    pub(super) fn new(function: F) -> Self {
        Self {
            function: Mutex::new(Some(function)),
            announced: Mutex::default(),
        }
    }
}

/// An announced step that is being prepared. Dropped before it started, e.g. canceled, it is announced again.
struct Preparing<'a> {
    announced: &'a Mutex<Announced>,
    id: u32,
    step: Option<Box<dyn StepObject>>,
}

impl Drop for Preparing<'_> {
    fn drop(&mut self) {
        if let Some(step) = self.step.take() {
            lock(self.announced).steps.insert(self.id, step);
        }
    }
}

impl<F: Function> AnyQuery for Query<F> {
    fn begin_work(self: Arc<Self>) -> Operation<Option<Vec<u8>>> {
        Box::pin(async move {
            let function = lock(&self.function).take();
            let function = function.ok_or_else(|| Error::new("the work of the query began already"))?;
            let first = function.begin_work(&HostContext::default()).await?;
            self.announce(first)
        })
    }

    fn prepare_step(self: Arc<Self>, kind: StepKind, setup: StepSetup) -> Operation<Arc<dyn RunningStep>> {
        Box::pin(async move {
            let step = match kind {
                StepKind::Input(input) => {
                    let step = lock(&self.function).as_ref().map(|function| function.input_step(input));
                    let step = step.ok_or_else(|| Error::new("the work of the query began already"))?;
                    let BoxedInputStep(mut step) = step?;
                    step.prepare(&setup).await?;
                    Some(step)
                }
                StepKind::Work(id) => {
                    let step = lock(&self.announced).steps.remove(&id);
                    let mut preparing = Preparing {
                        announced: &self.announced,
                        id,
                        step,
                    };
                    if let Some(step) = &mut preparing.step {
                        step.prepare(&setup).await?;
                    }
                    preparing.step.take()
                }
            };
            let step = step.ok_or_else(|| Error::new("the step was not returned, or is prepared already"))?;
            Ok(step.start(self))
        })
    }

    fn announce(&self, step: Option<BoxedWorkStep>) -> Result<Option<Vec<u8>>, Error> {
        let Some(BoxedWorkStep { options, step }) = step else {
            return Ok(None);
        };
        let mut announced = lock(&self.announced);
        announced.last_id += 1;
        let id = announced.last_id;
        announced.steps.insert(id, step);
        Ok(Some(options.encode(id)))
    }
}
