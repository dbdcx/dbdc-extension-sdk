//! Functions that show the life of executors, steps and locals: chains of steps, serial steps, HTTP waits around the
//! morsels and while the call is planned, and which states live.

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use arrow_schema::{DataType, Field, Schema};
use dbdcx::Error;
use dbdcx::functions::{
    BoxedWorkStep, Context, Description, Function, HostContext, LocalStepSetup, Metadata, Morsel, StepOptions,
    StepSetup, WorkStep,
};
use dbdcx_test_extension_common::{fetch_page, no_columns, setting};

/// One morsel per local, which emits `local <index> of <locals>` from the setups of the local and its step, so the
/// outputs show how many locals the host created. Setting: `serial`, 1 for a serial step.
pub struct CountLocals {
    serial: bool,
    /// The locals that the host plans
    locals: u32,
}

impl Function for CountLocals {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_executor(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self {
            serial: setting(metadata, "serial")? == 1,
            locals: 0,
        })
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok(Some(self.boxed()))
    }
}

/// The local state of count_locals.
pub struct CountedLocal {
    index: u32,
    emitted: bool,
}

impl WorkStep for CountLocals {
    type LocalState = CountedLocal;

    fn options(&self) -> StepOptions {
        StepOptions {
            serial: self.serial,
            ..StepOptions::new("count")
        }
    }

    async fn prepare(&mut self, setup: &StepSetup, _: &HostContext) -> Result<(), Error> {
        self.locals = setup.parallelism;
        Ok(())
    }

    async fn prepare_local_state(&self, setup: &LocalStepSetup, _: &HostContext) -> Result<CountedLocal, Error> {
        Ok(CountedLocal {
            index: setup.index,
            emitted: false,
        })
    }

    async fn work(&self, local: &mut CountedLocal, cx: &mut Context) -> Result<Morsel, Error> {
        if local.emitted {
            return Ok(Morsel::Done);
        }
        local.emitted = true;
        let output = format!("local {} of {}", local.index, self.locals);
        cx.emit(output.into_bytes()).await?;
        Ok(Morsel::More)
    }
}

/// A chain of `steps` work steps: `begin_work` returns step 1, the `finish` of each step the next. Every step has one
/// morsel, which emits `step <number>`. Setting: `steps`.
pub struct Chain {
    steps: u32,
}

impl Function for Chain {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_executor(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        let steps = u32::try_from(setting(metadata, "steps")?).map_err(|_| Error::new("too many steps"))?;
        Ok(Self { steps })
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok((self.steps > 0).then(|| Link::new(1, self.steps).boxed()))
    }
}

struct Link {
    number: u32,
    steps: u32,
    claimed: AtomicBool,
}

impl Link {
    fn new(number: u32, steps: u32) -> Self {
        Self {
            number,
            steps,
            claimed: AtomicBool::new(false),
        }
    }
}

impl WorkStep for Link {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        StepOptions::new(format!("step {}", self.number))
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if self.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        cx.emit(format!("step {}", self.number).into_bytes()).await?;
        Ok(Morsel::More)
    }

    async fn finish(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok((self.number < self.steps).then(|| Link::new(self.number + 1, self.steps).boxed()))
    }
}

/// Waits on HTTP in every operation around the morsels; the `finish` of step 1 also yields. Page 0 is the executor
/// state, pages 1 and 2 belong to the steps with these numbers, page 3 to each local. Step 1 finishes with page 4, work
/// begins with page 5. Each step has one morsel, which emits the pages of the executor, `begin_work`, its step, its
/// local and the `finish` of the step before it.
pub struct FetchInLifecycle {
    page: String,
}

impl Function for FetchInLifecycle {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_executor(_: &Metadata, cx: &HostContext) -> Result<Self, Error> {
        let page = fetch_page(cx, 0).await?;
        Ok(Self { page })
    }

    async fn begin_work(self, cx: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        let begun = fetch_page(cx, 5).await?;
        let first = FetchedStep {
            number: 1,
            before: format!("{}, {begun}", self.page),
            page: String::new(),
            finished: "none".to_owned(),
            claimed: AtomicBool::new(false),
        };
        Ok(Some(first.boxed()))
    }
}

struct FetchedStep {
    number: u32,
    /// The pages of the executor and of `begin_work`
    before: String,
    /// The page of this step, once it is prepared
    page: String,
    /// The page of the `finish` of the step before
    finished: String,
    claimed: AtomicBool,
}

impl WorkStep for FetchedStep {
    type LocalState = String;

    fn options(&self) -> StepOptions {
        StepOptions::new(format!("step {}", self.number))
    }

    async fn prepare(&mut self, _: &StepSetup, cx: &HostContext) -> Result<(), Error> {
        self.page = fetch_page(cx, self.number).await?;
        Ok(())
    }

    async fn prepare_local_state(&self, _: &LocalStepSetup, cx: &HostContext) -> Result<String, Error> {
        fetch_page(cx, 3).await
    }

    async fn work(&self, local: &mut String, cx: &mut Context) -> Result<Morsel, Error> {
        if self.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        let output = format!("{}, {}, {local}, {}", self.before, self.page, self.finished);
        cx.emit(output.into_bytes()).await?;
        Ok(Morsel::More)
    }

    async fn finish(self, cx: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        if self.number != 1 {
            return Ok(None);
        }
        let finished = fetch_page(cx, 4).await?;
        cx.yield_now().await;
        let second = FetchedStep {
            number: 2,
            before: self.before,
            page: String::new(),
            finished,
            claimed: AtomicBool::new(false),
        };
        Ok(Some(second.boxed()))
    }
}

/// Infers its schema: `describe_call` fetches page 0, yields, names the output column after the page and leaves the
/// page to the execution as plan data. The execution fetches nothing; its one morsel emits `planned <page>`.
pub struct InferSchema {
    page: String,
    claimed: AtomicBool,
}

impl Function for InferSchema {
    async fn describe_call(_: &Metadata, cx: &HostContext) -> Result<Description, Error> {
        let page = fetch_page(cx, 0).await?;
        cx.yield_now().await;
        let schema = Schema::new(vec![Field::new(&page, DataType::Utf8, false)]);
        Ok(Description {
            plan_data: Some(page.into_bytes()),
            ..Description::from_schema(&schema)?
        })
    }

    async fn prepare_executor(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        let page = metadata
            .plan_data()
            .ok_or_else(|| Error::new("the plan data is missing"))?;
        Ok(Self {
            page: String::from_utf8(page.to_vec()).map_err(|_| Error::new("the plan data is not UTF-8"))?,
            claimed: AtomicBool::new(false),
        })
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok(Some(self.boxed()))
    }
}

impl WorkStep for InferSchema {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        StepOptions::new("emit the plan data")
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if self.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        cx.emit(format!("planned {}", self.page).into_bytes()).await?;
        Ok(Morsel::More)
    }
}

static LIVE_STEPS: AtomicU32 = AtomicU32::new(0);
static LIVE_LOCALS: AtomicU32 = AtomicU32::new(0);

/// Counts itself while it lives.
pub struct Counted(&'static AtomicU32);

impl Counted {
    fn new(live: &'static AtomicU32) -> Self {
        live.fetch_add(1, Ordering::Relaxed);
        Self(live)
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Emits how many of its steps and locals live in the runtime, e.g. `1 steps, 2 locals`.
pub struct LiveStates {
    _step: Counted,
}

impl Function for LiveStates {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_executor(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self {
            _step: Counted::new(&LIVE_STEPS),
        })
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok(Some(self.boxed()))
    }
}

impl WorkStep for LiveStates {
    type LocalState = Counted;

    fn options(&self) -> StepOptions {
        StepOptions::new("count what lives")
    }

    async fn prepare_local_state(&self, _: &LocalStepSetup, _: &HostContext) -> Result<Counted, Error> {
        Ok(Counted::new(&LIVE_LOCALS))
    }

    async fn work(&self, _: &mut Counted, cx: &mut Context) -> Result<Morsel, Error> {
        let (steps, locals) = (&LIVE_STEPS, &LIVE_LOCALS);
        let live = format!(
            "{} steps, {} locals",
            steps.load(Ordering::Relaxed),
            locals.load(Ordering::Relaxed)
        );
        cx.emit(live.into_bytes()).await?;
        Ok(Morsel::Done)
    }
}

dbdcx::export! {
    table "count_locals" => CountLocals,
    table "chain" => Chain,
    table "fetch_in_lifecycle" => FetchInLifecycle,
    table "infer_schema" => InferSchema,
    table "live_states" => LiveStates,
}
