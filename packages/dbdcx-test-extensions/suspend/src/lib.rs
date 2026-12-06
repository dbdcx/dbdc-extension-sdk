//! Table functions that exercise suspension, yielding, parallelism and preemption. Each has one work step; settings
//! parametrize them.
//!
//! None of them depends on timing: every function waits for a condition that the host establishes (a response, a
//! yield request, a partner morsel), so a correct host makes it finish and a broken one makes it hang, which the test
//! timeout reports.

mod inputs;

use std::hint::spin_loop;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Mutex, OnceLock};

use arrow_schema::{DataType, Field, Schema};
use dbdcx::Error;
use dbdcx::functions::{
    Context, Description, Function, HostContext, InputDescriptor, LocalStepSetup, Metadata, Morsel, Step, StepKind,
    StepSetup, Unit,
};
use dbdcx::worker::http::Request;

pub use inputs::{EnrichRows, FetchRows, SumRows};

/// Metric of wait_for_yield_request: how often it yielded.
const YIELDS: u32 = 1;

/// The description of the functions whose output is plain bytes for the tests, not Arrow.
fn no_columns() -> Result<Description, Error> {
    Description::from_schema(&Schema::empty())
}

fn setting(metadata: &Metadata, name: &str) -> Result<u64, Error> {
    let value = metadata
        .setting_i64(name)
        .ok_or_else(|| Error::new(format!("setting {name} is missing")))?;
    u64::try_from(value).map_err(|_| Error::new(format!("setting {name} is negative")))
}

/// Spins until the host sets this instance's yield flag.
fn spin_until_yield_requested(cx: &Context) {
    while !cx.should_yield() {
        spin_loop();
    }
}

/// Claims pages, fetches each from `http://mock/pages/<n>` and emits the body. Setting: `pages`.
pub struct FetchPages {
    next: AtomicU32,
    pages: u32,
}

impl Function for FetchPages {
    type StepState = ();
    type LocalStepState = ();

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_query(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        let pages = u32::try_from(setting(metadata, "pages")?).map_err(|_| Error::new("too many pages"))?;
        Ok(Self {
            next: AtomicU32::new(0),
            pages,
        })
    }

    async fn begin_work(&self, _: &HostContext) -> Result<Option<Step>, Error> {
        Ok(Some(
            Step::new(1, "fetch")
                .emits()
                .unit(Unit::Items)
                .estimate(self.pages.into()),
        ))
    }

    async fn prepare_step(&self, _: &StepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }

    async fn prepare_local_step_state(&self, _: &(), _: &LocalStepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }

    async fn work(&self, _: &(), _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        let page = self.next.fetch_add(1, Ordering::Relaxed);
        if page >= self.pages {
            return Ok(Morsel::Done);
        }
        let response = cx.http(Request::get(format!("http://mock/pages/{page}"))).await?;
        if response.status != 200 {
            return Err(Error::new(format!("page {page}: HTTP {}", response.status)));
        }
        cx.emit(response.body).await?;
        cx.progress(1);
        Ok(Morsel::More)
    }
}

/// One morsel per local; each waits until all `parties` morsels of the step arrived. They only meet if they run at the
/// same time on different instances. The arrivals are step state: shared by the step's locals. Setting: `parties`.
pub struct Rendezvous {
    parties: u32,
}

impl Function for Rendezvous {
    /// The morsels that arrived
    type StepState = AtomicU32;
    /// Whether this local's morsel met the others
    type LocalStepState = bool;

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_query(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        let parties = u32::try_from(setting(metadata, "parties")?).map_err(|_| Error::new("too many parties"))?;
        Ok(Self { parties })
    }

    async fn begin_work(&self, _: &HostContext) -> Result<Option<Step>, Error> {
        Ok(Some(Step::new(1, "rendezvous").emits()))
    }

    async fn prepare_step(&self, _: &StepSetup, _: &HostContext) -> Result<AtomicU32, Error> {
        Ok(AtomicU32::new(0))
    }

    async fn prepare_local_step_state(
        &self,
        _: &AtomicU32,
        _: &LocalStepSetup,
        _: &HostContext,
    ) -> Result<bool, Error> {
        Ok(false)
    }

    async fn work(&self, arrived: &AtomicU32, met: &mut bool, cx: &mut Context) -> Result<Morsel, Error> {
        if *met {
            return Ok(Morsel::Done);
        }
        arrived.fetch_add(1, Ordering::SeqCst);
        while arrived.load(Ordering::SeqCst) < self.parties {
            spin_loop();
        }
        *met = true;
        cx.emit(b"met".to_vec()).await?;
        Ok(Morsel::More)
    }
}

/// One morsel per local, which emits `local <index> of <locals>` from the setups of the local and its step, so the
/// outputs show how many locals the host created. Setting: `max_parallelism`, the limit of the step, 0 for none.
pub struct CountLocals {
    max_parallelism: u32,
}

/// The local step state of count_locals.
pub struct CountedLocal {
    index: u32,
    emitted: bool,
}

impl Function for CountLocals {
    /// The locals that the host plans
    type StepState = u32;
    type LocalStepState = CountedLocal;

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_query(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        let max_parallelism = u32::try_from(setting(metadata, "max_parallelism")?)
            .map_err(|_| Error::new("max_parallelism is too large"))?;
        Ok(Self { max_parallelism })
    }

    async fn begin_work(&self, _: &HostContext) -> Result<Option<Step>, Error> {
        Ok(Some(
            Step::new(1, "count").emits().max_parallelism(self.max_parallelism),
        ))
    }

    async fn prepare_step(&self, setup: &StepSetup, _: &HostContext) -> Result<u32, Error> {
        Ok(setup.parallelism)
    }

    async fn prepare_local_step_state(
        &self,
        _: &u32,
        setup: &LocalStepSetup,
        _: &HostContext,
    ) -> Result<CountedLocal, Error> {
        Ok(CountedLocal {
            index: setup.index,
            emitted: false,
        })
    }

    async fn work(&self, locals: &u32, local: &mut CountedLocal, cx: &mut Context) -> Result<Morsel, Error> {
        if local.emitted {
            return Ok(Morsel::Done);
        }
        local.emitted = true;
        cx.emit(format!("local {} of {locals}", local.index).into_bytes())
            .await?;
        Ok(Morsel::More)
    }
}

/// Only for planning: describes a serial breaking input, a pipelined input with at most 4 locals and one without a
/// limit.
pub struct DescribeInputs;

impl Function for DescribeInputs {
    type StepState = ();
    type LocalStepState = ();

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Ok(Description {
            inputs: vec![
                InputDescriptor::breaking().max_parallelism(1),
                InputDescriptor::pipelined().max_parallelism(4),
                InputDescriptor::pipelined(),
            ],
            ..no_columns()?
        })
    }

    async fn prepare_query(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self)
    }

    async fn prepare_step(&self, _: &StepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }

    async fn prepare_local_step_state(&self, _: &(), _: &LocalStepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }
}

/// One morsel that spins until the host asks it to yield, yields once and emits `yielded`.
pub struct WaitForYieldRequest {
    claimed: AtomicBool,
}

impl Function for WaitForYieldRequest {
    type StepState = ();
    type LocalStepState = ();

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_query(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self {
            claimed: AtomicBool::new(false),
        })
    }

    async fn begin_work(&self, _: &HostContext) -> Result<Option<Step>, Error> {
        Ok(Some(Step::new(1, "wait for a yield request").emits()))
    }

    async fn prepare_step(&self, _: &StepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }

    async fn prepare_local_step_state(&self, _: &(), _: &LocalStepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }

    async fn work(&self, _: &(), _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if self.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        spin_until_yield_requested(cx);
        cx.add_metric(YIELDS, 1);
        cx.yield_now().await;
        cx.emit(b"yielded".to_vec()).await?;
        Ok(Morsel::More)
    }
}

/// One morsel that ignores cooperation: it spins until the host sets its yield flag, without ever suspending, then
/// emits `released`. Only preemption lets anything else run on its thread meanwhile.
pub struct SpinUntilFlag {
    claimed: AtomicBool,
}

impl Function for SpinUntilFlag {
    type StepState = ();
    type LocalStepState = ();

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_query(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self {
            claimed: AtomicBool::new(false),
        })
    }

    async fn begin_work(&self, _: &HostContext) -> Result<Option<Step>, Error> {
        Ok(Some(Step::new(1, "spin until the flag").emits()))
    }

    async fn prepare_step(&self, _: &StepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }

    async fn prepare_local_step_state(&self, _: &(), _: &LocalStepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }

    async fn work(&self, _: &(), _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if self.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        spin_until_yield_requested(cx);
        cx.emit(b"released".to_vec()).await?;
        Ok(Morsel::More)
    }
}

/// A chain of `steps` work steps: `begin_work` returns step 1, each `finish_step` the next. Every step has one
/// morsel, which emits `step <id>`; the step state holds the id that the host passed to `prepare_step`. Setting:
/// `steps`.
pub struct Chain {
    steps: u32,
}

/// The step state of a chain step.
pub struct ChainStep {
    id: u32,
    claimed: AtomicBool,
}

fn chain_step(id: u32) -> Step {
    Step::new(id, format!("step {id}")).emits()
}

impl Function for Chain {
    type StepState = ChainStep;
    type LocalStepState = ();

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_query(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        let steps = u32::try_from(setting(metadata, "steps")?).map_err(|_| Error::new("too many steps"))?;
        Ok(Self { steps })
    }

    async fn begin_work(&self, _: &HostContext) -> Result<Option<Step>, Error> {
        Ok((self.steps > 0).then(|| chain_step(1)))
    }

    async fn prepare_step(&self, setup: &StepSetup, _: &HostContext) -> Result<ChainStep, Error> {
        match &setup.kind {
            StepKind::Work(step) => Ok(ChainStep {
                id: step.id,
                claimed: AtomicBool::new(false),
            }),
            StepKind::Input(input) => Err(Error::new(format!("chain consumes no input, got input {input}"))),
        }
    }

    async fn prepare_local_step_state(&self, _: &ChainStep, _: &LocalStepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }

    async fn work(&self, step: &ChainStep, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if step.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        cx.emit(format!("step {}", step.id).into_bytes()).await?;
        Ok(Morsel::More)
    }

    async fn finish_step(&self, step: &ChainStep, _: &HostContext) -> Result<Option<Step>, Error> {
        Ok((step.id < self.steps).then(|| chain_step(step.id + 1)))
    }
}

/// Fetches a page between morsels.
async fn fetch_page(cx: &HostContext, page: u32) -> Result<String, Error> {
    let response = cx.http(Request::get(format!("http://mock/pages/{page}"))).await?;
    if response.status != 200 {
        return Err(Error::new(format!("page {page}: HTTP {}", response.status)));
    }
    String::from_utf8(response.body).map_err(|_| Error::new(format!("page {page} is not UTF-8")))
}

/// Waits on HTTP in every prepare operation, in `begin_work` and in `finish_step`, which then also yields. Page 0 is
/// the query state, pages 1 and 2 belong to the steps with these ids, page 3 to each local. Step 1 finishes with page
/// 4, work begins with page 5. Each step has one morsel, which emits the pages it got from the query, `begin_work`,
/// its step, its local and the step before it.
pub struct FetchInLifecycle {
    page: String,
    begun: OnceLock<String>,
    finished: OnceLock<String>,
}

/// The step state of fetch_in_lifecycle.
pub struct FetchedStep {
    id: u32,
    page: String,
    claimed: AtomicBool,
}

impl Function for FetchInLifecycle {
    type StepState = FetchedStep;
    type LocalStepState = String;

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_query(_: &Metadata, cx: &HostContext) -> Result<Self, Error> {
        Ok(Self {
            page: fetch_page(cx, 0).await?,
            begun: OnceLock::new(),
            finished: OnceLock::new(),
        })
    }

    async fn begin_work(&self, cx: &HostContext) -> Result<Option<Step>, Error> {
        let page = fetch_page(cx, 5).await?;
        self.begun.set(page).map_err(|_| Error::new("work began twice"))?;
        Ok(Some(Step::new(1, "first").emits()))
    }

    async fn prepare_step(&self, setup: &StepSetup, cx: &HostContext) -> Result<FetchedStep, Error> {
        let StepKind::Work(step) = &setup.kind else {
            return Err(Error::new("fetch_in_lifecycle consumes no input"));
        };
        Ok(FetchedStep {
            id: step.id,
            page: fetch_page(cx, step.id).await?,
            claimed: AtomicBool::new(false),
        })
    }

    async fn prepare_local_step_state(
        &self,
        _: &FetchedStep,
        _: &LocalStepSetup,
        cx: &HostContext,
    ) -> Result<String, Error> {
        fetch_page(cx, 3).await
    }

    async fn work(&self, step: &FetchedStep, local: &mut String, cx: &mut Context) -> Result<Morsel, Error> {
        if step.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        let begun = self.begun.get().map_or("none", String::as_str);
        let finished = self.finished.get().map_or("none", String::as_str);
        let output = format!("{}, {begun}, {}, {local}, {finished}", self.page, step.page);
        cx.emit(output.into_bytes()).await?;
        Ok(Morsel::More)
    }

    async fn finish_step(&self, step: &FetchedStep, cx: &HostContext) -> Result<Option<Step>, Error> {
        if step.id != 1 {
            return Ok(None);
        }
        let page = fetch_page(cx, 4).await?;
        cx.yield_now().await;
        self.finished
            .set(page)
            .map_err(|_| Error::new("step 1 finished twice"))?;
        Ok(Some(Step::new(2, "second").emits()))
    }
}

/// Infers its schema: `describe_call` fetches page 0, yields, names the output column after the page and leaves the
/// page to the execution as plan data. The execution fetches nothing; its one morsel emits `planned <page>`.
pub struct InferSchema {
    page: String,
    claimed: AtomicBool,
}

impl Function for InferSchema {
    type StepState = ();
    type LocalStepState = ();

    async fn describe_call(_: &Metadata, cx: &HostContext) -> Result<Description, Error> {
        let page = fetch_page(cx, 0).await?;
        cx.yield_now().await;
        let schema = Schema::new(vec![Field::new(&page, DataType::Utf8, false)]);
        Ok(Description {
            plan_data: Some(page.into_bytes()),
            ..Description::from_schema(&schema)?
        })
    }

    async fn prepare_query(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        let page = metadata
            .plan_data()
            .ok_or_else(|| Error::new("the plan data is missing"))?;
        Ok(Self {
            page: String::from_utf8(page.to_vec()).map_err(|_| Error::new("the plan data is not UTF-8"))?,
            claimed: AtomicBool::new(false),
        })
    }

    async fn begin_work(&self, _: &HostContext) -> Result<Option<Step>, Error> {
        Ok(Some(Step::new(1, "emit the plan data").emits()))
    }

    async fn prepare_step(&self, _: &StepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }

    async fn prepare_local_step_state(&self, _: &(), _: &LocalStepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }

    async fn work(&self, _: &(), _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if self.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        cx.emit(format!("planned {}", self.page).into_bytes()).await?;
        Ok(Morsel::More)
    }
}

/// A lock in the shared heap, held by lock_hold and taken by lock_touch.
static LOCK: Mutex<u64> = Mutex::new(0);
/// 1 while lock_hold holds LOCK; the host reads it at the address that lock_hold emits first.
static HELD: AtomicU32 = AtomicU32::new(0);

/// One morsel that first emits the address of HELD (4 bytes, little-endian), then takes LOCK, sets HELD and keeps the
/// lock until the host sets its yield flag, without suspending; then it emits the value it left in LOCK.
pub struct LockHold {
    claimed: AtomicBool,
}

impl Function for LockHold {
    type StepState = ();
    type LocalStepState = ();

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_query(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self {
            claimed: AtomicBool::new(false),
        })
    }

    async fn begin_work(&self, _: &HostContext) -> Result<Option<Step>, Error> {
        Ok(Some(Step::new(1, "lock hold").emits()))
    }

    async fn prepare_step(&self, _: &StepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }

    async fn prepare_local_step_state(&self, _: &(), _: &LocalStepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }

    async fn work(&self, _: &(), _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if self.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        let held = &HELD as *const AtomicU32 as usize as u32;
        cx.emit(held.to_le_bytes().to_vec()).await?;
        let value = {
            let mut guard = LOCK.lock().map_err(|_| Error::new("poisoned"))?;
            *guard += 1;
            HELD.store(1, Ordering::SeqCst);
            spin_until_yield_requested(cx);
            HELD.store(0, Ordering::SeqCst);
            *guard
        };
        cx.emit(value.to_le_bytes().to_vec()).await?;
        Ok(Morsel::More)
    }
}

/// One morsel that takes LOCK briefly and emits its value.
pub struct LockTouch {
    claimed: AtomicBool,
}

impl Function for LockTouch {
    type StepState = ();
    type LocalStepState = ();

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_query(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self {
            claimed: AtomicBool::new(false),
        })
    }

    async fn begin_work(&self, _: &HostContext) -> Result<Option<Step>, Error> {
        Ok(Some(Step::new(1, "lock touch").emits()))
    }

    async fn prepare_step(&self, _: &StepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }

    async fn prepare_local_step_state(&self, _: &(), _: &LocalStepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }

    async fn work(&self, _: &(), _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if self.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        let value = *LOCK.lock().map_err(|_| Error::new("poisoned"))?;
        cx.emit(value.to_le_bytes().to_vec()).await?;
        Ok(Morsel::More)
    }
}

dbdcx::export! {
    table "fetch_pages" => FetchPages,
    table "rendezvous" => Rendezvous,
    table "count_locals" => CountLocals,
    table "describe_inputs" => DescribeInputs,
    table "sum_rows" => SumRows,
    table "enrich_rows" => EnrichRows,
    table "fetch_rows" => FetchRows,
    table "wait_for_yield_request" => WaitForYieldRequest,
    table "spin_until_flag" => SpinUntilFlag,
    table "lock_hold" => LockHold,
    table "lock_touch" => LockTouch,
    table "chain" => Chain,
    table "fetch_in_lifecycle" => FetchInLifecycle,
    table "infer_schema" => InferSchema,
}
