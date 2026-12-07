//! Functions that exercise suspension, yielding, parallelism and preemption; settings parametrize them. Functions with
//! table inputs are in `inputs`, scalar functions and Arrow outputs in `simple`, those that read external sources in
//! `external`.
//!
//! None of them depends on timing: every function waits for a condition that the host establishes (a response, a
//! yield request, a partner morsel), so a correct host makes it finish and a broken one makes it hang, which the test
//! timeout reports.

mod external;
mod inputs;
mod simple;

use std::hint::spin_loop;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use dbdcx::Error;
use dbdcx::functions::{
    BoxedWorkStep, Context, Description, Function, HostContext, InputDescriptor, LocalStepSetup, Metadata, Morsel,
    StepOptions, StepSetup, Unit, WorkStep,
};
use dbdcx::runtime::http::Request;

pub use external::{ReadExternalRange, ReadExternalSources};
pub use inputs::{EnrichRows, FetchRows, SumRows};
pub use simple::{BatchNumber, Double, Integers, NumberJson, PageLength};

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
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_executor(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        let pages = u32::try_from(setting(metadata, "pages")?).map_err(|_| Error::new("too many pages"))?;
        Ok(Self {
            next: AtomicU32::new(0),
            pages,
        })
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok(Some(self.boxed()))
    }
}

impl WorkStep for FetchPages {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        StepOptions::new("fetch").unit(Unit::Items).estimate(self.pages.into())
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        let page = self.next.fetch_add(1, Ordering::Relaxed);
        if page >= self.pages {
            return Ok(Morsel::Done);
        }
        cx.emit(fetch_page(cx, page).await?.into_bytes()).await?;
        cx.progress(1);
        Ok(Morsel::More)
    }
}

/// One morsel per local; each waits until all `parties` morsels of the step arrived. They only meet if they run at the
/// same time on different instances. Setting: `parties`.
pub struct Rendezvous {
    /// The morsels that arrived, shared by the locals
    arrived: AtomicU32,
    parties: u32,
}

impl Function for Rendezvous {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_executor(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        let parties = u32::try_from(setting(metadata, "parties")?).map_err(|_| Error::new("too many parties"))?;
        Ok(Self {
            arrived: AtomicU32::new(0),
            parties,
        })
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok(Some(self.boxed()))
    }
}

impl WorkStep for Rendezvous {
    /// Whether this local's morsel met the others
    type LocalState = bool;

    fn options(&self) -> StepOptions {
        StepOptions::new("rendezvous")
    }

    async fn prepare_local_state(&self, _: &LocalStepSetup, _: &HostContext) -> Result<bool, Error> {
        Ok(false)
    }

    async fn work(&self, met: &mut bool, cx: &mut Context) -> Result<Morsel, Error> {
        if *met {
            return Ok(Morsel::Done);
        }
        self.arrived.fetch_add(1, Ordering::SeqCst);
        while self.arrived.load(Ordering::SeqCst) < self.parties {
            spin_loop();
        }
        *met = true;
        cx.emit(b"met".to_vec()).await?;
        Ok(Morsel::More)
    }
}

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

/// Only for planning: describes a serial breaking input, a serial pipelined input and a parallel pipelined input.
pub struct DescribeInputs;

impl Function for DescribeInputs {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Ok(Description {
            inputs: vec![
                InputDescriptor::breaking().serial(),
                InputDescriptor::pipelined().serial(),
                InputDescriptor::pipelined(),
            ],
            ..no_columns()?
        })
    }

    async fn prepare_executor(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self)
    }
}

/// One morsel that spins until the host asks it to yield, yields once and emits `yielded`.
#[derive(Default)]
pub struct WaitForYieldRequest {
    claimed: AtomicBool,
}

impl Function for WaitForYieldRequest {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_executor(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self::default())
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok(Some(self.boxed()))
    }
}

impl WorkStep for WaitForYieldRequest {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        StepOptions::new("wait for a yield request")
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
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
#[derive(Default)]
pub struct SpinUntilFlag {
    claimed: AtomicBool,
}

impl Function for SpinUntilFlag {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_executor(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self::default())
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok(Some(self.boxed()))
    }
}

impl WorkStep for SpinUntilFlag {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        StepOptions::new("spin until the flag")
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if self.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        spin_until_yield_requested(cx);
        cx.emit(b"released".to_vec()).await?;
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

/// Fetches a page of the mock server.
async fn fetch_page(cx: &HostContext, page: u32) -> Result<String, Error> {
    let response = cx.http(Request::get(format!("http://mock/pages/{page}"))).await?;
    if response.status != 200 {
        return Err(Error::new(format!("page {page}: HTTP {}", response.status)));
    }
    String::from_utf8(response.body).map_err(|_| Error::new(format!("page {page} is not UTF-8")))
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

/// Reads the field in its first argument, of the secret of type `credentials` for the URL in its second, and emits two
/// rows: the value and a NULL.
pub struct ReadSecret {
    value: String,
    claimed: AtomicBool,
}

impl Function for ReadSecret {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::from_schema(&Schema::new(vec![Field::new("value", DataType::Utf8, true)]))
    }

    async fn prepare_executor(metadata: &Metadata, cx: &HostContext) -> Result<Self, Error> {
        let (field, url) = (metadata.string_argument(0)?, metadata.string_argument(1)?);
        let binding = metadata.secret("credentials").ok_or("the call has no credentials")?;
        Ok(Self {
            value: cx.read_secret(binding, &field, &url)?,
            claimed: AtomicBool::new(false),
        })
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok(Some(self.boxed()))
    }
}

impl WorkStep for ReadSecret {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        StepOptions::new("read secret")
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if self.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        let values = Arc::new(StringArray::from(vec![Some(self.value.as_str()), None])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("value", values)]).map_err(|e| Error::new(e.to_string()))?;
        cx.emit_batch(&batch).await?;
        Ok(Morsel::More)
    }
}

/// A lock in the shared heap, held by lock_hold and taken by lock_touch.
static LOCK: Mutex<u64> = Mutex::new(0);
/// 1 while lock_hold holds LOCK; the host reads it at the address that lock_hold emits first.
static HELD: AtomicU32 = AtomicU32::new(0);

/// One morsel that first emits the address of HELD (4 bytes, little-endian), then takes LOCK, sets HELD and keeps the
/// lock until the host sets its yield flag, without suspending; then it emits the value it left in LOCK.
#[derive(Default)]
pub struct LockHold {
    claimed: AtomicBool,
}

impl Function for LockHold {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_executor(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self::default())
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok(Some(self.boxed()))
    }
}

impl WorkStep for LockHold {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        StepOptions::new("lock hold")
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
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
#[derive(Default)]
pub struct LockTouch {
    claimed: AtomicBool,
}

impl Function for LockTouch {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_executor(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self::default())
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok(Some(self.boxed()))
    }
}

impl WorkStep for LockTouch {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        StepOptions::new("lock touch")
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if self.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        let value = *LOCK.lock().map_err(|_| Error::new("poisoned"))?;
        cx.emit(value.to_le_bytes().to_vec()).await?;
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
    scalar "double" => Double,
    scalar "page_length" => PageLength,
    scalar "batch_number" => BatchNumber,
    scalar "number_json" => NumberJson,
    table "integers" => Integers,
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
    table "read_secret" => ReadSecret,
    table "read_external_sources" => ReadExternalSources,
    table "read_external_range" => ReadExternalRange,
    table "live_states" => LiveStates,
}
