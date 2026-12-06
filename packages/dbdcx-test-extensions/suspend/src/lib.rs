//! Functions that exercise suspension, yielding, parallelism and preemption; settings parametrize them. Functions with
//! table inputs are in `inputs`, scalar functions and Arrow outputs in `simple`.
//!
//! None of them depends on timing: every function waits for a condition that the host establishes (a response, a
//! yield request, a partner morsel), so a correct host makes it finish and a broken one makes it hang, which the test
//! timeout reports.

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
    SourceFunction, StepOptions, StepSetup, Unit, WorkStep,
};
use dbdcx::worker::http::Request;

pub use inputs::{EnrichRows, FetchRows, SumRows};
pub use simple::{BatchNumber, Double, Integers, PageLength};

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

impl SourceFunction for FetchPages {
    type GlobalState = Self;
    type LocalState = ();

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_global_state(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        let pages = u32::try_from(setting(metadata, "pages")?).map_err(|_| Error::new("too many pages"))?;
        Ok(Self {
            next: AtomicU32::new(0),
            pages,
        })
    }

    fn options(global: &Self) -> StepOptions {
        StepOptions::new("fetch")
            .unit(Unit::Items)
            .estimate(global.pages.into())
    }

    async fn work(global: &Self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        let page = global.next.fetch_add(1, Ordering::Relaxed);
        if page >= global.pages {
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

impl SourceFunction for Rendezvous {
    type GlobalState = Self;
    /// Whether this local's morsel met the others
    type LocalState = bool;

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_global_state(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        let parties = u32::try_from(setting(metadata, "parties")?).map_err(|_| Error::new("too many parties"))?;
        Ok(Self {
            arrived: AtomicU32::new(0),
            parties,
        })
    }

    fn options(_: &Self) -> StepOptions {
        StepOptions::new("rendezvous")
    }

    async fn prepare_local_state(_: &Self, _: &LocalStepSetup, _: &HostContext) -> Result<bool, Error> {
        Ok(false)
    }

    async fn work(global: &Self, met: &mut bool, cx: &mut Context) -> Result<Morsel, Error> {
        if *met {
            return Ok(Morsel::Done);
        }
        global.arrived.fetch_add(1, Ordering::SeqCst);
        while global.arrived.load(Ordering::SeqCst) < global.parties {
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

impl Function for CountLocals {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_query(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        let max_parallelism = u32::try_from(setting(metadata, "max_parallelism")?)
            .map_err(|_| Error::new("max_parallelism is too large"))?;
        Ok(Self { max_parallelism })
    }

    async fn begin_work(&self, _: &HostContext) -> Result<Option<BoxedWorkStep<Self>>, Error> {
        let count = Count {
            max_parallelism: self.max_parallelism,
            locals: 0,
        };
        Ok(Some(count.boxed()))
    }
}

struct Count {
    max_parallelism: u32,
    /// The locals that the host plans
    locals: u32,
}

/// The local state of count_locals.
struct CountedLocal {
    index: u32,
    emitted: bool,
}

impl WorkStep<CountLocals> for Count {
    type LocalState = CountedLocal;

    fn options(&self) -> StepOptions {
        StepOptions::new("count").emits().max_parallelism(self.max_parallelism)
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

/// Only for planning: describes a serial breaking input, a pipelined input with at most 4 locals and one without a
/// limit.
pub struct DescribeInputs;

impl Function for DescribeInputs {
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
}

/// One morsel that spins until the host asks it to yield, yields once and emits `yielded`.
#[derive(Default)]
pub struct WaitForYieldRequest {
    claimed: AtomicBool,
}

impl SourceFunction for WaitForYieldRequest {
    type GlobalState = Self;
    type LocalState = ();

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_global_state(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self::default())
    }

    fn options(_: &Self) -> StepOptions {
        StepOptions::new("wait for a yield request")
    }

    async fn work(global: &Self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if global.claimed.swap(true, Ordering::Relaxed) {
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

impl SourceFunction for SpinUntilFlag {
    type GlobalState = Self;
    type LocalState = ();

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_global_state(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self::default())
    }

    fn options(_: &Self) -> StepOptions {
        StepOptions::new("spin until the flag")
    }

    async fn work(global: &Self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if global.claimed.swap(true, Ordering::Relaxed) {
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

    async fn prepare_query(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        let steps = u32::try_from(setting(metadata, "steps")?).map_err(|_| Error::new("too many steps"))?;
        Ok(Self { steps })
    }

    async fn begin_work(&self, _: &HostContext) -> Result<Option<BoxedWorkStep<Self>>, Error> {
        Ok((self.steps > 0).then(|| Link::new(1).boxed()))
    }
}

struct Link {
    number: u32,
    claimed: AtomicBool,
}

impl Link {
    fn new(number: u32) -> Self {
        Self {
            number,
            claimed: AtomicBool::new(false),
        }
    }
}

impl WorkStep<Chain> for Link {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        StepOptions::new(format!("step {}", self.number)).emits()
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if self.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        cx.emit(format!("step {}", self.number).into_bytes()).await?;
        Ok(Morsel::More)
    }

    async fn finish(self, chain: &Chain, _: &HostContext) -> Result<Option<BoxedWorkStep<Chain>>, Error> {
        Ok((self.number < chain.steps).then(|| Link::new(self.number + 1).boxed()))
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

/// Waits on HTTP in every operation around the morsels; the `finish` of step 1 also yields. Page 0 is the query state,
/// pages 1 and 2 belong to the steps with these numbers, page 3 to each local. Step 1 finishes with page 4, work begins
/// with page 5. Each step has one morsel, which emits the pages of the query, `begin_work`, its step, its local and the
/// `finish` of the step before it.
pub struct FetchInLifecycle {
    page: String,
}

impl Function for FetchInLifecycle {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_query(_: &Metadata, cx: &HostContext) -> Result<Self, Error> {
        let page = fetch_page(cx, 0).await?;
        Ok(Self { page })
    }

    async fn begin_work(&self, cx: &HostContext) -> Result<Option<BoxedWorkStep<Self>>, Error> {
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
    /// The pages of the query and of `begin_work`
    before: String,
    /// The page of this step, once it is prepared
    page: String,
    /// The page of the `finish` of the step before
    finished: String,
    claimed: AtomicBool,
}

impl WorkStep<FetchInLifecycle> for FetchedStep {
    type LocalState = String;

    fn options(&self) -> StepOptions {
        StepOptions::new(format!("step {}", self.number)).emits()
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

    async fn finish(
        self,
        _: &FetchInLifecycle,
        cx: &HostContext,
    ) -> Result<Option<BoxedWorkStep<FetchInLifecycle>>, Error> {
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

impl SourceFunction for InferSchema {
    type GlobalState = Self;
    type LocalState = ();

    async fn describe_call(_: &Metadata, cx: &HostContext) -> Result<Description, Error> {
        let page = fetch_page(cx, 0).await?;
        cx.yield_now().await;
        let schema = Schema::new(vec![Field::new(&page, DataType::Utf8, false)]);
        Ok(Description {
            plan_data: Some(page.into_bytes()),
            ..Description::from_schema(&schema)?
        })
    }

    async fn prepare_global_state(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        let page = metadata
            .plan_data()
            .ok_or_else(|| Error::new("the plan data is missing"))?;
        Ok(Self {
            page: String::from_utf8(page.to_vec()).map_err(|_| Error::new("the plan data is not UTF-8"))?,
            claimed: AtomicBool::new(false),
        })
    }

    fn options(_: &Self) -> StepOptions {
        StepOptions::new("emit the plan data")
    }

    async fn work(global: &Self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if global.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        cx.emit(format!("planned {}", global.page).into_bytes()).await?;
        Ok(Morsel::More)
    }
}

/// Reads the field in its first argument, of the secret of type `credentials` for the URL in its second, and emits two
/// rows: the value and a NULL.
pub struct ReadSecret;

impl SourceFunction for ReadSecret {
    type GlobalState = (String, AtomicBool);
    type LocalState = ();

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::from_schema(&Schema::new(vec![Field::new("value", DataType::Utf8, true)]))
    }

    async fn prepare_global_state(metadata: &Metadata, cx: &HostContext) -> Result<Self::GlobalState, Error> {
        let (field, url) = (metadata.string_argument(0)?, metadata.string_argument(1)?);
        let binding = metadata.secret("credentials").ok_or("the call has no credentials")?;
        Ok((cx.read_secret(binding, &field, &url)?, AtomicBool::new(false)))
    }

    fn options(_: &Self::GlobalState) -> StepOptions {
        StepOptions::new("read secret")
    }

    async fn work((value, claimed): &Self::GlobalState, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        let values = Arc::new(StringArray::from(vec![Some(value.as_str()), None])) as ArrayRef;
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

impl SourceFunction for LockHold {
    type GlobalState = Self;
    type LocalState = ();

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_global_state(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self::default())
    }

    fn options(_: &Self) -> StepOptions {
        StepOptions::new("lock hold")
    }

    async fn work(global: &Self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if global.claimed.swap(true, Ordering::Relaxed) {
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

impl SourceFunction for LockTouch {
    type GlobalState = Self;
    type LocalState = ();

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_global_state(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self::default())
    }

    fn options(_: &Self) -> StepOptions {
        StepOptions::new("lock touch")
    }

    async fn work(global: &Self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if global.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        let value = *LOCK.lock().map_err(|_| Error::new("poisoned"))?;
        cx.emit(value.to_le_bytes().to_vec()).await?;
        Ok(Morsel::More)
    }
}

dbdcx::export! {
    scalar "double" => Double,
    scalar "page_length" => PageLength,
    scalar "batch_number" => BatchNumber,
    source "integers" => Integers,
    source "fetch_pages" => FetchPages,
    source "rendezvous" => Rendezvous,
    table "count_locals" => CountLocals,
    table "describe_inputs" => DescribeInputs,
    table "sum_rows" => SumRows,
    table "enrich_rows" => EnrichRows,
    table "fetch_rows" => FetchRows,
    source "wait_for_yield_request" => WaitForYieldRequest,
    source "spin_until_flag" => SpinUntilFlag,
    source "lock_hold" => LockHold,
    source "lock_touch" => LockTouch,
    table "chain" => Chain,
    table "fetch_in_lifecycle" => FetchInLifecycle,
    source "infer_schema" => InferSchema,
    source "read_secret" => ReadSecret,
}
