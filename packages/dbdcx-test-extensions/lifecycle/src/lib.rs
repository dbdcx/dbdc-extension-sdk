//! Functions that show the life of a call: successive submissions, HTTP waits while it is planned and run, what planning
//! leaves for the execution, and which states live.

use std::sync::atomic::{AtomicU32, Ordering};

use arrow_schema::{DataType, Field, Schema};
use dbdcx::Error;
use dbdcx::arrow_buffer::Buffer;
use dbdcx::functions::{Description, Function, HostContext, Metadata, RunContext, Work, Worker};
use dbdcx_test_extension_common::{emit_state, emit_text, fetch_page, from_bytes, number, text_column, to_bytes};

/// Submits work for each of `phases` phases. Each has two morsels, which emit `phase <number>`. Argument: `phases`.
pub struct Phases;

impl Function for Phases {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        text_column()
    }

    async fn run(metadata: &Metadata, run: &mut RunContext) -> Result<(), Error> {
        for phase in 1..=number(metadata, 0)? {
            let work = Work::new(emit_phase)
                .produces_output()
                .constant_state(to_bytes([phase]))
                .consumes_morsel_list(["first", "second"]);
            run.yield_work(work).await?;
        }
        Ok(())
    }
}

async fn emit_phase(phase: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    let [phase] = from_bytes(phase)?;
    while worker.next_morsel().await?.is_some() {
        emit_text(worker, format!("phase {phase}")).await?;
    }
    Ok(Vec::new())
}

/// Waits on HTTP before, during and after a work submission, and emits the pages in this order.
pub struct FetchAroundWork;

impl Function for FetchAroundWork {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        text_column()
    }

    async fn run(_: &Metadata, run: &mut RunContext) -> Result<(), Error> {
        let before = fetch_page(run, 0).await?;
        let during = run.yield_work(Work::new(fetch).constant_state(to_bytes([1]))).await?;
        run.yield_now().await;
        let after = fetch_page(run, 2).await?;
        let during = String::from_utf8_lossy(&during[0]);
        let pages = format!("{before}, {during}, {after}");
        run.yield_work(Work::new(emit_state).produces_output().constant_state(pages))
            .await?;
        Ok(())
    }
}

async fn fetch(page: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    let [page] = from_bytes(page)?;
    fetch_page(worker, page as u32).await.map(String::into_bytes)
}

/// Infers its schema: `describe_call` fetches page 0, yields, names the output column after the page and leaves the
/// page to the execution as plan data. The execution fetches nothing; it emits `planned <page>`.
pub struct InferSchema;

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

    async fn run(metadata: &Metadata, run: &mut RunContext) -> Result<(), Error> {
        let page = metadata.plan_data().ok_or("the plan data is missing")?;
        let output = [b"planned ", page].concat();
        run.yield_work(Work::new(emit_state).produces_output().constant_state(output))
            .await?;
        Ok(())
    }
}

static LIVE: AtomicU32 = AtomicU32::new(0);

/// Counts itself while it lives.
struct Counted;

impl Counted {
    fn new() -> Self {
        LIVE.fetch_add(1, Ordering::Relaxed);
        Self
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        LIVE.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Emits how many executors and workers of this function live in the instance.
pub struct LiveCalls;

impl Function for LiveCalls {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        text_column()
    }

    async fn run(_: &Metadata, run: &mut RunContext) -> Result<(), Error> {
        let _counted = Counted::new();
        run.yield_work(Work::new(count_live).produces_output()).await?;
        Ok(())
    }
}

async fn count_live(_: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    let _counted = Counted::new();
    let live = LIVE.load(Ordering::Relaxed).to_string();
    emit_text(worker, live).await?;
    Ok(Vec::new())
}

/// Emits the columns that the execution was asked for, e.g. `0 2`, or `all`.
pub struct Projection;

impl Function for Projection {
    async fn describe_call(metadata: &Metadata, _: &HostContext) -> Result<Description, Error> {
        match metadata.projection() {
            Some(_) => Err(Error::new("the planner has a projection")),
            None => text_column(),
        }
    }

    async fn run(metadata: &Metadata, run: &mut RunContext) -> Result<(), Error> {
        let numbers = |columns: Vec<usize>| columns.iter().map(usize::to_string).collect::<Vec<_>>().join(" ");
        let output = metadata.projection().map_or("all".into(), numbers);
        run.yield_work(Work::new(emit_state).produces_output().constant_state(output))
            .await?;
        Ok(())
    }
}

dbdcx::export! {
    table "phases" => Phases,
    table "fetch_around_work" => FetchAroundWork,
    table "infer_schema" => InferSchema,
    table "live_calls" => LiveCalls,
    table "projection" => Projection,
}
