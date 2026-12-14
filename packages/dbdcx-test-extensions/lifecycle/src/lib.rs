//! Functions that show the life of a call: one task after the other, HTTP waits while it is planned and run, what planning
//! leaves for the execution, and which states live.

use std::sync::atomic::{AtomicU32, Ordering};

use arrow_schema::{DataType, Field, Schema};
use dbdcx::Error;
use dbdcx::arrow_buffer::Buffer;
use dbdcx::functions::{Description, Function, HostContext, Metadata, Scheduler, Task, Worker};
use dbdcx_test_extension_common::{emit_state, fetch_page, from_bytes, no_columns, setting, to_bytes};

/// Schedules a task for each of `phases` phases. Each has two morsels, which emit `phase <number>`. Setting: `phases`.
pub struct Phases;

impl Function for Phases {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        for phase in 1..=setting(metadata, "phases")? {
            let mut task = Task::new(emit_phase)
                .state(to_bytes([phase]))
                .morsels(["first", "second"]);
            scheduler.schedule_task(&mut task).await?;
        }
        Ok(())
    }
}

async fn emit_phase(phase: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    let [phase] = from_bytes(phase)?;
    while worker.next_morsel().await?.is_some() {
        worker.consume_output(format!("phase {phase}").into_bytes()).await?;
    }
    Ok(Vec::new())
}

/// Waits on HTTP before a task, in the task and after it, and emits the pages in this order.
pub struct FetchAroundTask;

impl Function for FetchAroundTask {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn run(_: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        let before = fetch_page(scheduler, 0).await?;
        let mut during = Task::new(fetch).state(to_bytes([1]));
        scheduler.schedule_task(&mut during).await?;
        scheduler.yield_now().await;
        let after = fetch_page(scheduler, 2).await?;
        let during = String::from_utf8_lossy(&during.results()[0]);
        let pages = format!("{before}, {during}, {after}");
        scheduler.schedule_task(&mut Task::new(emit_state).state(pages)).await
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

    async fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        let page = metadata.plan_data().ok_or("the plan data is missing")?;
        let output = [b"planned ", page].concat();
        scheduler.schedule_task(&mut Task::new(emit_state).state(output)).await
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
        no_columns()
    }

    async fn run(_: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        let _counted = Counted::new();
        scheduler.schedule_task(&mut Task::new(count_live)).await
    }
}

async fn count_live(_: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    let _counted = Counted::new();
    let live = LIVE.load(Ordering::Relaxed).to_string();
    worker.consume_output(live.into_bytes()).await?;
    Ok(Vec::new())
}

dbdcx::export! {
    table "phases" => Phases,
    table "fetch_around_task" => FetchAroundTask,
    table "infer_schema" => InferSchema,
    table "live_calls" => LiveCalls,
}
