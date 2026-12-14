//! Functions that show the life of a call: phases of tasks, HTTP waits while it is planned and run, what planning leaves
//! for the execution, and which states live.

use std::sync::atomic::{AtomicU32, Ordering};

use arrow_schema::{DataType, Field, Schema};
use dbdcx::Error;
use dbdcx::functions::{Context, Description, Function, HostContext, Metadata};
use dbdcx_test_extension_common::{fetch_page, from_bytes, no_columns, small_setting, to_bytes};

/// Runs `phases` phases one after the other. Each has two tasks, which emit `phase <number>`; the next one begins when
/// both are finished. Setting: `phases`.
pub struct Phases;

impl Function for Phases {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn run(metadata: &Metadata, cx: &mut Context) -> Result<(), Error> {
        for phase in 1..=small_setting(metadata, "phases")? {
            let phase = to_bytes([phase.into()]);
            let tasks = [cx.spawn(emit_phase, &phase)?, cx.spawn(emit_phase, &phase)?];
            for task in tasks {
                task.await?;
            }
        }
        Ok(())
    }
}

async fn emit_phase(phase: &[u8], cx: &mut Context) -> Result<Vec<u8>, Error> {
    let [phase] = from_bytes(phase)?;
    cx.emit(format!("phase {phase}").into_bytes()).await?;
    Ok(Vec::new())
}

/// Waits on HTTP before a task, in the task and after it, and emits the pages in this order.
pub struct FetchAroundTask;

impl Function for FetchAroundTask {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn run(_: &Metadata, cx: &mut Context) -> Result<(), Error> {
        let before = fetch_page(cx, 0).await?;
        let during = cx.spawn(fetch, &to_bytes([1]))?.await?;
        let during = String::from_utf8_lossy(&during);
        cx.yield_now().await;
        let after = fetch_page(cx, 2).await?;
        cx.emit(format!("{before}, {during}, {after}").into_bytes()).await
    }
}

async fn fetch(page: &[u8], cx: &mut Context) -> Result<Vec<u8>, Error> {
    let [page] = from_bytes(page)?;
    fetch_page(cx, page as u32).await.map(String::into_bytes)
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

    async fn run(metadata: &Metadata, cx: &mut Context) -> Result<(), Error> {
        let page = metadata.plan_data().ok_or("the plan data is missing")?;
        cx.emit([b"planned ", page].concat()).await
    }
}

/// Emits what the host answers to `parallelism`.
pub struct Parallelism;

impl Function for Parallelism {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn run(_: &Metadata, cx: &mut Context) -> Result<(), Error> {
        cx.emit(cx.parallelism().to_string().into_bytes()).await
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

/// Emits how many calls of this function live in the instance.
pub struct LiveCalls;

impl Function for LiveCalls {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn run(_: &Metadata, cx: &mut Context) -> Result<(), Error> {
        let _counted = Counted::new();
        cx.emit(LIVE.load(Ordering::Relaxed).to_string().into_bytes()).await
    }
}

dbdcx::export! {
    table "phases" => Phases,
    table "fetch_around_task" => FetchAroundTask,
    table "infer_schema" => InferSchema,
    table "parallelism" => Parallelism,
    table "live_calls" => LiveCalls,
}
