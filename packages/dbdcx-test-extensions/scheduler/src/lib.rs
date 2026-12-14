//! Functions whose tasks wait on HTTP, for each other and for a yield request.
//!
//! None of them depends on timing: every function waits for a condition that the host establishes (a response, a yield
//! request, the end of a task), so a correct host makes it finish and a broken one makes it hang, which the test timeout
//! reports.

use dbdcx::Error;
use dbdcx::functions::{Context, Description, Function, HostContext, Metadata, Shared, Unit};
use dbdcx_test_extension_common::{fetch_page, no_columns, setting, small_setting, spin_until_yield_requested};
use futures::stream::{self, TryStreamExt};

/// Metric of wait_for_yield_request: how often it yielded.
const YIELDS: u32 = 1;

/// Fetches each page from `http://mock/pages/<n>` in a task of its own, which emits the body. Setting: `pages`.
pub struct FetchPages;

impl Function for FetchPages {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Ok(Description {
            progress: Unit::Items,
            ..no_columns()?
        })
    }

    async fn run(metadata: &Metadata, cx: &mut Context) -> Result<(), Error> {
        let pages = small_setting(metadata, "pages")?;
        cx.estimate(pages.into());
        for page in 0..pages {
            cx.spawn(emit_page, page)?;
        }
        Ok(())
    }
}

async fn emit_page(page: u32, cx: &mut Context) -> Result<(), Error> {
    let page = fetch_page(cx, page).await?;
    cx.emit(page.into_bytes()).await?;
    cx.progress(1);
    Ok(())
}

/// Like `fetch_pages`, but without tasks: fetches `ahead` pages at the same time and emits each when it is there.
/// Settings: `pages`, `ahead`.
pub struct PrefetchPages;

impl Function for PrefetchPages {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn run(metadata: &Metadata, cx: &mut Context) -> Result<(), Error> {
        let (pages, ahead) = (small_setting(metadata, "pages")?, small_setting(metadata, "ahead")?);
        let host = cx.host();
        let requests = stream::iter((0..pages).map(|page| Ok(fetch_page(&host, page))));
        let mut pages = requests.try_buffer_unordered(ahead as usize);
        while let Some(page) = pages.try_next().await? {
            cx.emit(page.into_bytes()).await?;
            cx.progress(1);
        }
        Ok(())
    }
}

/// Tasks that spin until the host asks them to yield. Each yields once and emits `yielded`. Setting: `tasks`; with 0,
/// `run` does it itself.
pub struct WaitForYieldRequest;

impl Function for WaitForYieldRequest {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn run(metadata: &Metadata, cx: &mut Context) -> Result<(), Error> {
        let tasks = small_setting(metadata, "tasks")?;
        if tasks == 0 {
            return wait_for_yield_request((), cx).await;
        }
        for _ in 0..tasks {
            cx.spawn(wait_for_yield_request, ())?;
        }
        Ok(())
    }
}

async fn wait_for_yield_request((): (), cx: &mut Context) -> Result<(), Error> {
    spin_until_yield_requested(cx);
    cx.add_metric(YIELDS, 1);
    cx.yield_now().await;
    cx.emit(b"yielded".to_vec()).await
}

/// Work that is found while working: a binary tree of tasks, each of which emits its path, e.g. `0/1`, and spawns its
/// children. `run` waits for all of them and emits `done`. Setting: `depth`.
pub struct WalkTree;

impl Function for WalkTree {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn run(metadata: &Metadata, cx: &mut Context) -> Result<(), Error> {
        cx.spawn(visit, (setting(metadata, "depth")?, "0".to_owned()))?;
        cx.join_tasks().await;
        cx.emit(b"done".to_vec()).await
    }
}

async fn visit((depth, path): (u64, String), cx: &mut Context) -> Result<(), Error> {
    if depth > 0 {
        for child in 0..2 {
            cx.spawn(visit, (depth - 1, format!("{path}/{child}")))?;
        }
    }
    cx.emit(path.into_bytes()).await
}

/// Shares the numbers from 0, adds them up in tasks and emits the sum of their results. Settings: `numbers`, `parts`.
pub struct SumShared;

impl Function for SumShared {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn run(metadata: &Metadata, cx: &mut Context) -> Result<(), Error> {
        let (numbers, parts) = (setting(metadata, "numbers")?, small_setting(metadata, "parts")?);
        let numbers = cx.share(&(0..numbers).collect::<Vec<_>>())?;
        let tasks: Vec<_> = (0..parts)
            .map(|part| cx.spawn(sum_part, (numbers, part, parts)))
            .collect::<Result<_, _>>()?;
        let mut sum = 0;
        for task in tasks {
            sum += task.await?;
        }
        cx.emit(sum.to_string().into_bytes()).await
    }
}

async fn sum_part((numbers, part, parts): (Shared<Vec<u64>>, u32, u32), cx: &mut Context) -> Result<u64, Error> {
    let numbers = cx.load(numbers).await?;
    Ok(numbers.iter().skip(part as usize).step_by(parts as usize).sum())
}

/// The last of three tasks fails, after the others waited for a page.
pub struct FailInTask;

impl Function for FailInTask {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn run(_: &Metadata, cx: &mut Context) -> Result<(), Error> {
        for task in 0..3 {
            cx.spawn(fail_third, task)?;
        }
        Ok(())
    }
}

async fn fail_third(task: u32, cx: &mut Context) -> Result<(), Error> {
    fetch_page(cx, task).await?;
    match task {
        2 => Err(Error::new("the third task fails")),
        _ => Ok(()),
    }
}

dbdcx::export! {
    table "fetch_pages" => FetchPages,
    table "prefetch_pages" => PrefetchPages,
    table "wait_for_yield_request" => WaitForYieldRequest,
    table "walk_tree" => WalkTree,
    table "sum_shared" => SumShared,
    table "fail_in_task" => FailInTask,
}
