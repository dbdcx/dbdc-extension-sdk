//! Functions whose tasks wait on HTTP, for each other and for a yield request.
//!
//! None of them depends on timing: every function waits for a condition that the host establishes (a response, a yield
//! request, the end of a task), so a correct host makes it finish and a broken one makes it hang, which the test timeout
//! reports.

use dbdcx::Error;
use dbdcx::functions::{Context, Description, Function, HostContext, Metadata, Unit};
use dbdcx_test_extension_common::{
    fetch_page, from_bytes, no_columns, setting, small_setting, spin_until_yield_requested, to_bytes,
};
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
            cx.spawn(emit_page, &to_bytes([page.into()]))?;
        }
        Ok(())
    }
}

async fn emit_page(page: &[u8], cx: &mut Context) -> Result<Vec<u8>, Error> {
    let [page] = from_bytes(page)?;
    let page = fetch_page(cx, page as u32).await?;
    cx.emit(page.into_bytes()).await?;
    cx.progress(1);
    Ok(Vec::new())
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
            return wait_for_yield_request(&[], cx).await.map(drop);
        }
        for _ in 0..tasks {
            cx.spawn(wait_for_yield_request, &[])?;
        }
        Ok(())
    }
}

async fn wait_for_yield_request(_: &[u8], cx: &mut Context) -> Result<Vec<u8>, Error> {
    spin_until_yield_requested(cx);
    cx.add_metric(YIELDS, 1);
    cx.yield_now().await;
    cx.emit(b"yielded".to_vec()).await?;
    Ok(Vec::new())
}

/// Work that is found while working: a binary tree of tasks, each of which emits its path, e.g. `0/1`, and spawns its
/// children. `run` waits for all of them and emits `done`. Setting: `depth`.
pub struct WalkTree;

impl Function for WalkTree {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn run(metadata: &Metadata, cx: &mut Context) -> Result<(), Error> {
        cx.spawn(visit, format!("{} 0", setting(metadata, "depth")?).as_bytes())?;
        cx.join_tasks().await;
        cx.emit(b"done".to_vec()).await
    }
}

/// The argument is `<depth> <path>`.
async fn visit(node: &[u8], cx: &mut Context) -> Result<Vec<u8>, Error> {
    let node = str::from_utf8(node).ok().and_then(|node| node.split_once(' '));
    let (depth, path) = node.ok_or("the argument is no node")?;
    let depth: u64 = depth.parse().map_err(|_| "the depth is no number")?;
    if depth > 0 {
        for child in 0..2 {
            cx.spawn(visit, format!("{} {path}/{child}", depth - 1).as_bytes())?;
        }
    }
    cx.emit(path.as_bytes().to_vec()).await?;
    Ok(Vec::new())
}

/// Shares the numbers from 0, adds them up in tasks and emits the sum of their results. Settings: `numbers`, `parts`.
pub struct SumShared;

impl Function for SumShared {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn run(metadata: &Metadata, cx: &mut Context) -> Result<(), Error> {
        let (numbers, parts) = (setting(metadata, "numbers")?, small_setting(metadata, "parts")?);
        let numbers = cx.share(&(0..numbers).flat_map(u64::to_le_bytes).collect::<Vec<_>>())?;
        let tasks: Vec<_> = (0..parts)
            .map(|part| cx.spawn(sum_part, &to_bytes([numbers, part, parts].map(u64::from))))
            .collect::<Result<_, _>>()?;
        let mut sum = 0;
        for task in tasks {
            let [part] = from_bytes(&task.await?)?;
            sum += part;
        }
        cx.emit(sum.to_string().into_bytes()).await
    }
}

async fn sum_part(argument: &[u8], cx: &mut Context) -> Result<Vec<u8>, Error> {
    let [numbers, part, parts] = from_bytes(argument)?;
    let numbers = cx.load(numbers as u32).await?;
    let numbers = numbers.typed_data::<u64>().iter();
    Ok(to_bytes([numbers.skip(part as usize).step_by(parts as usize).sum()]))
}

/// The last of three tasks fails, after the others waited for a page.
pub struct FailInTask;

impl Function for FailInTask {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn run(_: &Metadata, cx: &mut Context) -> Result<(), Error> {
        for task in 0..3 {
            cx.spawn(fail_third, &to_bytes([task]))?;
        }
        Ok(())
    }
}

async fn fail_third(task: &[u8], cx: &mut Context) -> Result<Vec<u8>, Error> {
    let [task] = from_bytes(task)?;
    fetch_page(cx, task as u32).await?;
    match task {
        2 => Err(Error::new("the third task fails")),
        _ => Ok(Vec::new()),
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
