//! Functions whose workers wait on HTTP and for a yield request, and tasks that depend on the results of others.
//!
//! None of them depends on timing: every function waits for a condition that the host establishes (a response, a yield
//! request, the end of a task), so a correct host makes it finish and a broken one makes it hang, which the test timeout
//! reports.

use dbdcx::Error;
use dbdcx::arrow_buffer::Buffer;
use dbdcx::functions::{Description, Function, HostContext, Metadata, MorselGenerator, Scheduler, Task, Unit, Worker};
use dbdcx_test_extension_common::{
    emit_state, emit_text, fetch_page, from_bytes, setting, small_setting, spin_until_yield_requested, text_column,
    to_bytes,
};
use futures::stream::{self, TryStreamExt};

/// Metric of wait_for_yield_request: how often it yielded.
const YIELDS: u32 = 1;

/// Fetches each page from `http://mock/pages/<n>`, which is a morsel, and emits the body. Settings: `pages`, and
/// `max_workers`, 0 for any number.
pub struct FetchPages;

impl Function for FetchPages {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Ok(Description {
            progress: Unit::Items,
            ..text_column()?
        })
    }

    async fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        let pages = setting(metadata, "pages")?;
        scheduler.estimate(pages);
        let task = Task::new(emit_pages)
            .produces_output()
            .consumes_morsel_list((0..pages).map(|page| to_bytes([page])))
            .max_workers(small_setting(metadata, "max_workers")?);
        scheduler.schedule_task(task).await?;
        Ok(())
    }
}

async fn emit_pages(_: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    while let Some(page) = worker.next_morsel().await? {
        let [page] = from_bytes(&page)?;
        let page = fetch_page(worker, page as u32).await?;
        emit_text(worker, page).await?;
        worker.progress(1);
    }
    Ok(Vec::new())
}

/// The same with one worker, which fetches `ahead` pages at the same time and emits each when it is there. Settings:
/// `pages`, `ahead`.
pub struct PrefetchPages;

impl Function for PrefetchPages {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        text_column()
    }

    async fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        let settings = to_bytes([setting(metadata, "pages")?, setting(metadata, "ahead")?]);
        scheduler
            .schedule_task(Task::new(prefetch_pages).produces_output().constant_state(settings))
            .await?;
        Ok(())
    }
}

async fn prefetch_pages(settings: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    let [pages, ahead] = from_bytes(settings)?;
    let host = worker.host();
    let requests = stream::iter((0..pages as u32).map(|page| Ok(fetch_page(&host, page))));
    let mut pages = requests.try_buffer_unordered(ahead as usize);
    while let Some(page) = pages.try_next().await? {
        emit_text(worker, page).await?;
        worker.progress(1);
    }
    Ok(Vec::new())
}

/// The same with a morsel generator, which downloads `ahead` pages at the same time and hands each over when it is there,
/// to workers that emit it. Settings: `pages`, `ahead`.
pub struct DownloadPages;

impl Function for DownloadPages {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Ok(Description {
            progress: Unit::Items,
            ..text_column()?
        })
    }

    async fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        let settings = to_bytes([setting(metadata, "pages")?, setting(metadata, "ahead")?]);
        let task = Task::new(emit_morsels)
            .consumes_morsels(download_pages, settings)
            .produces_output();
        scheduler.schedule_task(task).await?;
        Ok(())
    }
}

async fn download_pages(settings: &Buffer, generator: &mut MorselGenerator) -> Result<(), Error> {
    let [pages, ahead] = from_bytes(settings)?;
    let host = generator.host();
    let requests = stream::iter((0..pages as u32).map(|page| Ok(fetch_page(&host, page))));
    let mut pages = requests.try_buffer_unordered(ahead as usize);
    while let Some(page) = pages.try_next().await? {
        generator.yield_morsel(page).await;
        generator.progress(1);
    }
    Ok(())
}

async fn emit_morsels(_: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    while let Some(text) = worker.next_morsel().await? {
        emit_text(worker, str::from_utf8(&text).map_err(|_| "a morsel is not UTF-8")?).await?;
    }
    Ok(Vec::new())
}

/// Emits `yielded` for each of its morsels, after it spun until the host asked it to yield. Setting: `morsels`; with 0,
/// `run` spins and yields instead, and then emits once.
pub struct WaitForYieldRequest;

impl Function for WaitForYieldRequest {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        text_column()
    }

    async fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        let morsels = setting(metadata, "morsels")?;
        if morsels == 0 {
            spin_until_yield_requested(scheduler);
            scheduler.add_metric(YIELDS, 1);
            scheduler.yield_now().await;
            scheduler
                .schedule_task(Task::new(emit_state).produces_output().constant_state("yielded"))
                .await?;
            return Ok(());
        }
        let morsels = (0..morsels).map(|morsel| to_bytes([morsel]));
        scheduler
            .schedule_task(
                Task::new(wait_for_yield_request)
                    .produces_output()
                    .consumes_morsel_list(morsels),
            )
            .await?;
        Ok(())
    }
}

async fn wait_for_yield_request(_: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    while worker.next_morsel().await?.is_some() {
        spin_until_yield_requested(worker);
        worker.add_metric(YIELDS, 1);
        worker.yield_now().await;
        emit_text(worker, "yielded").await?;
    }
    Ok(Vec::new())
}

/// Work that is found while working: a binary tree whose nodes emit their path, e.g. `0/1`, and return their children.
/// Every level is a task, so `run` needs not know how many there are. Emits `done` at the end. Setting: `depth`.
pub struct WalkTree;

impl Function for WalkTree {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        text_column()
    }

    async fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        let depth = to_bytes([setting(metadata, "depth")?]);
        let mut level = vec![b"0".to_vec()];
        while !level.is_empty() {
            let visits = Task::new(visit)
                .produces_output()
                .constant_state(depth.clone())
                .consumes_morsel_list(level);
            let results = scheduler.schedule_task(visits).await?;
            let children = results.iter().flat_map(|children| children.split(|byte| *byte == b' '));
            level = children.filter(|child| !child.is_empty()).map(<[u8]>::to_vec).collect();
        }
        scheduler
            .schedule_task(Task::new(emit_state).produces_output().constant_state("done"))
            .await?;
        Ok(())
    }
}

/// Returns the paths of the children, separated by spaces.
async fn visit(depth: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    let [depth] = from_bytes(depth)?;
    let mut children = Vec::new();
    while let Some(path) = worker.next_morsel().await? {
        if path.iter().filter(|byte| **byte == b'/').count() < depth as usize {
            children.extend([&path[..], b"/0 ", &path[..], b"/1 "].concat());
        }
        emit_text(worker, str::from_utf8(&path).map_err(|_| "a path is not UTF-8")?).await?;
    }
    Ok(children)
}

/// Adds up the numbers from 0, which are the state of the task. A morsel is a part of them. Emits the sum of the results.
/// Settings: `numbers`, `parts`.
pub struct SumState;

impl Function for SumState {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        text_column()
    }

    async fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        let (numbers, parts) = (setting(metadata, "numbers")?, setting(metadata, "parts")?);
        let sums = Task::new(sum_parts)
            .constant_state((0..numbers).flat_map(u64::to_le_bytes).collect::<Vec<_>>())
            .consumes_morsel_list((0..parts).map(|part| to_bytes([part, parts])));
        let mut sum = 0;
        for part in &scheduler.schedule_task(sums).await? {
            let [part] = from_bytes(part)?;
            sum += part;
        }
        scheduler
            .schedule_task(Task::new(emit_state).produces_output().constant_state(sum.to_string()))
            .await?;
        Ok(())
    }
}

async fn sum_parts(numbers: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    let numbers = numbers.typed_data::<u64>();
    let mut sum = 0;
    while let Some(part) = worker.next_morsel().await? {
        let [part, parts] = from_bytes(&part)?;
        sum += numbers.iter().skip(part as usize).step_by(parts as usize).sum::<u64>();
    }
    Ok(to_bytes([sum]))
}

/// Fails at the last of three morsels, after it waited for a page.
pub struct FailInTask;

impl Function for FailInTask {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        text_column()
    }

    async fn run(_: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        let morsels = (0..3).map(|morsel| to_bytes([morsel]));
        scheduler
            .schedule_task(Task::new(fail_third).consumes_morsel_list(morsels))
            .await?;
        Ok(())
    }
}

async fn fail_third(_: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    while let Some(morsel) = worker.next_morsel().await? {
        let [morsel] = from_bytes(&morsel)?;
        fetch_page(worker, morsel as u32).await?;
        if morsel == 2 {
            return Err(Error::new("the third morsel fails"));
        }
    }
    Ok(Vec::new())
}

/// A mistake: takes one of two morsels and leaves.
pub struct LeaveEarly;

impl Function for LeaveEarly {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        text_column()
    }

    async fn run(_: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        let task = Task::new(take_one).consumes_morsel_list(["first", "second"]);
        scheduler.schedule_task(task).await?;
        Ok(())
    }
}

async fn take_one(_: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    worker.next_morsel().await?;
    Ok(Vec::new())
}

dbdcx::export! {
    table "fetch_pages" => FetchPages,
    table "prefetch_pages" => PrefetchPages,
    table "download_pages" => DownloadPages,
    table "wait_for_yield_request" => WaitForYieldRequest,
    table "walk_tree" => WalkTree,
    table "sum_state" => SumState,
    table "fail_in_task" => FailInTask,
    table "leave_early" => LeaveEarly,
}
