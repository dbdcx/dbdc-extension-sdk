//! The host core's scheduler natively: tasks with any number of workers, on any number of instances, each on a thread of
//! its own. The browser tests run the same scheduler with Web Workers.

mod common;

use dbdcx_test_core::HttpResponse;
use dbdcx_test_core::functions::{Kind, text_output};
use dbdcx_test_core::interfaces::runtime::task_execution::{MorselGenerator, Worker, morsel_generator, worker};
use dbdcx_test_core::scheduler::Options;
use dbdcx_test_native::functions::metadata;
use dbdcx_test_native::pool::Pool;
use dbdcx_test_native::{RuntimeOptions, Status, Wait};

use common::{GatedPages, YieldSetter, load, run, sorted, texts, try_run};

fn pages(count: usize) -> Vec<String> {
    let mut pages: Vec<_> = (0..count).map(|page| format!("page {page}")).collect();
    pages.sort();
    pages
}

fn fetch_pages(pages: usize, max_workers: usize) -> Vec<u8> {
    let settings = [("pages", pages as i64), ("max_workers", max_workers as i64)];
    metadata("fetch_pages", &settings)
}

#[test]
fn waiting_workers_hold_no_instance() {
    const PAGES: usize = 24;
    const WORKERS: usize = 8;
    // One thread alone, then more: the same call, the same result
    for attached in [0, 1, 3] {
        let runtime = load("scheduler", RuntimeOptions::default());
        let pool = Pool::new(&runtime, attached).unwrap();
        let gate = GatedPages::new(WORKERS);
        let run = run(&pool, &gate, &fetch_pages(PAGES, 0), WORKERS);

        assert_eq!(sorted(&run), pages(PAGES), "{attached} attached instances");
        assert_eq!(run.reports.iter().map(|r| r.progress).sum::<u64>(), PAGES as u64);
        assert!(run.reports.iter().any(|r| r.estimated_total == Some(PAGES as u64)));
        assert_eq!((run.tasks, run.workers), (1, WORKERS));
        assert!(gate.opened(), "{WORKERS} requests were in flight at once: {run:?}");
        assert!(run.max_running <= attached + 1, "{run:?}");
        assert_eq!(runtime.http().lock().unwrap().live(), 0, "every request was dropped");
        let live = runtime.resources().lock().unwrap().live();
        assert_eq!(live, 0, "the host dropped every resource");
        pool.release().unwrap();
    }
}

#[test]
fn the_host_and_the_task_limit_the_workers() {
    // (the limit of the host, the limit of the task, the most requests at a time)
    for (parallelism, max_workers, most) in [(3, 0, 3), (8, 2, 2)] {
        let runtime = load("scheduler", RuntimeOptions::default());
        let pool = Pool::new(&runtime, 2).unwrap();
        let run = run(&pool, &GatedPages::new(0), &fetch_pages(10, max_workers), parallelism);
        assert_eq!(sorted(&run), pages(10));
        let requests = runtime.http().lock().unwrap().max_pending();
        assert!(requests <= most, "{requests} requests at a time");
        pool.release().unwrap();
    }
}

#[test]
fn workers_leave_and_join_while_a_task_runs() {
    const PARTS: usize = 7;
    let call = metadata("sum_state", &[("numbers", 10_000), ("parts", PARTS as i64)]);
    for attached in [0, 2] {
        let runtime = load("scheduler", RuntimeOptions::default());
        let pool = Pool::new(&runtime, attached).unwrap();
        // The host takes every worker back after one morsel, and others go on
        let options = Options {
            kind: Kind::Table,
            parallelism: 3,
            work_per_worker: Some(1),
            ..Options::default()
        };
        let run = pool.run(&GatedPages::new(0), &call, &options).unwrap();
        assert_eq!(sorted(&run), ["49995000"], "the results of all workers count");
        // One for every part, and the one that emits the sum; with several instances, some may come too late
        assert!(run.workers > PARTS, "{run:?}");
        pool.release().unwrap();
    }
}

#[test]
fn a_worker_waits_for_several_requests() {
    const PAGES: usize = 12;
    const AHEAD: usize = 4;
    let runtime = load("scheduler", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 0).unwrap();
    let gate = GatedPages::new(AHEAD);
    let settings = [("pages", PAGES as i64), ("ahead", AHEAD as i64)];
    let run = run(&pool, &gate, &metadata("prefetch_pages", &settings), 1);

    assert_eq!(sorted(&run), pages(PAGES), "every page is emitted once");
    assert!(gate.opened(), "{AHEAD} requests were in flight: {run:?}");
    assert_eq!((run.max_waiting, run.workers), (1, 1));
    let http = runtime.http().lock().unwrap();
    assert_eq!((http.max_pending(), http.live()), (AHEAD, 0));
    drop(http);
    pool.release().unwrap();
}

#[test]
fn workers_consume_downloads_while_a_generator_downloads() {
    const PAGES: usize = 12;
    const AHEAD: usize = 4;
    for attached in [0, 2] {
        let runtime = load("scheduler", RuntimeOptions::default());
        let pool = Pool::new(&runtime, attached).unwrap();
        let gate = GatedPages::new(AHEAD);
        let settings = [("pages", PAGES as i64), ("ahead", AHEAD as i64)];
        let run = run(&pool, &gate, &metadata("download_pages", &settings), 3);

        assert_eq!(sorted(&run), pages(PAGES), "every page is emitted once");
        assert!(gate.opened(), "{AHEAD} downloads were in flight: {run:?}");
        assert_eq!(run.reports.iter().map(|r| r.progress).sum::<u64>(), PAGES as u64);
        let http = runtime.http().lock().unwrap();
        assert_eq!((http.max_pending(), http.live()), (AHEAD, 0));
        drop(http);
        assert_eq!(
            runtime.resources().lock().unwrap().live(),
            0,
            "the host dropped the generator"
        );
        pool.release().unwrap();
    }
}

#[test]
fn a_morsel_is_consumed_while_the_others_download() {
    let runtime = load("scheduler", RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    let call = metadata("download_pages", &[("pages", 3), ("ahead", 2)]);
    let (call, status) = runtime.begin(&mut owner, &call, vec![]).unwrap();
    let Status::Scheduled(task) = status else {
        panic!("expected a task: {status:?}");
    };
    let mut execution = runtime.imports().execution().unwrap();
    execution.schedule(task).unwrap();
    let new = execution.start_generator().unwrap();
    drop(execution);

    // The generator downloads two pages at a time, and hands the second over as it arrives
    let state = owner.put(&new.state).unwrap();
    let arguments = [new.body.into(), state.into(), (new.state.len() as u32).into()];
    let generator = owner.construct::<MorselGenerator>(&arguments).unwrap();
    runtime.imports().enter(0, new.caller).unwrap();
    let started = owner.start(morsel_generator::RUN, generator).unwrap();
    assert_eq!(started, Status::Waiting(vec![Wait::Http(1), Wait::Http(2)]));
    let response = HttpResponse {
        status: 200,
        headers: vec![],
        body: b"page 1".to_vec(),
    };
    runtime.http().lock().unwrap().complete(2, response);
    let morsel = owner.resume(morsel_generator::RUN, generator).unwrap();
    assert_eq!(morsel, Status::Morsel(b"page 1".to_vec()));

    // A worker emits it while the first page is still on its way
    let worker = runtime.imports().execution().unwrap().join().unwrap();
    let state = owner.put(&worker.state).unwrap();
    let arguments = [worker.body.into(), state.into(), (worker.state.len() as u32).into()];
    let consumer = owner.construct::<Worker>(&arguments).unwrap();
    runtime.imports().enter(0, worker.caller).unwrap();
    assert_eq!(
        owner.start(worker::RUN, consumer).unwrap(),
        Status::Waiting(vec![Wait::Morsel])
    );
    let Status::Output(output, waits) = owner.consume(consumer, Some(b"page 1")).unwrap() else {
        panic!("expected output");
    };
    assert_eq!(
        (text_output(&output).unwrap().as_str(), &waits[..]),
        ("page 1", &[Wait::Morsel][..])
    );
    assert_eq!(runtime.http().lock().unwrap().live(), 1, "page 0 is on its way");

    // Asked for the next morsel, the generator downloads the last page
    runtime.imports().enter(0, new.caller).unwrap();
    let status = owner.resume(morsel_generator::RUN, generator).unwrap();
    assert_eq!(status, Status::Waiting(vec![Wait::Http(1), Wait::Http(3)]));

    owner.drop(consumer).unwrap();
    owner.drop(generator).unwrap();
    assert_eq!(
        runtime.http().lock().unwrap().live(),
        0,
        "dropping the generator canceled its downloads"
    );
    owner.drop(call).unwrap();
}

#[test]
fn a_worker_goes_on_with_the_first_response() {
    let runtime = load("scheduler", RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    let call = metadata("prefetch_pages", &[("pages", 3), ("ahead", 2)]);
    let (call, worker, started) = runtime.begin_worker(&mut owner, &call, vec![]).unwrap();
    assert_eq!(started, Status::Waiting(vec![Wait::Http(1), Wait::Http(2)]));

    // The second response is the first to arrive: its page is output, and a third request takes its place, while the
    // worker still waits for the first
    let response = HttpResponse {
        status: 200,
        headers: vec![],
        body: b"page 1".to_vec(),
    };
    runtime.http().lock().unwrap().complete(2, response);
    let status = owner.resume(worker::RUN, worker).unwrap();
    let Status::Output(output, waits) = &status else {
        panic!("expected output: {status:?}");
    };
    assert_eq!(text_output(output).unwrap(), "page 1");
    assert_eq!(
        waits,
        &[Wait::Http(1), Wait::Http(3)],
        "it goes on when one of them is there"
    );

    // Resumed early, it waits for them again, without output
    let status = owner.resume(worker::RUN, worker).unwrap();
    assert_eq!(status, Status::Waiting(vec![Wait::Http(1), Wait::Http(3)]));

    owner.drop(worker).unwrap();
    owner.drop(call).unwrap();
    assert_eq!(runtime.http().lock().unwrap().live(), 0, "canceling dropped both");
}

#[test]
fn workers_run_at_the_same_time() {
    // They spin until the host wants its threads back, and it does only when three of them run at once
    let runtime = load("scheduler", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let setter = YieldSetter::start_when_running(&pool, 3);
    let call = metadata("wait_for_yield_request", &[("morsels", 3)]);
    let run = run(&pool, &GatedPages::new(0), &call, 3);
    drop(setter);
    assert_eq!(sorted(&run), ["yielded"; 3]);
    assert!(run.max_running >= 3, "also on the instance of the executor: {run:?}");
    pool.release().unwrap();
}

#[test]
fn the_yield_flag_hands_the_thread_back() {
    let runtime = load("scheduler", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 0).unwrap();
    // `run` itself, then workers
    for (morsels, yields) in [(0, 1), (2, 2)] {
        let setter = YieldSetter::start(pool.yield_flags());
        let call = metadata("wait_for_yield_request", &[("morsels", morsels)]);
        let run = run(&pool, &GatedPages::new(0), &call, 2);
        drop(setter);
        assert_eq!(run.outputs.len(), yields);
        assert_eq!(run.yields, yields, "{run:?}");
        let metrics = run.reports.iter().flat_map(|r| &r.metrics);
        let reported: u64 = metrics.filter(|metric| metric.id == 1).map(|metric| metric.value).sum();
        assert_eq!(reported, yields as u64, "the metric counts the yields");
    }
    pool.release().unwrap();
}

#[test]
fn a_task_works_on_what_the_one_before_found() {
    const DEPTH: usize = 4;
    for attached in [0, 2] {
        let runtime = load("scheduler", RuntimeOptions::default());
        let pool = Pool::new(&runtime, attached).unwrap();
        let call = metadata("walk_tree", &[("depth", DEPTH as i64)]);
        let run = run(&pool, &GatedPages::new(0), &call, 2);
        assert_eq!(run.tasks, DEPTH + 2, "one for every level, and the end");
        let texts = texts(&run);
        assert_eq!(texts.last().unwrap(), "done");
        let depths: Vec<_> = texts[..31].iter().map(String::len).collect();
        assert!(depths.is_sorted(), "one level after the other: {depths:?}");
        let mut paths = sorted(&run);
        paths.dedup();
        assert_eq!(paths.len(), 32, "every node once, and the end");
        pool.release().unwrap();
    }
}

#[test]
fn workers_read_the_state_of_their_task_and_return_results() {
    for attached in [0, 1, 3] {
        let runtime = load("scheduler", RuntimeOptions::default());
        let pool = Pool::new(&runtime, attached).unwrap();
        let call = metadata("sum_state", &[("numbers", 10_000), ("parts", 7)]);
        let run = run(&pool, &GatedPages::new(0), &call, 4);
        assert_eq!(sorted(&run), ["49995000"]);
        assert_eq!(run.tasks, 2);
        pool.release().unwrap();
    }
}

#[test]
fn a_failing_worker_fails_the_call() {
    let runtime = load("scheduler", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let error = try_run(&pool, &GatedPages::new(0), &metadata("fail_in_task", &[]), 3, &[]).unwrap_err();
    assert!(error.0.contains("the third morsel fails"), "{error:?}");
}

#[test]
fn a_worker_must_not_leave_before_the_end() {
    let runtime = load("scheduler", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 0).unwrap();
    let error = try_run(&pool, &GatedPages::new(0), &metadata("leave_early", &[]), 1, &[]).unwrap_err();
    assert!(error.0.contains("before it got the end of its work"), "{error:?}");
}
