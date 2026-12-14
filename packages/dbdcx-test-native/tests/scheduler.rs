//! The host core's scheduler natively: `run` and its tasks on any number of instances, each on a thread of its own. The
//! browser tests run the same scheduler with Web Workers.

mod common;

use dbdcx_test_core::HttpResponse;
use dbdcx_test_native::functions::metadata;
use dbdcx_test_native::functions::table_function::executor;
use dbdcx_test_native::pool::Pool;
use dbdcx_test_native::{RuntimeOptions, Status, Wait};

use common::{GatedPages, YieldSetter, load, run, sorted, try_run};

fn pages(count: usize) -> Vec<String> {
    let mut pages: Vec<_> = (0..count).map(|page| format!("page {page}")).collect();
    pages.sort();
    pages
}

#[test]
fn waiting_tasks_hold_no_instance() {
    const PAGES: usize = 24;
    const TASKS: usize = 8;
    // One thread alone, then more: the same call, the same result
    for attached in [0, 1, 3] {
        let runtime = load("scheduler", RuntimeOptions::default());
        let pool = Pool::new(&runtime, attached).unwrap();
        let gate = GatedPages::new(TASKS);
        let call = metadata("fetch_pages", &[("pages", PAGES as i64)]);
        let run = run(&pool, &gate, &call, TASKS);

        assert_eq!(sorted(&run), pages(PAGES), "{attached} attached instances");
        assert_eq!(run.reports.iter().map(|r| r.progress).sum::<u64>(), PAGES as u64);
        assert!(run.reports.iter().any(|r| r.estimated_total == Some(PAGES as u64)));
        assert_eq!(run.tasks, PAGES);
        assert!(gate.opened(), "{TASKS} requests were in flight at once: {run:?}");
        assert!(run.max_running <= attached + 1, "{run:?}");
        assert_eq!(runtime.http().lock().unwrap().live(), 0, "every request was dropped");
        let live = runtime.resources().lock().unwrap().live();
        assert_eq!(live, 0, "the host dropped every resource");
        pool.release().unwrap();
    }
}

#[test]
fn the_host_limits_the_tasks_at_a_time() {
    let runtime = load("scheduler", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let call = metadata("fetch_pages", &[("pages", 10)]);
    let run = run(&pool, &GatedPages::new(0), &call, 3);
    assert_eq!(sorted(&run), pages(10));
    let requests = runtime.http().lock().unwrap().max_pending();
    assert!(requests <= 3, "{requests} requests at a time");
    pool.release().unwrap();
}

#[test]
fn run_waits_for_several_requests() {
    const PAGES: usize = 12;
    const AHEAD: usize = 4;
    let runtime = load("scheduler", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 0).unwrap();
    let gate = GatedPages::new(AHEAD);
    let settings = [("pages", PAGES as i64), ("ahead", AHEAD as i64)];
    let run = run(&pool, &gate, &metadata("prefetch_pages", &settings), 1);

    assert_eq!(sorted(&run), pages(PAGES), "every page is emitted once");
    assert!(gate.opened(), "{AHEAD} requests were in flight: {run:?}");
    assert_eq!((run.max_waiting, run.tasks), (1, 0));
    let http = runtime.http().lock().unwrap();
    assert_eq!((http.max_pending(), http.live()), (AHEAD, 0));
    drop(http);
    pool.release().unwrap();
}

#[test]
fn a_call_goes_on_with_the_first_response() {
    let runtime = load("scheduler", RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    let call = metadata("prefetch_pages", &[("pages", 3), ("ahead", 2)]);
    let (call, started) = runtime.begin(&mut owner, &call).unwrap();
    assert_eq!(started, Status::Waiting(vec![Wait::Http(1), Wait::Http(2)]));

    // The second response is the first to arrive: its page is emitted, while the call still waits for the first
    let response = HttpResponse {
        status: 200,
        headers: vec![],
        body: b"page 1".to_vec(),
    };
    runtime.http().lock().unwrap().complete(2, response);
    let status = owner.resume(executor::RUN, call).unwrap();
    let Status::Waiting(waits) = &status else {
        panic!("expected a wait: {status:?}");
    };
    assert!(waits.contains(&Wait::Output), "{status:?}");
    let offered = runtime.imports().execution().unwrap().offered(0).unwrap();
    let output = runtime.heap().read(offered.offset, offered.length).unwrap();
    assert_eq!(output, b"page 1");

    // Resumed for something else, the output is still offered, unchanged
    assert!(
        matches!(owner.resume(executor::RUN, call).unwrap(), Status::Waiting(waits) if waits.contains(&Wait::Output))
    );
    assert_eq!(runtime.heap().read(offered.offset, offered.length).unwrap(), b"page 1");

    // Once it is taken, a third request takes the place of the second
    runtime.imports().execution().unwrap().take_output(0);
    let status = owner.resume(executor::RUN, call).unwrap();
    let Status::Waiting(waits) = &status else {
        panic!("expected a wait: {status:?}");
    };
    assert!([1, 3].iter().all(|id| waits.contains(&Wait::Http(*id))), "{status:?}");

    owner.drop(call).unwrap();
    assert_eq!(runtime.http().lock().unwrap().live(), 0, "canceling dropped both");
}

#[test]
fn tasks_run_at_the_same_time() {
    // They spin until the host wants its threads back, and it does only when three of them run at once
    let runtime = load("scheduler", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 3).unwrap();
    let setter = YieldSetter::start_when_running(&pool, 3);
    let call = metadata("wait_for_yield_request", &[("tasks", 3)]);
    let run = run(&pool, &GatedPages::new(0), &call, 3);
    drop(setter);
    assert_eq!(sorted(&run), ["yielded"; 3]);
    assert!(run.max_running >= 3, "{run:?}");
    pool.release().unwrap();
}

#[test]
fn the_yield_flag_hands_the_thread_back() {
    let runtime = load("scheduler", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 0).unwrap();
    // `run` itself, then two tasks that take turns on its instance
    for (tasks, yields) in [(0, 1), (2, 2)] {
        let setter = YieldSetter::start(pool.yield_flags());
        let call = metadata("wait_for_yield_request", &[("tasks", tasks)]);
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
fn tasks_spawn_tasks() {
    for attached in [0, 2] {
        let runtime = load("scheduler", RuntimeOptions::default());
        let pool = Pool::new(&runtime, attached).unwrap();
        let run = run(&pool, &GatedPages::new(0), &metadata("walk_tree", &[("depth", 4)]), 2);
        assert_eq!(run.tasks, 31, "a binary tree");
        assert_eq!(run.outputs.last().unwrap(), b"done", "`run` waited for all of them");
        let mut paths = sorted(&run);
        paths.dedup();
        assert_eq!(paths.len(), 32, "every node once, and the end");
        pool.release().unwrap();
    }
}

#[test]
fn tasks_read_shared_state_and_return_results() {
    for attached in [0, 1, 3] {
        let runtime = load("scheduler", RuntimeOptions::default());
        let pool = Pool::new(&runtime, attached).unwrap();
        let call = metadata("sum_shared", &[("numbers", 10_000), ("parts", 7)]);
        let run = run(&pool, &GatedPages::new(0), &call, 4);
        assert_eq!(sorted(&run), ["49995000"]);
        assert_eq!(run.tasks, 7);
        pool.release().unwrap();
    }
}

#[test]
fn a_failing_task_fails_the_call() {
    let runtime = load("scheduler", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let error = try_run(&pool, &GatedPages::new(0), &metadata("fail_in_task", &[]), 3, &[]).unwrap_err();
    assert!(error.0.contains("the third task fails"), "{error:?}");
}
