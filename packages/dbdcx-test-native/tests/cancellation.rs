//! Cancellation (runtime contract, Resources): dropping a resource cancels its call, wherever it waits, and releases its
//! state and its requests. Other calls stay as they are.

mod common;

use dbdcx_test_core::execution::MAIN;
use dbdcx_test_core::functions::{Input, text_output};
use dbdcx_test_core::interfaces::runtime::task_execution::worker;
use dbdcx_test_native::functions::table_function::{executor, planner};
use dbdcx_test_native::functions::{WORKER, metadata};
use dbdcx_test_native::{Runtime, RuntimeOptions, Status, Wait};

use common::{YieldSetter, load};

fn live_requests(runtime: &Runtime) -> usize {
    runtime.http().lock().unwrap().live()
}

#[test]
fn an_executor_is_canceled_wherever_it_waits() {
    let runtime = load("lifecycle", RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();

    // For a request that never gets an answer
    let pages = metadata("fetch_around_task", &[]);
    let (call, started) = runtime.begin(&mut owner, &pages, vec![]).unwrap();
    assert!(matches!(started.wait(), Some(Wait::Http(_))), "{started:?}");
    assert_eq!(live_requests(&runtime), 1);
    owner.drop(call).unwrap();
    assert_eq!(live_requests(&runtime), 0, "canceling dropped the request");

    // For its turn; it spins until the setter asks for it
    let runtime = load("scheduler", RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    let setter = YieldSetter::start(vec![owner.yield_flag()]);
    let spins = metadata("wait_for_yield_request", &[("morsels", 0)]);
    let (call, started) = runtime.begin(&mut owner, &spins, vec![]).unwrap();
    assert_eq!(started.wait(), Some(Wait::Turn));
    drop(setter);
    owner.drop(call).unwrap();

    // While its task runs
    let tree = metadata("walk_tree", &[("depth", 1)]);
    let (call, started) = runtime.begin(&mut owner, &tree, vec![]).unwrap();
    assert!(matches!(started, Status::Scheduled(_)), "{started:?}");
    owner.drop(call).unwrap();
    assert_eq!(runtime.resources().lock().unwrap().live(), 0);
}

#[test]
fn a_worker_is_canceled_while_it_reads_and_emits() {
    let runtime = load("inputs", RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    let sum = metadata("sum_rows", &[("serial", 1), ("emit_early", 0)]);
    let input = Input {
        breaking: true,
        serial: true,
    };
    let (call, worker, started) = runtime.begin_worker(&mut owner, &sum, vec![(input, vec![])]).unwrap();
    assert_eq!(started.wait(), Some(Wait::Morsel));
    owner.drop(worker).unwrap();
    owner.drop(call).unwrap();

    let runtime = load("lifecycle", RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    // Every time, the call before is gone
    for _ in 0..3 {
        let live = metadata("live_calls", &[]);
        let (call, worker, started) = runtime.begin_worker(&mut owner, &live, vec![]).unwrap();
        assert_eq!(started.wait(), Some(Wait::Output));
        let offered = runtime.imports().execution().unwrap().offered(WORKER).unwrap();
        let output = runtime.heap().read(offered.offset, offered.length).unwrap();
        assert_eq!(text_output(&output).unwrap(), "2", "the executor and its worker live");
        owner.drop(worker).unwrap();
        owner.drop(call).unwrap();
    }
}

#[test]
fn a_worker_is_canceled_without_the_executor() {
    let runtime = load("scheduler", RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    let pages = metadata("prefetch_pages", &[("pages", 2), ("ahead", 2)]);
    let (call, worker, _) = runtime.begin_worker(&mut owner, &pages, vec![]).unwrap();
    assert_eq!(live_requests(&runtime), 2);
    owner.drop(worker).unwrap();
    assert_eq!(live_requests(&runtime), 0, "canceling dropped the requests");
    assert!(owner.resume(worker::RUN, worker).is_err(), "it is gone");

    // The executor does not know of it
    runtime.imports().enter(0, MAIN).unwrap();
    assert_eq!(owner.resume(executor::RUN, call).unwrap(), Status::Done(None));
    owner.drop(call).unwrap();
    assert_eq!(runtime.resources().lock().unwrap().live(), 0);
}

#[test]
fn planning_is_canceled() {
    let runtime = load("lifecycle", RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    let (call, started) = owner
        .call_with_metadata(planner::DESCRIBE, &metadata("infer_schema", &[]))
        .unwrap();
    assert!(matches!(started.wait(), Some(Wait::Http(_))), "{started:?}");
    owner.drop(call).unwrap();
    assert_eq!(live_requests(&runtime), 0, "canceling dropped the request");
    assert!(owner.resume(planner::DESCRIBE, call).is_err(), "it is gone");
}
