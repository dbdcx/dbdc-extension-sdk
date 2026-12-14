//! Cancellation (runtime contract, Resources): dropping a resource cancels its call, wherever it waits, and releases its
//! state and its requests. Other calls stay as they are.

mod common;

use dbdcx_test_core::Resource;
use dbdcx_test_core::execution::{MAIN, Phase, Spawned};
use dbdcx_test_core::functions::Input;
use dbdcx_test_core::interfaces::runtime::task_execution::{Task, task};
use dbdcx_test_native::functions::metadata;
use dbdcx_test_native::functions::table_function::{executor, planner};
use dbdcx_test_native::{Instance, Runtime, RuntimeOptions, Status, Wait};

use common::{YieldSetter, load};

fn live_requests(runtime: &Runtime) -> usize {
    runtime.http().lock().unwrap().live()
}

/// Starts the next task that was spawned, on this instance.
fn start_task(runtime: &Runtime, owner: &mut Instance) -> (Resource<Task>, Status) {
    let spawned = runtime.imports().execution().unwrap().take_spawned();
    let Some(Spawned { task, body, argument }) = spawned.into_iter().next() else {
        panic!("no task was spawned");
    };
    let address = owner.put(&argument).unwrap();
    let arguments = [body.into(), address.into(), (argument.len() as u32).into()];
    let resource = owner.construct(&arguments).unwrap();
    runtime.imports().enter(0, task).unwrap();
    let status = owner.start(task::RUN, resource).unwrap();
    runtime.imports().enter(0, MAIN).unwrap();
    (resource, status)
}

#[test]
fn run_is_canceled_wherever_it_waits() {
    let runtime = load("scheduler", RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();

    // For a request that never gets an answer
    let pages = metadata("prefetch_pages", &[("pages", 2), ("ahead", 2)]);
    let (call, _) = runtime.begin(&mut owner, &pages).unwrap();
    assert_eq!(live_requests(&runtime), 2);
    owner.drop(call).unwrap();
    assert_eq!(live_requests(&runtime), 0, "canceling dropped the requests");

    // For its turn; it spins until the setter asks for it
    let setter = YieldSetter::start(vec![owner.yield_flag()]);
    let (call, started) = runtime
        .begin(&mut owner, &metadata("wait_for_yield_request", &[("tasks", 0)]))
        .unwrap();
    assert_eq!(started.wait(), Some(Wait::Turn));
    drop(setter);
    owner.drop(call).unwrap();

    // For all its tasks
    let (call, started) = runtime
        .begin(&mut owner, &metadata("walk_tree", &[("depth", 1)]))
        .unwrap();
    assert_eq!(started.wait(), Some(Wait::AllTasks));
    owner.drop(call).unwrap();
    assert_eq!(runtime.resources().lock().unwrap().live(), 0);
}

#[test]
fn run_is_canceled_while_it_reads_and_emits() {
    let runtime = load("inputs", RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    let call = metadata("sum_rows", &[("serial", 1), ("emit_early", 0)]);
    let input = Input {
        breaking: true,
        serial: true,
    };
    runtime.imports().execution().unwrap().begin(Phase::Running {
        scalar: false,
        parallelism: 1,
        inputs: vec![(input, vec![])],
    });
    let (reading, started) = owner.call_with_metadata(executor::RUN, &call).unwrap();
    assert_eq!(started.wait(), Some(Wait::Input(0)));
    owner.drop(reading).unwrap();

    let runtime = load("lifecycle", RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    // Every time, the call before is gone
    for _ in 0..3 {
        let (call, started) = runtime.begin(&mut owner, &metadata("live_calls", &[])).unwrap();
        assert_eq!(started.wait(), Some(Wait::Output));
        let offered = runtime.imports().execution().unwrap().offered(MAIN).unwrap();
        let output = runtime.heap().read(offered.offset, offered.length).unwrap();
        assert_eq!(output, b"1", "calls that live");
        owner.drop(call).unwrap();
    }
}

#[test]
fn a_task_is_canceled_without_the_others() {
    let runtime = load("scheduler", RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    let (call, started) = runtime
        .begin(&mut owner, &metadata("fetch_pages", &[("pages", 1)]))
        .unwrap();
    assert!(
        matches!(started.wait(), Some(Wait::Metrics)),
        "the estimate is reported: {started:?}"
    );
    let (first, status) = start_task(&runtime, &mut owner);
    assert!(matches!(status.wait(), Some(Wait::Http(_))), "{status:?}");
    assert_eq!(live_requests(&runtime), 1);
    owner.drop(first).unwrap();
    assert_eq!(live_requests(&runtime), 0, "canceling dropped the request");

    // `run` did not wait for it
    runtime.imports().execution().unwrap().take_report(MAIN);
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

#[test]
fn a_task_is_canceled_while_it_loads_shared_state() {
    let runtime = load("scheduler", RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    let sum = metadata("sum_shared", &[("numbers", 10), ("parts", 1)]);
    let (call, started) = runtime.begin(&mut owner, &sum).unwrap();
    assert!(
        matches!(started.wait(), Some(Wait::Task(_))),
        "sharing does not wait: {started:?}"
    );
    let (task, status) = start_task(&runtime, &mut owner);
    assert!(matches!(status.wait(), Some(Wait::Shared(_))), "{status:?}");
    owner.drop(task).unwrap();
    owner.drop(call).unwrap();
    assert_eq!(runtime.resources().lock().unwrap().live(), 0);
}
