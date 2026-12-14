//! Planning and the life of a call (functions contract): inferred schemas, plan data, phases of tasks, and waits around
//! them.

mod common;

use dbdcx_test_native::functions::table_function::{Executor, executor};
use dbdcx_test_native::functions::{metadata, with_plan_data};
use dbdcx_test_native::pool::Pool;
use dbdcx_test_native::{RuntimeOptions, Status, Wait};

use common::{GatedPages, load, run};

#[test]
fn a_phase_begins_when_the_tasks_before_are_finished() {
    let runtime = load("lifecycle", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let run = run(&pool, &GatedPages::new(0), &metadata("phases", &[("phases", 3)]), 2);
    let expected: Vec<_> = [1, 1, 2, 2, 3, 3]
        .iter()
        .map(|phase| format!("phase {phase}").into_bytes())
        .collect();
    assert_eq!(run.outputs, expected);
    pool.release().unwrap();
}

#[test]
fn run_waits_before_and_after_its_tasks() {
    for attached in [0, 1] {
        let runtime = load("lifecycle", RuntimeOptions::default());
        let pool = Pool::new(&runtime, attached).unwrap();
        let run = run(&pool, &GatedPages::new(0), &metadata("fetch_around_task", &[]), 1);
        assert_eq!(run.outputs, [b"page 0, page 1, page 2"]);
        assert_eq!(runtime.http().lock().unwrap().live(), 0, "every request was dropped");
        pool.release().unwrap();
    }
}

#[test]
fn a_call_infers_its_schema_and_hands_plan_data_to_the_execution() {
    let infer = metadata("infer_schema", &[]);
    let runtime = load("lifecycle", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let run = run(&pool, &GatedPages::new(0), &infer, 1);
    assert_eq!(
        run.description.columns,
        ["page 0"],
        "the schema comes from the response"
    );
    assert_eq!(run.outputs, [b"planned page 0"], "the execution got the plan data");
    {
        let table = runtime.http().lock().unwrap();
        let requests = (table.live(), table.dropped());
        assert_eq!(requests, (0, 1), "only planning sent a request, and dropped it");
    }
    pool.release().unwrap();

    // Plan data are bytes: a runtime that never planned the call executes the plan
    let other = load("lifecycle", RuntimeOptions::default());
    let mut owner = other.owner().unwrap();
    let planned = with_plan_data(&infer, run.description.plan_data.as_deref()).unwrap();
    let (call, started) = other.begin(&mut owner, &planned).unwrap();
    assert_eq!(started.wait(), Some(Wait::Output));
    let offered = other.imports().execution().unwrap().offered(0).unwrap();
    assert_eq!(
        other.heap().read(offered.offset, offered.length).unwrap(),
        b"planned page 0"
    );
    other.imports().execution().unwrap().take_output(0);
    assert_eq!(owner.resume(executor::RUN, call).unwrap(), Status::Done(None));
    owner.drop(call).unwrap();
}

#[test]
fn the_host_says_how_many_tasks_are_worth_spawning() {
    let runtime = load("lifecycle", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 0).unwrap();
    for (wanted, answer) in [(0, "1"), (1, "1"), (4, "4")] {
        let run = run(&pool, &GatedPages::new(0), &metadata("parallelism", &[]), wanted);
        assert_eq!(run.outputs, [answer.as_bytes()]);
    }
    pool.release().unwrap();
}

#[test]
fn a_function_is_called_once() {
    let runtime = load("scheduler", RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    let pages = metadata("prefetch_pages", &[("pages", 1), ("ahead", 1)]);
    let unused = owner.with_metadata::<Executor>(&pages).unwrap();
    assert!(owner.resume(executor::RUN, unused).is_err(), "nothing to resume");
    owner.drop(unused).unwrap();

    let (call, started) = runtime.begin(&mut owner, &pages).unwrap();
    assert!(matches!(started.wait(), Some(Wait::Http(_))), "{started:?}");
    assert!(owner.start(executor::RUN, call).is_err(), "it waits");
    let early = owner.resume(executor::RUN, call).unwrap();
    assert_eq!(early, started, "resumed early, it waits again");
    owner.drop(call).unwrap();
    let error = owner.start(executor::RUN, call).unwrap_err().to_string();
    assert!(
        error.contains("there is no dbdcx:functions/table-function@0.1.0#executor"),
        "{error}"
    );
}
