//! Planning and the life of a call (functions contract): inferred schemas, plan data, one task after the other, and waits
//! around them.

mod common;

use dbdcx_test_core::HttpResponse;
use dbdcx_test_core::functions::text_output;
use dbdcx_test_core::interfaces::runtime::task_execution::worker;
use dbdcx_test_native::functions::table_function::{Executor, executor};
use dbdcx_test_native::functions::{WORKER, metadata, with_plan_data};
use dbdcx_test_native::pool::Pool;
use dbdcx_test_native::{RuntimeOptions, Status, Wait};

use common::{GatedPages, load, run, texts};

#[test]
fn a_task_begins_when_the_one_before_is_finished() {
    let runtime = load("lifecycle", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let run = run(&pool, &GatedPages::new(0), &metadata("phases", &[("phases", 3)]), 2);
    let expected = [1, 1, 2, 2, 3, 3].map(|phase| format!("phase {phase}"));
    assert_eq!(texts(&run), expected);
    pool.release().unwrap();
}

#[test]
fn run_waits_before_and_after_its_tasks() {
    for attached in [0, 1] {
        let runtime = load("lifecycle", RuntimeOptions::default());
        let pool = Pool::new(&runtime, attached).unwrap();
        let run = run(&pool, &GatedPages::new(0), &metadata("fetch_around_task", &[]), 1);
        assert_eq!(texts(&run), ["page 0, page 1, page 2"]);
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
    assert_eq!(texts(&run), ["planned page 0"], "the execution got the plan data");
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
    let (call, worker, started) = other.begin_worker(&mut owner, &planned, vec![]).unwrap();
    assert_eq!(started.wait(), Some(Wait::Output));
    let offered = other.imports().execution().unwrap().offered(WORKER).unwrap();
    let output = other.heap().read(offered.offset, offered.length).unwrap();
    assert_eq!(text_output(&output).unwrap(), "planned page 0");
    other.imports().execution().unwrap().take_output(WORKER);
    assert_eq!(owner.resume(worker::RUN, worker).unwrap(), Status::Done(None));
    owner.drop(worker).unwrap();
    owner.drop(call).unwrap();
}

#[test]
fn an_executor_is_called_in_order() {
    let runtime = load("lifecycle", RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    let pages = metadata("fetch_around_task", &[]);
    let unused = owner.with_metadata::<Executor>(&pages).unwrap();
    assert!(owner.resume(executor::RUN, unused).is_err(), "nothing to resume");
    owner.drop(unused).unwrap();

    let (call, started) = runtime.begin(&mut owner, &pages, vec![]).unwrap();
    let Some(Wait::Http(request)) = started.wait() else {
        panic!("expected a wait: {started:?}");
    };
    assert!(owner.start(executor::RUN, call).is_err(), "it waits");
    let early = owner.resume(executor::RUN, call).unwrap();
    assert_eq!(early, started, "resumed early, it waits again");

    let response = HttpResponse {
        status: 200,
        headers: vec![],
        body: b"page 0".to_vec(),
    };
    runtime.http().lock().unwrap().complete(request, response);
    let status = owner.resume(executor::RUN, call).unwrap();
    assert!(matches!(status, Status::Scheduled(_)), "{status:?}");
    // Nobody works on the task, but the executor does not know of it
    let error = owner.start(executor::RUN, call).unwrap_err().to_string();
    assert!(error.contains("called already"), "{error}");
    let status = owner.resume(executor::RUN, call).unwrap();
    assert_eq!(status.wait(), Some(Wait::Turn), "it goes on after the task");
    owner.drop(call).unwrap();
    let error = owner.start(executor::RUN, call).unwrap_err().to_string();
    assert!(
        error.contains("there is no dbdcx:functions/table-function@0.1.0#executor"),
        "{error}"
    );
}
