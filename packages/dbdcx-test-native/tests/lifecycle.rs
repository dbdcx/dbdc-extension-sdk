//! Planning and the lifecycle of a call site (functions contract, Planning, Lifecycle): inferred schemas, chains of
//! work steps that each step names, limits on their parallelism, operations around the morsels that
//! wait on HTTP, and state at three levels that is destroyed children first.

mod common;

use dbdcx_test_core::functions::{Input, parse_description};
use dbdcx_test_native::functions::{Kind, OP_DESCRIBE_CALL, OP_WORK, metadata, with_plan_data};
use dbdcx_test_native::pool::Pool;
use dbdcx_test_native::{Status, WorkerOptions};

use common::{GatedPages, run, suspend_worker};

#[test]
fn each_step_names_the_next_one() {
    let worker = suspend_worker(WorkerOptions::default());
    let pool = Pool::new(&worker, 1).unwrap();
    let run = run(
        &worker,
        &pool,
        &GatedPages::new(0),
        &metadata("chain", Kind::Table, &[("steps", 3)]),
        2,
    );
    let outputs: Vec<String> = run
        .outputs
        .iter()
        .map(|o| String::from_utf8(o.clone()).unwrap())
        .collect();
    assert_eq!(
        outputs,
        ["step 1", "step 2", "step 3"],
        "the steps ran in chain order, each with its own state"
    );
    pool.release().unwrap();
}

#[test]
fn prepare_begin_and_finish_wait_on_http() {
    let worker = suspend_worker(WorkerOptions::default());
    let pool = Pool::new(&worker, 1).unwrap();
    let run = run(
        &worker,
        &pool,
        &GatedPages::new(0),
        &metadata("fetch_in_lifecycle", Kind::Table, &[]),
        1,
    );
    let outputs: Vec<String> = run
        .outputs
        .iter()
        .map(|o| String::from_utf8(o.clone()).unwrap())
        .collect();
    assert_eq!(
        outputs,
        [
            "page 0, page 5, page 1, page 3, none",
            "page 0, page 5, page 2, page 3, page 4"
        ],
        "the morsels see what the operations around them fetched"
    );
    assert_eq!(worker.http().lock().unwrap().live(), 0, "every request was dropped");
    pool.release().unwrap();
}

#[test]
fn a_call_infers_its_schema_and_hands_plan_data_to_the_execution() {
    let infer = metadata("infer_schema", Kind::Table, &[]);
    let worker = suspend_worker(WorkerOptions::default());
    let pool = Pool::new(&worker, 2).unwrap();
    let run = run(&worker, &pool, &GatedPages::new(0), &infer, 1);
    assert_eq!(
        run.description.columns,
        ["page 0"],
        "the schema comes from the response"
    );
    assert_eq!(run.outputs, [b"planned page 0"], "the execution got the plan data");
    {
        let table = worker.http().lock().unwrap();
        assert_eq!(
            (table.live(), table.dropped()),
            (0, 1),
            "only planning sent a request, and dropped it"
        );
    }
    pool.release().unwrap();

    // Plan data are bytes: a worker that never planned the call executes the plan
    let other = suspend_worker(WorkerOptions::default());
    let mut owner = other.owner().unwrap();
    let planned = with_plan_data(&infer, run.description.plan_data.as_deref()).unwrap();
    let site = owner.call_site(&planned).unwrap();
    let Status::Output { continuation, output } = owner.step_raw(OP_WORK, site.local, 0, 0).unwrap() else {
        panic!("expected output");
    };
    assert_eq!(output, b"planned page 0");
    assert!(matches!(owner.resume(continuation).unwrap(), Status::Done { .. }));
    owner.destroy_call_site(site).unwrap();
}

#[test]
fn a_step_gets_at_most_max_parallelism_locals() {
    let worker = suspend_worker(WorkerOptions::default());
    let pool = Pool::new(&worker, 2).unwrap();
    // (max_parallelism of the step, the locals it gets when the host wants 4)
    for (max_parallelism, locals) in [(0, 4), (1, 1), (2, 2), (9, 4)] {
        let run = run(
            &worker,
            &pool,
            &GatedPages::new(0),
            &metadata("count_locals", Kind::Table, &[("max_parallelism", max_parallelism)]),
            4,
        );
        let mut outputs: Vec<String> = run
            .outputs
            .iter()
            .map(|o| String::from_utf8(o.clone()).unwrap())
            .collect();
        outputs.sort();
        let expected: Vec<String> = (0..locals).map(|index| format!("local {index} of {locals}")).collect();
        assert_eq!(outputs, expected, "max_parallelism {max_parallelism}");
    }
    pool.release().unwrap();
}

#[test]
fn a_description_limits_the_parallelism_of_its_inputs() {
    let worker = suspend_worker(WorkerOptions::default());
    let mut owner = worker.owner().unwrap();
    let call = metadata("describe_inputs", Kind::Table, &[]);
    let Status::Done { payload, .. } = owner.step(OP_DESCRIBE_CALL, 0, &call).unwrap() else {
        panic!("expected a description");
    };
    let input = |breaking, max_parallelism| Input {
        breaking,
        max_parallelism,
    };
    assert_eq!(
        parse_description(&payload).unwrap().inputs,
        [input(true, 1), input(false, 4), input(false, 0)]
    );
}

#[test]
fn a_step_is_prepared_and_finished_once() {
    let worker = suspend_worker(WorkerOptions::default());
    let mut owner = worker.owner().unwrap();
    let query = owner
        .prepare_query(&metadata("chain", Kind::Table, &[("steps", 2)]))
        .unwrap();
    let first = owner.begin_work(query).unwrap().expect("a work step");
    let step = owner.prepare_step(query, &first, 1).unwrap();
    assert!(
        owner.prepare_step(query, &first, 1).is_err(),
        "the step is prepared already"
    );
    let local = owner.prepare_local_step_state(step, 0).unwrap();
    assert!(owner.finish_step(step).is_err(), "a step with a local does not finish");
    owner.destroy_local_step_state(local).unwrap();
    let second = owner.finish_step(step).unwrap().expect("the next work step");
    assert!(owner.finish_step(step).is_err(), "the step is finished already");
    assert!(
        owner.prepare_local_step_state(step, 1).is_err(),
        "a finished step gets no locals"
    );
    owner.destroy_step(step).unwrap();

    // A step that is returned but never prepared goes with its query
    assert_eq!(second.label, "step 2");
    owner.destroy_query(query).unwrap();
}

#[test]
fn state_is_destroyed_children_first() {
    let worker = suspend_worker(WorkerOptions::default());
    let mut owner = worker.owner().unwrap();
    let site = owner
        .call_site(&metadata("chain", Kind::Table, &[("steps", 1)]))
        .unwrap();

    let refused = |status: &Status| matches!(status, Status::Error(_));
    let destroy_step = owner
        .step(dbdcx_test_native::functions::OP_DESTROY_STEP, site.step, &[])
        .unwrap();
    assert!(
        refused(&destroy_step),
        "a step with a live local stays: {destroy_step:?}"
    );
    let destroy_query = owner
        .step(dbdcx_test_native::functions::OP_DESTROY_QUERY, site.query, &[])
        .unwrap();
    assert!(
        refused(&destroy_query),
        "a query with a live step stays: {destroy_query:?}"
    );

    owner.destroy_call_site(site).unwrap();
}
