//! The lifecycle of a call site (functions contract, Lifecycle): chains of work steps that each step names,
//! operations around the morsels that wait on HTTP, and state at three levels that is destroyed children first.

mod common;

use dbdcx_test_native::functions::{Kind, metadata};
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
