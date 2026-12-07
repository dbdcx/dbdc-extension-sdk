//! Planning and the lifecycle of a call site (functions contract, Planning, Lifecycle): inferred schemas, chains of
//! work steps that each step names, serial and parallel steps, calls around the morsels that wait on HTTP, and state at
//! three levels, each with one call at a time.

mod common;

use dbdcx_test_core::functions::{Input, parse_description};
use dbdcx_test_native::functions::{
    AnnouncedStep, Kind, metadata, operator, planned_call, scalar_step, with_plan_data, work_step, work_step_local,
};
use dbdcx_test_native::pool::Pool;
use dbdcx_test_native::{RuntimeOptions, Status, Wait};

use common::{GatedPages, run, suspend_runtime};

#[test]
fn each_step_names_the_next_one() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let run = run(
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
    let runtime = suspend_runtime(RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let run = run(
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
        "the morsels see what the calls around them fetched"
    );
    assert_eq!(runtime.http().lock().unwrap().live(), 0, "every request was dropped");
    pool.release().unwrap();
}

#[test]
fn a_call_infers_its_schema_and_hands_plan_data_to_the_execution() {
    let infer = metadata("infer_schema", Kind::Table, &[]);
    let runtime = suspend_runtime(RuntimeOptions::default());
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
        assert_eq!(
            (table.live(), table.dropped()),
            (0, 1),
            "only planning sent a request, and dropped it"
        );
    }
    pool.release().unwrap();

    // Plan data are bytes: a runtime that never planned the call executes the plan
    let other = suspend_runtime(RuntimeOptions::default());
    let mut owner = other.owner().unwrap();
    let planned = with_plan_data(&infer, run.description.plan_data.as_deref()).unwrap();
    let site = owner.call_site(&planned).unwrap();
    let output = owner.start(work_step_local::WORK, site.local, &[]).unwrap();
    assert_eq!(output, Status::Output(b"planned page 0".to_vec()));
    let end = owner.resume(work_step_local::WORK, site.local).unwrap();
    assert!(matches!(end, Status::Done(_)), "{end:?}");
    owner.drop_call_site(site).unwrap();
}

#[test]
fn a_serial_step_gets_one_local() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    // (whether the step is serial, the locals it gets when the host wants 4)
    for (serial, locals) in [(0, 4), (1, 1)] {
        let run = run(
            &pool,
            &GatedPages::new(0),
            &metadata("count_locals", Kind::Table, &[("serial", serial)]),
            4,
        );
        let mut outputs: Vec<String> = run
            .outputs
            .iter()
            .map(|o| String::from_utf8(o.clone()).unwrap())
            .collect();
        outputs.sort();
        let expected: Vec<String> = (0..locals).map(|index| format!("local {index} of {locals}")).collect();
        assert_eq!(outputs, expected, "serial {serial}");
    }
    pool.release().unwrap();
}

#[test]
fn a_description_says_which_inputs_are_serial() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    let call = metadata("describe_inputs", Kind::Table, &[]);
    let (state, description) = owner.with_metadata(planned_call::DESCRIBE, &call).unwrap();
    owner.drop(state).unwrap();
    let input = |breaking, serial| Input { breaking, serial };
    assert_eq!(
        parse_description(&description).unwrap().inputs,
        [input(true, true), input(false, true), input(false, false)]
    );
}

#[test]
fn a_step_is_prepared_and_finished_once() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    let chain = metadata("chain", Kind::Table, &[("steps", 2)]);
    let operator = owner.prepare_operator(&chain).unwrap();
    let first = owner.complete(operator::BEGIN_WORK, operator, &[]).unwrap();
    let AnnouncedStep { step, label, .. } = first.expect("a work step");
    assert_eq!(label, "step 1");
    assert!(
        owner.complete(operator::BEGIN_WORK, operator, &[]).is_err(),
        "the work began already"
    );
    let early = owner.create(work_step::CREATE_LOCAL, step, &[0.into()]).unwrap();
    assert!(
        owner.complete(work_step_local::PREPARE, early, &[]).is_err(),
        "the step is not prepared"
    );
    owner.drop(early).unwrap();
    owner.complete(work_step::PREPARE, step, &[1.into()]).unwrap();
    assert!(
        owner.complete(work_step::PREPARE, step, &[1.into()]).is_err(),
        "the step is prepared already"
    );
    let local = owner.prepare_work_local(step, 0).unwrap();
    assert!(
        owner.complete(work_step::FINISH, step, &[]).is_err(),
        "a step with a local does not finish"
    );
    owner.drop(local).unwrap();
    let next = owner.complete(work_step::FINISH, step, &[]).unwrap();
    let second = next.expect("the next work step");
    assert!(
        owner.complete(work_step::FINISH, step, &[]).is_err(),
        "the step is finished already"
    );
    assert!(
        owner.prepare_work_local(step, 1).is_err(),
        "a finished step gets no locals"
    );
    owner.drop(step).unwrap();

    // The host owns a step that it got, also if it never runs it
    assert_eq!(second.label, "step 2");
    owner.drop(second.step).unwrap();
    owner.drop(operator).unwrap();
}

#[test]
fn an_operator_has_the_steps_of_its_kind() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    let table = metadata("chain", Kind::Table, &[("steps", 1)]);
    let operator = owner.prepare_operator(&table).unwrap();
    let step = owner
        .create(operator::CREATE_SCALAR_STEP, operator, &[1.into()])
        .unwrap();
    let error = owner.complete(scalar_step::PREPARE, step, &[]).unwrap_err();
    assert!(error.to_string().contains("no scalar step"), "{error:?}");
    owner.drop(step).unwrap();
    owner.drop(operator).unwrap();

    let scalar = metadata("double", Kind::Scalar, &[("drop_rows", 0)]);
    let operator = owner.prepare_operator(&scalar).unwrap();
    let error = owner.complete(operator::BEGIN_WORK, operator, &[]).unwrap_err();
    assert!(error.to_string().contains("only a scalar step"), "{error:?}");
    owner.drop(operator).unwrap();
}

#[test]
fn a_resource_has_one_call_at_a_time() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    let pages = metadata("fetch_pages", Kind::Table, &[("pages", 1)]);
    let site = owner.call_site(&pages).unwrap();
    let (work, finish) = (work_step_local::WORK, work_step_local::FINISH);
    assert!(owner.resume(work, site.local).is_err(), "nothing to resume");
    let status = owner.start(work, site.local, &[]).unwrap();
    assert!(matches!(status, Status::Waiting(Wait::Http(_))), "{status:?}");
    assert!(owner.start(work, site.local, &[]).is_err(), "`work` waits");
    assert!(owner.start(finish, site.local, &[]).is_err(), "`work` waits");
    assert!(owner.resume(finish, site.local).is_err(), "another function waits");
    let status = owner.resume(work, site.local).unwrap();
    assert!(
        matches!(status, Status::Waiting(Wait::Http(_))),
        "resumed early, it waits again: {status:?}"
    );
    owner.drop_call_site(site).unwrap();
    let error = owner.start(work, site.local, &[]).unwrap_err();
    assert!(error.to_string().contains("there is no work-step-local"), "{error:?}");
}

#[test]
fn a_child_keeps_what_it_needs_of_its_parents() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    let chain = metadata("chain", Kind::Table, &[("steps", 1)]);
    let site = owner.call_site(&chain).unwrap();
    owner.drop(site.operator).unwrap();
    owner.drop(site.step).unwrap();
    let output = owner.start(work_step_local::WORK, site.local, &[]).unwrap();
    assert_eq!(output, Status::Output(b"step 1".to_vec()));
    owner.drop(site.local).unwrap();
    assert_eq!(runtime.resources().lock().unwrap().live(), 0);
}
