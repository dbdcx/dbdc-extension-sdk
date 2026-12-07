//! Table inputs (functions contract, Lifecycle, Inputs, Parallelism): breaking and pipelined inputs, the tail of an
//! input, the order of the plan, serial and parallel inputs, and morsels that suspend while they consume.

mod common;

use dbdcx_test_core::canonical::Lift;
use dbdcx_test_core::functions::{Buffer, TakesBatches, batch, with_inputs};
use dbdcx_test_core::with_self;
use dbdcx_test_native::functions::{
    InputStepLocal, Kind, input_step, input_step_arguments, input_step_local, metadata, operator,
};
use dbdcx_test_native::pool::Pool;
use dbdcx_test_native::{Instance, RuntimeOptions, Status, Wait};

use common::{GatedPages, suspend_runtime, try_run};

fn sorted(outputs: &[Vec<u8>]) -> Vec<String> {
    let mut outputs: Vec<String> = outputs.iter().map(|o| String::from_utf8(o.clone()).unwrap()).collect();
    outputs.sort();
    outputs
}

fn sum_rows(serial: i64, emit_early: i64) -> Vec<u8> {
    let settings = [("serial", serial), ("emit_early", emit_early)];
    metadata("sum_rows", Kind::Table, &settings)
}

#[test]
fn a_breaking_input_is_consumed_before_work_begins() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let inputs = [vec![vec![1, 2], vec![3], vec![4, 5, 6], vec![7]]];
    // (whether the input is serial, the locals it gets when the host wants 4)
    for (serial, locals) in [(0, 4), (1, 1)] {
        let call = sum_rows(serial, 0);
        let run = try_run(&pool, &GatedPages::new(0), &call, 4, &inputs).unwrap();
        assert_eq!(
            sorted(&run.outputs),
            [format!("sum 28, 7 rows, 4 batches, {locals} locals")],
            "serial {serial}"
        );
    }
    pool.release().unwrap();
}

#[test]
fn an_empty_input_finishes_without_locals() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let run = try_run(&pool, &GatedPages::new(0), &sum_rows(0, 0), 4, &[vec![]]).unwrap();
    assert_eq!(sorted(&run.outputs), ["sum 0, 0 rows, 0 batches, 0 locals"]);
    pool.release().unwrap();
}

#[test]
fn a_breaking_input_must_not_emit() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let input = vec![vec![1]];
    let error = try_run(&pool, &GatedPages::new(0), &sum_rows(0, 1), 1, &[input]).unwrap_err();
    assert!(error.0.contains("must not emit"), "{error:?}");
}

#[test]
fn a_call_needs_an_input_per_descriptor() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let error = try_run(&pool, &GatedPages::new(0), &sum_rows(0, 0), 1, &[]).unwrap_err();
    assert!(error.0.contains("0 table inputs, its description 1"), "{error:?}");
    pool.release().unwrap();
}

#[test]
fn the_build_side_and_its_tail_finish_before_the_probe_side() {
    // The function itself fails if a step starts too early
    let runtime = suspend_runtime(RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let probe = vec![vec![1, 2, 3], vec![4, 5], vec![6, 7, 8]];
    let build = vec![vec![2, 4], vec![6, 9]];
    let call = metadata("enrich_rows", Kind::Table, &[]);
    let run = try_run(&pool, &GatedPages::new(0), &call, 4, &[probe, build]).unwrap();
    assert_eq!(sorted(&run.outputs), ["2", "4", "6"]);
    pool.release().unwrap();
}

#[test]
fn morsels_wait_on_http_while_they_consume() {
    const LOCALS: usize = 4;
    let runtime = suspend_runtime(RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let pages = GatedPages::new(LOCALS);
    let input: Vec<Vec<i64>> = (0..6).map(|i| vec![2 * i, 2 * i + 1]).collect();
    let call = metadata("fetch_rows", Kind::Table, &[]);
    let run = try_run(&pool, &pages, &call, LOCALS, &[input]).unwrap();
    let mut expected: Vec<String> = (0..12).map(|value| format!("{value}: page {value}")).collect();
    expected.sort();
    assert_eq!(
        sorted(&run.outputs),
        expected,
        "every row kept its value while it waited"
    );
    assert!(
        pages.opened(),
        "{LOCALS} batches waited at once, on 3 instances: {run:?}"
    );
    assert_eq!(run.reports.iter().map(|r| r.progress).sum::<u64>(), 12);
    assert_eq!(runtime.http().lock().unwrap().live(), 0, "every request was dropped");
    pool.release().unwrap();
}

#[test]
fn a_waiting_morsel_keeps_its_input_buffer() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    let call = with_inputs(&metadata("fetch_rows", Kind::Table, &[]), 1).unwrap();
    let operator = owner.prepare_operator(&call).unwrap();
    let arguments = input_step_arguments(0, 2);
    let step = owner.create(operator::CREATE_INPUT_STEP, operator, &arguments).unwrap();
    owner.complete(input_step::PREPARE, step, &[]).unwrap();

    let batch = batch(&[7]).unwrap();
    let length = batch.len() as u32;
    // Canceling a morsel ends its local, not the step
    for index in 0..2u32 {
        let local = owner.create(input_step::CREATE_LOCAL, step, &[index.into()]).unwrap();
        let reserve = |owner: &mut Instance| {
            let arguments = with_self(runtime.resources(), local, &[length.into()]).unwrap();
            let address = owner.call_export(InputStepLocal::RESERVE, &arguments).unwrap();
            Buffer::lift(runtime.heap(), address).unwrap()
        };
        assert_eq!(reserve(&mut owner).length, 0, "the local is not prepared");
        owner.complete(input_step_local::PREPARE, local, &[]).unwrap();
        let buffer = reserve(&mut owner);
        assert_eq!(buffer.length, length, "an idle local has a buffer");
        runtime.heap().write(buffer.offset, &batch).unwrap();
        let elsewhere = [(buffer.offset + 1).into(), length.into()];
        let error = owner.start(input_step_local::CONSUME, local, &elsewhere).unwrap_err();
        assert!(format!("{error:?}").contains("not in the buffer"), "{error:?}");
        let arguments = [buffer.offset.into(), length.into()];
        let status = owner.start(input_step_local::CONSUME, local, &arguments).unwrap();
        assert!(matches!(status, Status::Waiting(Wait::Http(_))), "{status:?}");
        assert_eq!(
            reserve(&mut owner).length,
            0,
            "the buffer belongs to the waiting morsel"
        );
        owner.drop(local).unwrap();
        assert_eq!(
            runtime.http().lock().unwrap().live(),
            0,
            "canceling dropped the request"
        );
    }
    assert!(owner.complete(input_step::FINISH, step, &[]).unwrap().is_none());
    owner.drop(step).unwrap();
    owner.drop(operator).unwrap();
    assert_eq!(runtime.resources().lock().unwrap().live(), 0);
}
