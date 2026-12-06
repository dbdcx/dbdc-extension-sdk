//! Table inputs (functions contract, Lifecycle, Inputs, Parallelism): breaking and pipelined inputs, the tail of an
//! input, the order of the plan, limits on the parallelism of an input, and morsels that suspend while they consume.

mod common;

use dbdcx_test_core::functions::{batch, input_step_setup, with_inputs};
use dbdcx_test_native::functions::{Kind, OP_CONSUME, OP_PREPARE_STEP, metadata};
use dbdcx_test_native::pool::Pool;
use dbdcx_test_native::{Status, WorkerOptions};

use common::{GatedPages, suspend_worker, try_run};

fn sorted(outputs: &[Vec<u8>]) -> Vec<String> {
    let mut outputs: Vec<String> = outputs.iter().map(|o| String::from_utf8(o.clone()).unwrap()).collect();
    outputs.sort();
    outputs
}

fn sum_rows(max_parallelism: i64, emit_early: i64) -> Vec<u8> {
    let settings = [("max_parallelism", max_parallelism), ("emit_early", emit_early)];
    metadata("sum_rows", Kind::Table, &settings)
}

#[test]
fn a_breaking_input_is_consumed_before_work_begins() {
    let worker = suspend_worker(WorkerOptions::default());
    let pool = Pool::new(&worker, 2).unwrap();
    let inputs = [vec![vec![1, 2], vec![3], vec![4, 5, 6], vec![7]]];
    // (max_parallelism of the input, the locals it gets when the host wants 4)
    for (max_parallelism, locals) in [(0, 4), (1, 1), (2, 2)] {
        let call = sum_rows(max_parallelism, 0);
        let run = try_run(&worker, &pool, &GatedPages::new(0), &call, 4, &inputs).unwrap();
        assert_eq!(
            sorted(&run.outputs),
            [format!("sum 28, 7 rows, 4 batches, {locals} locals")],
            "max_parallelism {max_parallelism}"
        );
    }
    pool.release().unwrap();
}

#[test]
fn an_empty_input_finishes_without_locals() {
    let worker = suspend_worker(WorkerOptions::default());
    let pool = Pool::new(&worker, 1).unwrap();
    let run = try_run(&worker, &pool, &GatedPages::new(0), &sum_rows(0, 0), 4, &[vec![]]).unwrap();
    assert_eq!(sorted(&run.outputs), ["sum 0, 0 rows, 0 batches, 0 locals"]);
    pool.release().unwrap();
}

#[test]
fn a_breaking_input_must_not_emit() {
    let worker = suspend_worker(WorkerOptions::default());
    let pool = Pool::new(&worker, 1).unwrap();
    let input = vec![vec![1]];
    let error = try_run(&worker, &pool, &GatedPages::new(0), &sum_rows(0, 1), 1, &[input]).unwrap_err();
    assert!(error.0.contains("must not emit"), "{error:?}");
}

#[test]
fn a_call_needs_an_input_per_descriptor() {
    let worker = suspend_worker(WorkerOptions::default());
    let pool = Pool::new(&worker, 1).unwrap();
    let error = try_run(&worker, &pool, &GatedPages::new(0), &sum_rows(0, 0), 1, &[]).unwrap_err();
    assert!(error.0.contains("0 table inputs, its description 1"), "{error:?}");
    pool.release().unwrap();
}

#[test]
fn the_build_side_and_its_tail_finish_before_the_probe_side() {
    // The function itself fails if a step starts too early
    let worker = suspend_worker(WorkerOptions::default());
    let pool = Pool::new(&worker, 2).unwrap();
    let probe = vec![vec![1, 2, 3], vec![4, 5], vec![6, 7, 8]];
    let build = vec![vec![2, 4], vec![6, 9]];
    let call = metadata("enrich_rows", Kind::Table, &[]);
    let run = try_run(&worker, &pool, &GatedPages::new(0), &call, 4, &[probe, build]).unwrap();
    assert_eq!(sorted(&run.outputs), ["2", "4", "6"]);
    pool.release().unwrap();
}

#[test]
fn morsels_wait_on_http_while_they_consume() {
    const LOCALS: usize = 4;
    let worker = suspend_worker(WorkerOptions::default());
    let pool = Pool::new(&worker, 2).unwrap();
    let pages = GatedPages::new(LOCALS);
    let input: Vec<Vec<i64>> = (0..6).map(|i| vec![2 * i, 2 * i + 1]).collect();
    let call = metadata("fetch_rows", Kind::Table, &[]);
    let run = try_run(&worker, &pool, &pages, &call, LOCALS, &[input]).unwrap();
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
    assert_eq!(worker.http().lock().unwrap().live(), 0, "every request was dropped");
    pool.release().unwrap();
}

#[test]
fn a_canceled_morsel_gives_the_input_buffer_back() {
    let worker = suspend_worker(WorkerOptions::default());
    let mut owner = worker.owner().unwrap();
    let call = with_inputs(&metadata("fetch_rows", Kind::Table, &[]), 1).unwrap();
    let query = owner.prepare_query(&call).unwrap();
    let Status::Done { value: step, .. } = owner.step(OP_PREPARE_STEP, query, &input_step_setup(0, 1)).unwrap() else {
        panic!("expected a step");
    };
    let local = owner.prepare_local_step_state(step, 0).unwrap();

    let batch = batch(&[7]).unwrap();
    let length = batch.len() as u32;
    for _ in 0..2 {
        let pointer = owner
            .call::<(u32, u32), u32>("dbdcx_worker_input", (local, length))
            .unwrap();
        assert_ne!(pointer, 0, "an idle local has an input buffer");
        worker.heap().write(pointer, &batch).unwrap();
        let Status::Http { continuation, .. } = owner.step_raw(OP_CONSUME, local, pointer, length).unwrap() else {
            panic!("expected an HTTP wait");
        };
        let busy = owner
            .call::<(u32, u32), u32>("dbdcx_worker_input", (local, length))
            .unwrap();
        assert_eq!(busy, 0, "the buffer belongs to the suspended morsel");
        assert!(matches!(owner.cancel(continuation).unwrap(), Status::Done { .. }));
    }
    assert_eq!(
        worker.http().lock().unwrap().live(),
        0,
        "canceling dropped the requests"
    );
    owner.destroy_local_step_state(local).unwrap();
    owner.destroy_step(step).unwrap();
    owner.destroy_query(query).unwrap();
}
