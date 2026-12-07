//! Scalar functions (functions contract, Scalar) and a source, with Arrow outputs.

mod common;

use dbdcx_test_core::functions::{Input, int64_output, string_output};
use dbdcx_test_native::RuntimeOptions;
use dbdcx_test_native::functions::{Kind, metadata};
use dbdcx_test_native::pool::Pool;

use common::{GatedPages, run, suspend_runtime, try_run};

/// The column names and the values of the outputs, ordered by value.
fn outputs(outputs: &[Vec<u8>]) -> Vec<(String, Vec<Option<i64>>)> {
    let mut outputs: Vec<_> = outputs.iter().map(|output| int64_output(output).unwrap()).collect();
    outputs.sort();
    outputs
}

fn result(values: &[i64]) -> (String, Vec<Option<i64>>) {
    ("result".to_owned(), values.iter().copied().map(Some).collect())
}

fn double(drop_rows: i64) -> Vec<u8> {
    metadata("double", Kind::Scalar, &[("drop_rows", drop_rows)])
}

#[test]
fn a_scalar_function_returns_one_value_per_row() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let inputs = [vec![vec![1, 2, 3], vec![], vec![4]]];
    let run = try_run(&pool, &GatedPages::new(0), &double(0), 4, &inputs).unwrap();
    assert_eq!(run.description.columns, ["result"]);
    assert_eq!(
        outputs(&run.outputs),
        [result(&[]), result(&[2, 4, 6]), result(&[8])],
        "one output per batch, also for an empty one"
    );
    pool.release().unwrap();
}

#[test]
fn a_scalar_function_must_not_drop_rows() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let inputs = [vec![vec![1, 2, 3]]];
    let error = try_run(&pool, &GatedPages::new(0), &double(1), 1, &inputs).unwrap_err();
    assert!(error.0.contains("2 results for 3 rows"), "{error:?}");
}

#[test]
fn a_scalar_function_waits_on_http_in_parallel() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let call = metadata("page_length", Kind::Scalar, &[]);
    // "page 9" has 6 characters, "page 10" has 7. Both locals wait for a response at once: the gate needs two requests
    let pages = GatedPages::new(2);
    let inputs = [vec![vec![8, 9], vec![10, 11], vec![9, 10]]];
    let run = try_run(&pool, &pages, &call, 2, &inputs).unwrap();
    let parallel = Input {
        breaking: false,
        serial: false,
    };
    assert_eq!(run.description.inputs, [parallel]);
    assert_eq!(
        outputs(&run.outputs),
        [result(&[6, 6]), result(&[6, 7]), result(&[7, 7])]
    );
    assert!(pages.opened(), "two batches waited at once: {run:?}");
    assert!(run.max_waiting <= 2, "a batch waits per local: {run:?}");
    assert_eq!(runtime.http().lock().unwrap().live(), 0, "every request was dropped");
    pool.release().unwrap();
}

#[test]
fn a_scalar_function_keeps_local_state_between_batches() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let call = metadata("batch_number", Kind::Scalar, &[("first", 5)]);
    // The function is serial: one local evaluates every batch, on whichever instance is idle
    let inputs = [vec![vec![1, 2], vec![3, 4], vec![5, 6]]];
    let run = try_run(&pool, &GatedPages::new(0), &call, 4, &inputs).unwrap();
    let serial = Input {
        breaking: false,
        serial: true,
    };
    assert_eq!(run.description.inputs, [serial]);
    assert_eq!(
        outputs(&run.outputs),
        [result(&[5, 5]), result(&[6, 6]), result(&[7, 7])],
        "the local starts where the operator says and counts its batches"
    );
    pool.release().unwrap();
}

#[test]
fn a_scalar_function_has_plan_data_reports_and_types_with_metadata() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let call = metadata("number_json", Kind::Scalar, &[]);
    let inputs = [vec![vec![1, 2], vec![3]]];
    let run = try_run(&pool, &GatedPages::new(0), &call, 2, &inputs).unwrap();
    assert_eq!(run.description.types, [Some("JSON".to_owned())]);
    let mut values: Vec<_> = run.outputs.iter().flat_map(|o| string_output(o).unwrap()).collect();
    values.sort();
    let expected = [1, 2, 3].map(|number| Some(format!(r#"{{"number": {number}}}"#)));
    assert_eq!(values, expected, "the key is from the plan data");
    assert_eq!(run.reports.iter().map(|r| r.progress).sum::<u64>(), 3);
    let metrics = run.reports.iter().flat_map(|r| &r.metrics);
    let rows: u64 = metrics.filter(|(id, _)| *id == 1).map(|(_, value)| value).sum();
    assert_eq!(rows, 3, "every local reports its rows when it leaves");
    pool.release().unwrap();
}

#[test]
fn a_source_emits_every_row_once() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let call = metadata("integers", Kind::Table, &[("count", 10)]);
    let run = run(&pool, &GatedPages::new(0), &call, 3);
    assert_eq!(run.description.columns, ["value"]);
    let batches = outputs(&run.outputs);
    assert!(batches.iter().all(|(name, _)| name == "value"), "{batches:?}");
    let values: Vec<_> = batches.into_iter().flat_map(|(_, values)| values).collect();
    assert_eq!(values, (0..10).map(Some).collect::<Vec<_>>());
    assert_eq!(run.reports.iter().map(|r| r.progress).sum::<u64>(), 10);
    pool.release().unwrap();
}
