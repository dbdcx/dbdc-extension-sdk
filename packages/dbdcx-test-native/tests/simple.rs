//! Scalar functions (functions contract, Scalar) and a source, with Arrow outputs.

mod common;

use dbdcx_test_core::functions::{Input, int64_output, string_output};
use dbdcx_test_native::RuntimeOptions;
use dbdcx_test_native::functions::{metadata, scalar_function, table_function};
use dbdcx_test_native::pool::Pool;

use common::{GatedPages, load, run, try_run_scalar};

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
    metadata("double", &[("drop_rows", drop_rows)])
}

#[test]
fn a_scalar_function_returns_one_value_per_row() {
    let runtime = load("simple", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let inputs = [vec![vec![1, 2, 3], vec![], vec![4]]];
    let run = try_run_scalar(&pool, &GatedPages::new(0), &double(0), 4, &inputs).unwrap();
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
    let runtime = load("simple", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let inputs = [vec![vec![1, 2, 3]]];
    let error = try_run_scalar(&pool, &GatedPages::new(0), &double(1), 1, &inputs).unwrap_err();
    assert!(error.0.contains("2 results for 3 rows"), "{error:?}");
}

#[test]
fn a_scalar_function_waits_on_http_in_parallel() {
    let runtime = load("simple", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let call = metadata("page_length", &[]);
    // "page 9" has 6 characters, "page 10" has 7. Two batches wait for a response at once: the gate needs two requests
    let pages = GatedPages::new(2);
    let inputs = [vec![vec![8, 9], vec![10, 11], vec![9, 10]]];
    let run = try_run_scalar(&pool, &pages, &call, 2, &inputs).unwrap();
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
    assert!(
        runtime.http().lock().unwrap().max_pending() <= 2,
        "a batch waits per evaluator"
    );
    assert_eq!(runtime.http().lock().unwrap().live(), 0, "every request was dropped");
    pool.release().unwrap();
}

#[test]
fn a_serial_scalar_function_counts_its_batches() {
    let runtime = load("simple", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let call = metadata("batch_number", &[("first", 5)]);
    // The function is serial: `run` evaluates every batch itself
    let inputs = [vec![vec![1, 2], vec![3, 4], vec![5, 6]]];
    let run = try_run_scalar(&pool, &GatedPages::new(0), &call, 4, &inputs).unwrap();
    let serial = Input {
        breaking: false,
        serial: true,
    };
    assert_eq!(run.description.inputs, [serial]);
    assert_eq!(
        outputs(&run.outputs),
        [result(&[5, 5]), result(&[6, 6]), result(&[7, 7])],
        "it starts where the setting says and counts its batches"
    );
    assert_eq!(run.tasks, 0);
    pool.release().unwrap();
}

#[test]
fn a_scalar_function_has_plan_data_reports_and_types_with_metadata() {
    let runtime = load("simple", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let call = metadata("number_json", &[]);
    let inputs = [vec![vec![1, 2], vec![3]]];
    let run = try_run_scalar(&pool, &GatedPages::new(0), &call, 2, &inputs).unwrap();
    assert_eq!(run.description.types, [Some("JSON".to_owned())]);
    let mut values: Vec<_> = run.outputs.iter().flat_map(|o| string_output(o).unwrap()).collect();
    values.sort();
    let expected = [1, 2, 3].map(|number| Some(format!(r#"{{"number": {number}}}"#)));
    assert_eq!(values, expected, "the key is from the plan data");
    assert_eq!(run.reports.iter().map(|r| r.progress).sum::<u64>(), 3);
    let metrics = run.reports.iter().flat_map(|r| &r.metrics);
    let rows: u64 = metrics.filter(|metric| metric.id == 1).map(|metric| metric.value).sum();
    assert_eq!(rows, 3, "every evaluator reports its rows at its end");
    pool.release().unwrap();
}

#[test]
fn a_source_emits_every_row_once() {
    let runtime = load("simple", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let call = metadata("integers", &[("count", 10)]);
    let run = run(&pool, &GatedPages::new(0), &call, 3);
    assert_eq!(run.description.columns, ["value"]);
    let batches = outputs(&run.outputs);
    assert!(batches.iter().all(|(name, _)| name == "value"), "{batches:?}");
    let values: Vec<_> = batches.into_iter().flat_map(|(_, values)| values).collect();
    assert_eq!(values, (0..10).map(Some).collect::<Vec<_>>());
    assert_eq!(run.reports.iter().map(|r| r.progress).sum::<u64>(), 10);
    pool.release().unwrap();
}

#[test]
fn a_scalar_function_runs_on_any_number_of_instances() {
    let inputs: [Vec<Vec<i64>>; 1] = [(0..20).map(|batch| vec![batch; 3]).collect()];
    let expected: Vec<_> = (0..20).map(|batch| result(&[2 * batch; 3])).collect();
    for (attached, parallelism) in [(0, 1), (0, 4), (1, 2), (3, 3)] {
        let runtime = load("simple", RuntimeOptions::default());
        let pool = Pool::new(&runtime, attached).unwrap();
        let run = try_run_scalar(&pool, &GatedPages::new(0), &double(0), parallelism, &inputs).unwrap();
        assert_eq!(
            outputs(&run.outputs),
            expected,
            "{parallelism} on {} instances",
            attached + 1
        );
        let tasks = if parallelism == 1 { 0 } else { parallelism };
        assert_eq!(run.tasks, tasks, "with one evaluator, `run` evaluates itself");
        pool.release().unwrap();
    }
}

#[test]
fn a_function_is_only_in_the_interface_of_its_kind() {
    let runtime = load("simple", RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    let (table, scalar) = (
        metadata("integers", &[("count", 1)]),
        metadata("double", &[("drop_rows", 0)]),
    );
    let error = owner
        .call_with_metadata(scalar_function::planner::DESCRIBE, &table)
        .unwrap_err();
    assert!(error.to_string().contains("no scalar function named"), "{error:?}");
    let error = owner
        .call_with_metadata(table_function::planner::DESCRIBE, &scalar)
        .unwrap_err();
    assert!(error.to_string().contains("no table function named"), "{error:?}");
    owner
        .call_with_metadata(table_function::planner::DESCRIBE, &table)
        .unwrap();
    owner
        .call_with_metadata(scalar_function::planner::DESCRIBE, &scalar)
        .unwrap();
}
