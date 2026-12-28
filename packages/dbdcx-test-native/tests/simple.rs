//! Scalar functions (functions contract, Scalar) and a source, with Arrow outputs.

mod common;

use dbdcx_test_core::Create;
use dbdcx_test_core::functions::{Input, display_output, int64_output, string_output};
use dbdcx_test_native::RuntimeOptions;
use dbdcx_test_native::functions::{Kind, metadata};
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

#[test]
fn a_scalar_function_returns_one_value_per_row() {
    let runtime = load("simple", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let inputs = [vec![vec![1, 2, 3], vec![], vec![4]]];
    let run = try_run_scalar(&pool, &GatedPages::new(0), &metadata("double", &[]), 4, &inputs).unwrap();
    assert_eq!(run.description.columns, ["result"]);
    assert_eq!(
        outputs(&run.outputs),
        [result(&[]), result(&[2, 4, 6]), result(&[8])],
        "one output per batch, also for an empty one"
    );
}

#[test]
fn a_scalar_function_must_not_drop_rows() {
    let runtime = load("simple", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    // It leaves out the result of -2
    let inputs = [vec![vec![1, -2, 3]]];
    let error = try_run_scalar(&pool, &GatedPages::new(0), &metadata("double", &[]), 1, &inputs).unwrap_err();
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
}

#[test]
fn a_serial_scalar_function_counts_its_batches() {
    let runtime = load("simple", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let call = metadata("batch_number", &[]);
    // The function is serial, so it has one evaluator, whatever the host could have
    let inputs = [vec![vec![1, 2], vec![3, 4], vec![5, 6]]];
    let run = try_run_scalar(&pool, &GatedPages::new(0), &call, 4, &inputs).unwrap();
    let serial = Input {
        breaking: false,
        serial: true,
    };
    assert_eq!(run.description.inputs, [serial]);
    assert_eq!(
        outputs(&run.outputs),
        [result(&[0, 0]), result(&[1, 1]), result(&[2, 2])],
        "it counts its batches"
    );
    assert_eq!(run.workers, 1);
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
}

#[test]
fn a_source_emits_every_row_once() {
    let runtime = load("simple", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let call = metadata("integers", &[10]);
    let run = run(&pool, &GatedPages::new(0), &call, 3);
    assert_eq!(run.description.columns, ["value"]);
    let batches = outputs(&run.outputs);
    assert!(batches.iter().all(|(name, _)| name == "value"), "{batches:?}");
    let values: Vec<_> = batches.into_iter().flat_map(|(_, values)| values).collect();
    assert_eq!(values, (0..10).map(Some).collect::<Vec<_>>());
    assert_eq!(run.reports.iter().map(|r| r.progress).sum::<u64>(), 10);
}

#[test]
fn a_source_emits_structs_and_arrays_of_them() {
    let runtime = load("simple", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let run = run(&pool, &GatedPages::new(0), &metadata("structs", &[3]), 1);
    assert_eq!(run.description.columns, ["pair", "pairs"]);
    let [output] = run.outputs.as_slice() else {
        panic!("one output: {run:?}");
    };
    let expected = [
        ["", "[]"],
        ["{number: 1, name: 1}", "[{number: 0, name: 0}]"],
        ["{number: 2, name: 2}", "[{number: 0, name: 0}, {number: 1, name: 1}]"],
    ];
    assert_eq!(display_output(output).unwrap(), expected);
}

#[test]
fn a_scalar_function_runs_on_any_number_of_instances() {
    let inputs: [Vec<Vec<i64>>; 1] = [(0..20).map(|batch| vec![batch; 3]).collect()];
    let expected: Vec<_> = (0..20).map(|batch| result(&[2 * batch; 3])).collect();
    for (attached, parallelism) in [(0, 1), (0, 4), (1, 2), (3, 3)] {
        let runtime = load("simple", RuntimeOptions::default());
        let pool = Pool::new(&runtime, attached).unwrap();
        let run = try_run_scalar(
            &pool,
            &GatedPages::new(0),
            &metadata("double", &[]),
            parallelism,
            &inputs,
        )
        .unwrap();
        assert_eq!(
            outputs(&run.outputs),
            expected,
            "{parallelism} on {} instances",
            attached + 1
        );
        assert_eq!(run.work_submissions, 1);
        assert!((1..=parallelism).contains(&run.workers), "{run:?}");
    }
}

#[test]
fn a_function_is_only_in_the_interface_of_its_kind() {
    let runtime = load("simple", RuntimeOptions::default());
    let mut owner = runtime.instance().unwrap();
    let (table, scalar) = (metadata("integers", &[1]), metadata("double", &[]));
    let mut describe = |kind, metadata: &[u8]| {
        let planner = owner.create(Create::Planner(kind, metadata.to_vec())).unwrap();
        owner.start(planner)
    };
    let error = describe(Kind::Scalar, &table).unwrap_err();
    assert!(error.to_string().contains("no scalar function named"), "{error:?}");
    let error = describe(Kind::Table, &scalar).unwrap_err();
    assert!(error.to_string().contains("no table function named"), "{error:?}");
    describe(Kind::Table, &table).unwrap();
    describe(Kind::Scalar, &scalar).unwrap();
}
