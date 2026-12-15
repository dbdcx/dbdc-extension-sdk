//! Table inputs (functions contract, Inputs): breaking and pipelined inputs, their order, serial and parallel readers, and
//! waits while an input is read.

mod common;

use dbdcx_test_core::functions::{Input, parse_description};
use dbdcx_test_native::functions::metadata;
use dbdcx_test_native::functions::table_function::planner;
use dbdcx_test_native::pool::Pool;
use dbdcx_test_native::{RuntimeOptions, Status};

use common::{GatedPages, load, sorted, try_run};

fn sum_rows(serial: i64, emit_early: i64) -> Vec<u8> {
    metadata("sum_rows", &[("serial", serial), ("emit_early", emit_early)])
}

#[test]
fn a_breaking_input_is_read_to_its_end_before_the_output() {
    let inputs = [vec![vec![1, 2], vec![3], vec![4, 5, 6], vec![7]]];
    for attached in [0, 2] {
        let runtime = load("inputs", RuntimeOptions::default());
        let pool = Pool::new(&runtime, attached).unwrap();
        // (whether the input is serial, the most readers if the host wants 4)
        for (serial, readers) in [(0, 4), (1, 1)] {
            let run = try_run(&pool, &GatedPages::new(0), &sum_rows(serial, 0), 4, &inputs).unwrap();
            assert_eq!(sorted(&run), ["sum 28, 7 rows, 4 batches"]);
            assert_eq!(run.reports.iter().map(|r| r.progress).sum::<u64>(), 7);
            // One more emits
            assert!((2..=readers + 1).contains(&run.workers), "{run:?}");
        }
        pool.release().unwrap();
    }
}

#[test]
fn an_empty_input_has_an_end() {
    let runtime = load("inputs", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let run = try_run(&pool, &GatedPages::new(0), &sum_rows(0, 0), 2, &[vec![]]).unwrap();
    assert_eq!(sorted(&run), ["sum 0, 0 rows, 0 batches"]);
    pool.release().unwrap();
}

#[test]
fn the_host_refuses_mistakes() {
    let runtime = load("inputs", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 0).unwrap();
    let pages = GatedPages::new(0);
    let error = try_run(&pool, &pages, &sum_rows(0, 1), 1, &[vec![vec![1]]]).unwrap_err();
    assert!(
        error
            .0
            .contains("must not produce output before the end of its breaking input 0"),
        "{error:?}"
    );

    let runtime = load("inputs", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 0).unwrap();
    let call = metadata("enrich_rows", &[("probe_first", 1)]);
    let error = try_run(&pool, &pages, &call, 1, &[vec![vec![1]], vec![vec![1]]]).unwrap_err();
    assert!(
        error
            .0
            .contains("must not read a pipelined input before the end of its breaking input 1"),
        "{error:?}"
    );
}

#[test]
fn a_call_needs_an_input_per_descriptor() {
    let runtime = load("inputs", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let error = try_run(&pool, &GatedPages::new(0), &sum_rows(0, 0), 1, &[]).unwrap_err();
    assert!(error.0.contains("0 table inputs, its description 1"), "{error:?}");
    pool.release().unwrap();
}

#[test]
fn the_probe_side_reads_what_the_build_side_collected() {
    for attached in [0, 1, 3] {
        let runtime = load("inputs", RuntimeOptions::default());
        let pool = Pool::new(&runtime, attached).unwrap();
        let probe = vec![vec![1, 2, 3], vec![4, 5], vec![6, 7, 8]];
        let build = vec![vec![2, 4], vec![6, 9]];
        let call = metadata("enrich_rows", &[("probe_first", 0)]);
        let run = try_run(&pool, &GatedPages::new(0), &call, 4, &[probe, build]).unwrap();
        assert_eq!(sorted(&run), ["2", "4", "6"]);
        pool.release().unwrap();
    }
}

#[test]
fn readers_wait_on_http_while_they_have_a_batch() {
    const READERS: usize = 4;
    let runtime = load("inputs", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let pages = GatedPages::new(READERS);
    let input: Vec<Vec<i64>> = (0..6).map(|i| vec![2 * i, 2 * i + 1]).collect();
    let run = try_run(&pool, &pages, &metadata("fetch_rows", &[]), READERS, &[input]).unwrap();
    let mut expected: Vec<String> = (0..12).map(|value| format!("{value}: page {value}")).collect();
    expected.sort();
    assert_eq!(sorted(&run), expected, "every row kept its value while it waited");
    assert!(
        pages.opened(),
        "{READERS} batches waited at once, on 2 instances: {run:?}"
    );
    assert_eq!(run.reports.iter().map(|r| r.progress).sum::<u64>(), 12);
    assert_eq!(runtime.http().lock().unwrap().live(), 0, "every request was dropped");
    pool.release().unwrap();
}

#[test]
fn a_description_says_which_inputs_are_serial() {
    let runtime = load("inputs", RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    let (planner, status) = owner
        .call_with_metadata(planner::DESCRIBE, &metadata("describe_inputs", &[]))
        .unwrap();
    owner.drop(planner).unwrap();
    let Status::Done(Some(description)) = status else {
        panic!("expected a description: {status:?}");
    };
    let input = |breaking, serial| Input { breaking, serial };
    assert_eq!(
        parse_description(&description).unwrap().inputs,
        [input(true, true), input(false, true), input(false, false)]
    );
}
