//! External sources (runtime contract, External Sources): reading them while a call is planned and executed.

mod common;

use dbdcx_test_core::functions::{Value, string_output, table_metadata, with_external_sources};
use dbdcx_test_core::scheduler::{Options, Run};
use dbdcx_test_core::{Error, ExternalSourceFile};
use dbdcx_test_native::pool::Pool;
use dbdcx_test_native::{Runtime, RuntimeOptions, Wait};

use common::{GatedPages, load, try_run};

const BINDING: u32 = 7;

/// The metadata of a call with these sources as its first argument, which the runtime can read.
fn call(runtime: &Runtime, name: &str, sources: Option<&[ExternalSourceFile]>, arguments: &[Value<'_>]) -> Vec<u8> {
    let table = runtime.external_sources();
    table.lock().unwrap().bind(BINDING, sources.map(<[_]>::to_vec));
    let metadata = table_metadata(name, arguments).unwrap();
    with_external_sources(&metadata, 0, BINDING, sources).unwrap()
}

/// Runs a call on a new runtime, after which nothing may be left open.
fn run(runtime: &Runtime, metadata: &[u8], parallelism: usize) -> Result<Run, Error> {
    let pool = Pool::new(runtime, 1).unwrap();
    let run = try_run(&pool, &GatedPages::new(0), metadata, parallelism, &[])?;
    assert_eq!(runtime.external_sources().lock().unwrap().live(), 0, "all are dropped");
    Ok(run)
}

fn rows(run: &Run) -> Vec<String> {
    let outputs = run.outputs.iter();
    let mut rows: Vec<_> = outputs.flat_map(|o| string_output(o).unwrap()).flatten().collect();
    rows.sort();
    rows
}

#[test]
fn sources_are_read_as_streams_and_in_ranges() {
    let runtime = load("external_sources", RuntimeOptions::default());
    // Longer than a piece of a stream, and than many reads
    let long: String = (0..50_000).map(|number| format!("{number},")).collect();
    let sources = [
        ExternalSourceFile::new("s3://bucket/a.csv", "header\n1"),
        ExternalSourceFile::new("s3://bucket/b.csv", long.as_str()),
        ExternalSourceFile::sequential("s3://bucket/c.csv.gz", long.as_str()),
        ExternalSourceFile::new("s3://bucket/d.csv", ""),
    ];
    let metadata = call(&runtime, "read_external_sources", Some(&sources), &[]);
    let run = run(&runtime, &metadata, 3).unwrap();
    assert_eq!(run.description.columns, ["header"], "planning read the first source");
    let expected = [
        "s3://bucket/a.csv: header\n1".to_owned(),
        format!("s3://bucket/b.csv: {long}"),
        format!("s3://bucket/c.csv.gz: {long}"),
        "s3://bucket/d.csv: ".to_owned(),
    ];
    assert_eq!(rows(&run), expected);
    assert!(run.external_source_waits > 0, "{}", run.external_source_waits);
    let reads = runtime.external_sources().lock().unwrap().max_reads();
    assert!(reads >= 2, "the function reads ahead");
}

#[test]
fn planning_reads_a_source_without_random_access() {
    let runtime = load("external_sources", RuntimeOptions::default());
    let sources = [ExternalSourceFile::sequential("a.csv", "name\nx")];
    let metadata = call(&runtime, "read_external_sources", Some(&sources), &[]);
    assert_eq!(run(&runtime, &metadata, 1).unwrap().description.columns, ["name"]);
}

fn read_range(source: ExternalSourceFile, access: &str, offset: u64, length: u32) -> Result<String, String> {
    let runtime = load("external_sources", RuntimeOptions::default());
    let arguments = [
        Value::Text(Some(access)),
        Value::Integer(Some(offset as i64)),
        Value::Integer(Some(length.into())),
    ];
    let metadata = call(&runtime, "read_external_range", Some(&[source]), &arguments);
    let run = run(&runtime, &metadata, 1).map_err(|error| error.0)?;
    Ok(rows(&run).concat())
}

#[test]
fn ranges_end_with_the_source() {
    let file = || ExternalSourceFile::new("a", "0123456789");
    assert_eq!(read_range(file(), "random", 2, 3).unwrap(), "234");
    assert_eq!(
        read_range(file(), "random", 8, 8 << 20).unwrap(),
        "89",
        "shorter at the end"
    );
    assert_eq!(read_range(file(), "random", 10, 1).unwrap(), "", "empty at the end");
    assert_eq!(read_range(file(), "stream", 4, 0).unwrap(), "4:456789");
    assert_eq!(
        read_range(file(), "stream", i64::MAX as u64, 0).unwrap(),
        "10:",
        "skipped to the end"
    );
}

#[test]
fn errors_name_the_source() {
    let file = || ExternalSourceFile::new("s3://bucket/a", "0123456789");
    let error = read_range(file(), "random", 11, 1).unwrap_err();
    assert!(error.contains("behind the end of the source s3://bucket/a"), "{error}");
    for length in [0, (8 << 20) + 1] {
        let error = read_range(file(), "random", 0, length).unwrap_err();
        assert!(error.contains("invalid use of the source s3://bucket/a"), "{error}");
    }
    for access in ["random", "stream"] {
        let error = read_range(ExternalSourceFile::missing("s3://bucket/b"), access, 0, 1).unwrap_err();
        // The message of the extension, once
        assert_eq!(error, "the source s3://bucket/b does not exist");
    }
    let error = read_range(ExternalSourceFile::sequential("c", "0"), "random", 0, 1).unwrap_err();
    assert!(error.contains("c has no random access"), "{error}");
}

#[test]
fn a_planned_call_reads_the_sources_of_its_execution() {
    let runtime = load("external_sources", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let (pages, options) = (GatedPages::new(0), Options::default());
    let planned = [ExternalSourceFile::new("a", "header\n1")];
    let metadata = call(&runtime, "read_external_sources", Some(&planned), &[]);
    let description = pool.plan(&pages, &metadata, &options).unwrap();
    let read = || runtime.external_sources().lock().unwrap().bytes_read();
    assert_eq!(read(), 8, "planning read the beginning");
    let changed = [ExternalSourceFile::sequential("a", "other\n23")];
    let metadata = call(&runtime, "read_external_sources", Some(&changed), &[]);
    let run = pool.run_planned(&pages, description, &metadata, &options).unwrap();
    assert_eq!(
        (run.description.columns[0].as_str(), rows(&run)),
        ("header", vec!["a: other\n23".to_owned()])
    );
    assert_eq!(read(), 16);
}

#[test]
fn arguments_are_checked() {
    let runtime = load("external_sources", RuntimeOptions::default());
    let unknown = call(&runtime, "read_external_sources", None, &[]);
    let error = run(&runtime, &unknown, 1).unwrap_err();
    assert!(
        error.0.contains("argument 1 has sources that are not known yet"),
        "{error}"
    );
    let runtime = load("external_sources", RuntimeOptions::default());
    let string = table_metadata("read_external_sources", &[Value::Text(Some("s3://bucket/a"))]).unwrap();
    let error = run(&runtime, &string, 1).unwrap_err();
    assert!(error.0.contains("argument 1 is not an external source"), "{error}");
}

#[test]
fn every_operation_waits_and_is_canceled_with_its_call() {
    // The resources that are open at each wait, in order
    for (access, expected) in [
        // Opening; the read
        ("random", vec![1, 2]),
        // Opening; the skip, and the next piece with it: the host completes what is pending
        ("stream", vec![1, 2]),
    ] {
        for canceled in 0..expected.len() {
            let runtime = load("external_sources", RuntimeOptions::default());
            let sources = [ExternalSourceFile::new("a", "0123456789")];
            let metadata = call(
                &runtime,
                "read_external_range",
                Some(&sources),
                &[
                    Value::Text(Some(access)),
                    Value::Integer(Some(2)),
                    Value::Integer(Some(4)),
                ],
            );
            let table = runtime.external_sources();
            let mut owner = runtime.instance().unwrap();
            let (call, worker, mut status) = runtime.begin_worker(&mut owner, &metadata, vec![]).unwrap();
            for (wait, live) in expected.iter().enumerate().take(canceled + 1) {
                let Some(Wait::ExternalSource) = status.wait() else {
                    panic!("{access}, wait {wait}: {status:?}");
                };
                assert_eq!(table.lock().unwrap().live(), *live, "{access}, wait {wait}");
                // Resumed early, it waits again
                assert_eq!(owner.resume(worker).unwrap(), status);
                if wait < canceled {
                    table.lock().unwrap().complete();
                    status = owner.resume(worker).unwrap();
                }
            }
            owner.drop(worker).unwrap();
            owner.drop(call).unwrap();
            assert_eq!(table.lock().unwrap().live(), 0, "{access}, canceled in wait {canceled}");
        }
    }
}
