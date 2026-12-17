use dbdcx_driver::{
    Argument, Call, Error, ExecutionEvent, Extension, ExternalSourceFile, Host, HttpRequest, HttpResponse, Kind, Result,
};
use dbdcx_test_core::functions::{batch, int64_output, string_output};
use std::cell::Cell;

fn load(name: &str) -> Extension {
    let path = std::env::var(name).unwrap();
    Extension::load_file(path).unwrap()
}

struct Mock(Cell<usize>);

impl Host for Mock {
    fn http(&self, request: HttpRequest) -> Result<HttpResponse> {
        let index = self.0.get();
        assert_eq!(request.url, format!("http://mock/pages/{index}"));
        self.0.set(index + 1);
        Ok(HttpResponse {
            status: 200,
            body: format!("page {index}").into_bytes(),
            ..Default::default()
        })
    }

    fn sources(&self, name: &str) -> Result<Vec<ExternalSourceFile>> {
        assert_eq!(name, "files");
        Ok(vec![
            ExternalSourceFile::new("a.csv", "heading\n1"),
            ExternalSourceFile::sequential("b.csv", "two"),
        ])
    }
}

#[test]
fn planner_executor_and_workers_use_the_supplied_host() -> Result<()> {
    let extension = load("LIFECYCLE");
    let mut call = Call::new(Kind::Table, "fetch_around_task");
    let err = extension.run(&call, &()).unwrap_err();
    assert!(err.0.contains("unhandled HTTP"), "{err}");
    let host = Mock(Cell::new(0));
    let output = extension.run(&call, &host)?;
    assert_eq!(host.0.get(), 3);
    assert_eq!(output.run.tasks, 2);
    assert_eq!(output.live_http_requests, 0);
    assert_eq!(
        string_output(&output.run.outputs[0])?,
        [Some("page 0, page 1, page 2".into())]
    );
    call.function = "infer_schema".into();
    host.0.set(0);
    let output = extension.run(&call, &host)?;
    assert_eq!(output.columns(), ["page 0"]);
    assert_eq!(string_output(&output.run.outputs[0])?, [Some("planned page 0".into())]);
    Ok(())
}

#[test]
fn source_set_is_visible_to_planner_and_workers() -> Result<()> {
    let extension = load("SOURCES");
    let mut call = Call::new(Kind::Table, "read_external_sources");
    call.parallelism = 2;
    call.arguments.push(Argument::Sources("files".into()));
    let output = extension.run(&call, &Mock(Cell::new(0)))?;
    assert_eq!(output.columns(), ["heading"]);
    let mut values = vec![];
    for bytes in output.run.outputs {
        values.extend(string_output(&bytes)?);
    }
    values.sort();
    assert_eq!(values, [Some("a.csv: heading\n1".into()), Some("b.csv: two".into())]);
    Ok(())
}

#[test]
fn changed_files_keep_the_plan_and_refresh_the_source_metadata() -> Result<()> {
    let mut session = load("SOURCES").session(1)?;
    let mut call = Call::new(Kind::Table, "read_external_sources");
    call.parallelism = 4;
    call.arguments.push(Argument::ChangingFiles {
        planned: vec![ExternalSourceFile::new("before.csv", "heading")],
        executed: vec![ExternalSourceFile::new("after.csv", "new content")],
    });
    let output = session.run(&call, &())?;
    assert_eq!(output.columns(), ["heading"]);
    assert_eq!(
        string_output(&output.run.outputs[0])?,
        [Some("after.csv: new content".into())]
    );
    assert_eq!(output.one_batch()?.schema().field(0).name(), "heading");
    // Planning reads the header. Each random-access file is then read by stream and by range.
    assert_eq!(output.source_bytes_read, 7 + 2 * 11);
    assert_eq!(output.live_external_sources, 0);

    call.arguments = vec![Argument::Files(vec![ExternalSourceFile::sequential("same.csv", "abc")])];
    let output = session.run(&call, &())?;
    assert_eq!(output.source_bytes_read, 6);
    assert_eq!(output.progress(), 1);
    assert_eq!(output.live_external_sources, 0);
    assert_eq!(output.columns(), ["abc"]);
    Ok(())
}

#[test]
fn scalar_input_and_early_stop() -> Result<()> {
    let extension = load("SIMPLE");
    let mut call = Call::new(Kind::Scalar, "double");
    call.settings.insert("drop_rows".into(), "0".into());
    call.arguments.push(Argument::Input(batch(&[3, 11])?));
    let result = extension.run(&call, &())?;
    assert_eq!(int64_output(&result.run.outputs[0])?.1, [Some(6), Some(22)]);
    struct Stop;
    impl Host for Stop {
        fn event(&self, event: ExecutionEvent<'_>) -> Result<()> {
            if matches!(event, ExecutionEvent::Output(..)) {
                return Err(Error::new("stop"));
            }
            Ok(())
        }
    }
    let mut call = Call::new(Kind::Table, "integers");
    call.settings.insert("count".into(), "10".into());
    assert_eq!(extension.run(&call, &Stop).unwrap_err().0, "stop");
    let output = extension.run(&call, &())?;
    assert_eq!(output.run.outputs.len(), 3);
    assert_eq!(output.row_count()?, 10);
    assert_eq!(
        output
            .batches()?
            .iter()
            .map(|batch| batch.num_rows())
            .collect::<Vec<_>>(),
        [4, 4, 2]
    );
    assert!(output.one_batch().is_err());
    Ok(())
}

#[test]
fn arrow_constants_must_have_one_value_and_a_failed_session_can_retry() -> Result<()> {
    use arrow_array::{Int32Array, StringArray};
    use std::sync::Arc;

    let extension = load("SOURCES");
    assert!(extension.session(0).is_err());
    let mut session = extension.session(1)?;
    let mut call = Call::new(Kind::Table, "read_external_range");
    call.arguments = vec![
        Argument::Files(vec![ExternalSourceFile::new("part.txt", "abcde")]),
        Argument::Constant(Arc::new(StringArray::from(vec!["random"]))),
        Argument::Text("1".into()),
        Argument::Text("2".into()),
    ];
    let output = session.run(&call, &())?;
    assert_eq!(string_output(&output.run.outputs[0])?, [Some("bc".into())]);
    for values in [vec![], vec![1, 2]] {
        call.arguments[1] = Argument::Constant(Arc::new(Int32Array::from(values)));
        let error = session.run(&call, &()).unwrap_err();
        assert!(error.0.contains("exactly one value"), "{error}");
    }
    call.arguments[1] = Argument::Text("random".into());
    let output = session.run(&call, &())?;
    assert_eq!(output.source_bytes_read, 2);
    Ok(())
}
