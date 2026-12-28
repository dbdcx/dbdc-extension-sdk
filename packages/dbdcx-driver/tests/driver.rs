use dbdcx_driver::{
    Argument, Backend, Call, Error, ExecutionEvent, Extension, ExternalSourceFile, Host, HttpRequest, HttpResponse,
    Kind, Result,
};
use dbdcx_test_core::functions::{batch, int64_output, string_output};
use std::cell::Cell;

fn load(name: &str) -> Extension {
    let path = std::env::var(name).unwrap();
    let extension = Extension::load_file(path).unwrap();
    assert_eq!(
        std::mem::discriminant(extension.backend()),
        std::mem::discriminant(&Backend::from_env().unwrap())
    );
    extension
}

// These tests need in-process callbacks or the original guest emissions.
fn wasmtime(name: &str) -> Extension {
    let bytes = std::fs::read(std::env::var(name).unwrap()).unwrap();
    Extension::load_with_backend(&bytes, Backend::Wasmtime).unwrap()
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
            ExternalSourceFile::new("b.csv", "two"),
        ])
    }
}

#[test]
fn planner_executor_and_workers_use_the_supplied_host() -> Result<()> {
    let extension = wasmtime("LIFECYCLE");
    let mut call = Call::new(Kind::Table, "fetch_around_work");
    let err = extension.run(&call, &()).unwrap_err();
    assert!(err.0.contains("unhandled HTTP"), "{err}");
    let host = Mock(Cell::new(0));
    let output = extension.run(&call, &host)?;
    assert_eq!(host.0.get(), 3);
    assert_eq!(output.live_http_requests, 0);
    assert_eq!(
        string_output(&output.outputs()[0])?,
        [Some("page 0, page 1, page 2".into())]
    );
    call.function = "infer_schema".into();
    host.0.set(0);
    let output = extension.run(&call, &host)?;
    assert_eq!(output.columns(), ["page 0"]);
    assert_eq!(string_output(&output.outputs()[0])?, [Some("planned page 0".into())]);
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
    for bytes in output.outputs() {
        values.extend(string_output(bytes)?);
    }
    // Hyper exposes the absolute path of each staged file.
    for value in values.iter_mut().flatten() {
        *value = value.rsplit('/').next().unwrap().to_owned();
    }
    values.sort();
    assert_eq!(values, [Some("a.csv: heading\n1".into()), Some("b.csv: two".into())]);
    Ok(())
}

#[test]
fn changed_files_keep_the_plan_and_refresh_the_source_metadata() -> Result<()> {
    let mut session = wasmtime("SOURCES").session(1)?;
    let mut call = Call::new(Kind::Table, "read_external_sources");
    call.parallelism = 4;
    call.arguments.push(Argument::ChangingFiles {
        planned: vec![ExternalSourceFile::new("before.csv", "heading")],
        executed: vec![ExternalSourceFile::new("after.csv", "new content")],
    });
    let output = session.run(&call, &())?;
    assert_eq!(output.columns(), ["heading"]);
    assert_eq!(
        string_output(&output.outputs()[0])?,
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

// The Arrow type of JSON is that of text, so the host needs the type in the metadata of the field.
#[test]
fn a_scalar_function_returns_json() -> Result<()> {
    let extension = load("SIMPLE");
    let mut call = Call::new(Kind::Scalar, "number_json");
    call.arguments.push(Argument::Input(batch(&[3, 11])?));
    let result = extension.run(&call, &())?;
    let expected = [3, 11].map(|number| Some(format!(r#"{{"number": {number}}}"#)));
    assert_eq!(string_output(&result.outputs()[0])?, expected);
    // What the extension emitted, which Hyper converts
    let emitted = wasmtime("SIMPLE").run(&call, &())?.batches()?;
    let field = emitted[0].schema().field(0).clone();
    assert_eq!(field.metadata().get("dbdcx:type").map(String::as_str), Some("JSON"));
    Ok(())
}

#[test]
fn scalar_input_and_early_stop() -> Result<()> {
    let extension = load("SIMPLE");
    let mut call = Call::new(Kind::Scalar, "double");
    call.arguments.push(Argument::Input(batch(&[3, 11])?));
    let result = extension.run(&call, &())?;
    assert_eq!(int64_output(&result.outputs()[0])?.1, [Some(6), Some(22)]);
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
    call.arguments.push(Argument::Integer(10));
    assert_eq!(extension.run(&call, &Stop).unwrap_err().0, "stop");
    let output = extension.run(&call, &())?;
    assert_eq!(output.row_count()?, 10);
    let mut values = Vec::new();
    for bytes in output.outputs() {
        values.extend(int64_output(bytes)?.1);
    }
    values.sort();
    assert_eq!(values, (0..10).map(Some).collect::<Vec<_>>());
    Ok(())
}

#[test]
fn wasmtime_preserves_guest_emissions() -> Result<()> {
    let mut call = Call::new(Kind::Table, "integers");
    call.arguments.push(Argument::Integer(10));
    let output = wasmtime("SIMPLE").run(&call, &())?;
    assert_eq!(output.outputs().len(), 3);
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
        Argument::Integer(1),
        Argument::Integer(2),
    ];
    let output = session.run(&call, &())?;
    assert_eq!(string_output(&output.outputs()[0])?, [Some("bc".into())]);
    for values in [vec![], vec![1, 2]] {
        call.arguments[1] = Argument::Constant(Arc::new(Int32Array::from(values)));
        let error = session.run(&call, &()).unwrap_err();
        assert!(error.0.contains("exactly one value"), "{error}");
    }
    // A reused browser must see this call's bytes even when the file name is unchanged.
    call.arguments[0] = Argument::Files(vec![ExternalSourceFile::new("part.txt", "aXYde")]);
    call.arguments[1] = Argument::Text("random".into());
    let output = session.run(&call, &())?;
    assert_eq!(string_output(&output.outputs()[0])?, [Some("XY".into())]);
    if matches!(extension.backend(), Backend::Wasmtime) {
        assert_eq!(output.source_bytes_read, 2);
    }
    Ok(())
}

#[test]
fn scalar_calls_get_constants_after_their_columns_and_null_for_those_left_out() -> Result<()> {
    use arrow_array::{ArrayRef, RecordBatch, StringArray};
    use dbdcx_test_core::functions::stream;
    use std::sync::Arc;

    let extension = load("ARGUMENTS");
    let texts = Arc::new(StringArray::from(vec![Some("a"), None, Some("b")])) as ArrayRef;
    let batch = RecordBatch::try_from_iter([("text", texts)]).map_err(Error::other)?;
    let input = stream(&batch.schema(), Some(&batch))?;
    let call = |constants: Vec<Argument>| {
        let mut call = Call::new(Kind::Scalar, "affix");
        call.arguments.push(Argument::Input(input.clone()));
        call.arguments.extend(constants);
        extension.run(&call, &())
    };
    let both = call(vec![Argument::Text("«".into()), Argument::Text("»".into())])?;
    assert_eq!(
        string_output(&both.outputs()[0])?,
        [Some("«a»".into()), None, Some("«b»".into())]
    );
    let prefix = call(vec![Argument::Text("<".into())])?;
    assert_eq!(
        string_output(&prefix.outputs()[0])?,
        [Some("<a".into()), None, Some("<b".into())]
    );
    let error = call(vec![Argument::Text("<".into()), Argument::Integer(1)]).unwrap_err();
    assert_eq!(error.0, "argument 3 of affix, suffix, is Int64 and not Utf8");
    Ok(())
}

#[test]
fn table_input_and_empty_result() -> Result<()> {
    let mut call = Call::new(Kind::Table, "sum_rows");
    call.arguments = vec![
        Argument::Integer(1),
        Argument::Integer(0),
        Argument::Input(batch(&[5, 6, 9])?),
    ];
    let output = load("INPUTS").run(&call, &())?;
    assert_eq!(
        string_output(&output.outputs()[0])?,
        [Some("sum 20, 3 rows, 1 batches".into())]
    );

    let mut call = Call::new(Kind::Table, "integers");
    call.arguments.push(Argument::Integer(0));
    let output = load("SIMPLE").run(&call, &())?;
    assert_eq!(output.row_count()?, 0);
    assert_eq!(output.schema().field(0).name(), "value");
    assert_eq!(output.columns(), ["value"]);
    Ok(())
}

#[test]
fn quoted_text_and_null_round_trip() -> Result<()> {
    let mut call = Call::new(Kind::Table, "echo");
    let value = "O'Brien: '); SELECT 42; --";
    call.arguments.push(Argument::Text(value.into()));
    let output = load("ARGUMENTS").run(&call, &())?;
    assert_eq!(output.columns(), ["value"]);
    assert_eq!(string_output(&output.outputs()[0])?, [Some(value.into()), None]);
    Ok(())
}

#[test]
fn only_the_execution_gets_the_projection() -> Result<()> {
    let extension = load("LIFECYCLE");
    for (projection, expected) in [(None, "all"), (Some(vec![2, 0]), "2 0"), (Some(vec![]), "")] {
        let mut call = Call::new(Kind::Table, "projection");
        call.projection = projection;
        let output = extension.run(&call, &())?;
        assert_eq!(string_output(&output.outputs()[0])?, [Some(expected.into())]);
    }
    Ok(())
}
