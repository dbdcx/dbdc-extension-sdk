use dbdcx_driver::{
    Argument, Call, Error, ExecutionEvent, Extension, ExternalSourceFile, Host, HttpRequest, HttpResponse, Kind, Result,
};
use dbdcx_test_core::functions::{batch, int64_output, string_output};
use std::cell::Cell;

fn load(name: &str) -> Extension {
    let path = std::env::var(name).unwrap();
    Extension::load(&std::fs::read(path).unwrap()).unwrap()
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
    assert_eq!(
        string_output(&output.run.outputs[0])?,
        [Some("page 0, page 1, page 2".into())]
    );
    call.function = "infer_schema".into();
    host.0.set(0);
    let output = extension.run(&call, &host)?;
    assert_eq!(output.run.description.columns, ["page 0"]);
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
    assert_eq!(output.run.description.columns, ["heading"]);
    let mut values = vec![];
    for bytes in output.run.outputs {
        values.extend(string_output(&bytes)?);
    }
    values.sort();
    assert_eq!(values, [Some("a.csv: heading\n1".into()), Some("b.csv: two".into())]);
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
    assert_eq!(extension.run(&call, &())?.run.outputs.len(), 3);
    Ok(())
}
