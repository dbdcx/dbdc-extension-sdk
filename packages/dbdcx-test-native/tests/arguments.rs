//! Constant arguments (functions contract, Metadata): their values are in the metadata of the call site.

mod common;

use dbdcx_test_core::functions::{Value, string_output, table_metadata};
use dbdcx_test_native::RuntimeOptions;
use dbdcx_test_native::functions::metadata;
use dbdcx_test_native::pool::Pool;

use common::{GatedPages, load, try_run};

/// The output of echo with this metadata.
fn echo(call: &[u8]) -> Result<String, String> {
    let runtime = load("arguments", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let run = try_run(&pool, &GatedPages::new(0), call, 1, &[]).map_err(|e| e.0)?;
    let values = string_output(&run.outputs[0]).unwrap();
    assert_eq!(values.len(), 2);
    assert_eq!(values[1], None);
    Ok(values[0].clone().unwrap())
}

#[test]
fn a_function_reads_a_string_argument() {
    let read = |value: &str| echo(&table_metadata("echo", &[Value::Text(Some(value))]).unwrap()).unwrap();
    assert_eq!(read("eu"), "eu");
    assert_eq!(read(""), "");
    // Longer than the first buffer of the SDK
    let long = "0123456789".repeat(1000);
    assert_eq!(read(&long), long);
}

#[test]
fn string_arguments_are_checked() {
    let error = echo(&table_metadata("echo", &[]).unwrap()).unwrap_err();
    assert!(error.contains("argument 1 is missing"), "{error}");
    let error = echo(&metadata("echo", &[1])).unwrap_err();
    assert!(error.contains("argument 1 must be a string"), "{error}");
}
