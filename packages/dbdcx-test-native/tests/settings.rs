//! Settings (runtime contract, Settings): strings that the host sets, in the metadata of the call site.

mod common;

use dbdcx_test_core::functions::{string_output, table_metadata};
use dbdcx_test_native::RuntimeOptions;
use dbdcx_test_native::pool::Pool;

use common::{GatedPages, load, try_run};

/// The output of read_setting with these arguments and settings.
fn read(arguments: &[&str], settings: &[(&str, &str)]) -> Result<String, String> {
    let runtime = load("settings", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let call = table_metadata("read_setting", arguments, settings).unwrap();
    let run = try_run(&pool, &GatedPages::new(0), &call, 1, &[]).map_err(|e| e.0)?;
    let values = string_output(&run.outputs[0]).unwrap();
    assert_eq!(values.len(), 2);
    assert_eq!(values[1], None);
    Ok(values[0].clone().unwrap())
}

#[test]
fn a_function_reads_its_settings() {
    let settings = [("region", "eu"), ("endpoint", "https://example.com"), ("empty", "")];
    assert_eq!(read(&["region"], &settings).unwrap(), "eu");
    assert_eq!(read(&["endpoint"], &settings).unwrap(), "https://example.com");
    assert_eq!(read(&["empty"], &settings).unwrap(), "");
    // Longer than the first buffer of the SDK
    let long = "0123456789".repeat(1000);
    assert_eq!(read(&["long"], &[("long", &long)]).unwrap(), long);
}

#[test]
fn a_setting_that_the_host_did_not_set_is_missing() {
    let error = read(&["region"], &[("endpoint", "https://example.com")]).unwrap_err();
    assert!(error.contains("the setting region is not set"), "{error}");
    let error = read(&["region"], &[]).unwrap_err();
    assert!(error.contains("the setting region is not set"), "{error}");
}

#[test]
fn string_arguments_are_checked() {
    let error = read(&[], &[("region", "eu")]).unwrap_err();
    assert!(error.contains("argument 1 is missing"), "{error}");
}
