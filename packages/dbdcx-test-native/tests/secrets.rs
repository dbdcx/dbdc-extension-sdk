//! Reading secrets (runtime contract, Secrets), with the string arguments and secret bindings of the metadata.

mod common;

use dbdcx_test_core::functions::{string_output, table_metadata};
use dbdcx_test_native::RuntimeOptions;
use dbdcx_test_native::pool::Pool;

use common::{GatedPages, suspend_runtime, try_run};

const URL: &str = "https://example.com/login";

/// The output of read_secret, for a secret with the fields `user` and `token`.
fn read(arguments: &[&str], secrets: &[(&str, u32)], token: &str) -> Result<String, String> {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let table = runtime.secrets().clone();
    let fields = [("user", "jane"), ("token", token)];
    table.lock().unwrap().bind(3, "https://example.com/", &fields);
    let pool = Pool::new(&runtime, 1).unwrap();
    let call = table_metadata("read_secret", arguments, &[], secrets).unwrap();
    let run = try_run(&pool, &GatedPages::new(0), &call, 1, &[]).map_err(|e| e.0)?;
    pool.release().unwrap();
    let values = string_output(&run.outputs[0]).unwrap();
    assert_eq!(values.len(), 2);
    assert_eq!(values[1], None);
    Ok(values[0].clone().unwrap())
}

#[test]
fn a_function_reads_the_fields_of_a_secret() {
    let secrets = [("other", 2), ("credentials", 3)];
    assert_eq!(read(&["user", URL], &secrets, "t").unwrap(), "jane");
    // Longer than the first buffer of the SDK
    let token = "0123456789".repeat(1000);
    assert_eq!(read(&["token", URL], &secrets, &token).unwrap(), token);
}

#[test]
fn a_secret_is_read_only_in_its_scope() {
    let secrets = [("credentials", 3)];
    let error = read(&["token", "https://example.org/login"], &secrets, "t").unwrap_err();
    assert!(error.contains("cannot be read"), "{error}");
    let error = read(&["password", URL], &secrets, "t").unwrap_err();
    assert!(error.contains("cannot be read"), "{error}");
    let error = read(&["token", URL], &[("other", 3)], "t").unwrap_err();
    assert!(error.contains("no credentials"), "{error}");
}

#[test]
fn string_arguments_are_checked() {
    let error = read(&["token"], &[("credentials", 3)], "t").unwrap_err();
    assert!(error.contains("argument 2 is missing"), "{error}");
}
