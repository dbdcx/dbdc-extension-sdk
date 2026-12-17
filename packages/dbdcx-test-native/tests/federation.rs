//! One named table function for direct SQL, table discovery and execution of a combined query.

mod common;

use dbdcx_test_core::functions::{
    Description, QualifiedName, table_metadata, table_request, text_output, with_text_result,
};
use dbdcx_test_core::scheduler::Options;
use dbdcx_test_native::RuntimeOptions;
use dbdcx_test_native::pool::Pool;

use common::{GatedPages, load};

const SETTINGS: &[(&str, &str)] = &[("database", "sales")];

#[test]
fn direct_sql() {
    let runtime = load("federation", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let call = table_metadata("remote_query", &["SELECT text FROM customers"], SETTINGS).unwrap();
    let run = pool.run(&GatedPages::new(0), &call, &Options::default()).unwrap();
    assert_eq!(
        text_output(&run.outputs[0]).unwrap(),
        "sales | SELECT text FROM customers | 0"
    );
}

#[test]
fn describe_two_sources_then_run_one_query() {
    let runtime = load("federation", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let pages = GatedPages::new(0);
    let options = Options::default();
    let request = table_request("remote_query", None, Some("public"), "customers", SETTINGS);
    let table = pool.plan(&pages, &request, &options).unwrap();
    assert_eq!(table.dialect.as_deref(), Some("postgresql_15"));
    assert_eq!(
        table.qualified_name,
        Some(QualifiedName {
            database: Some("sales".into()),
            schema: Some("public".into()),
            table: "customers".into(),
        })
    );
    assert_eq!(table.columns, ["text"]);
    assert_eq!(table.native_types, [Some("VARCHAR(40)".into())]);
    assert!(table.inputs.is_empty() && table.plan_data.is_none());

    let sql = table_metadata("remote_query", &["SELECT text FROM orders"], SETTINGS).unwrap();
    let query = pool.plan(&pages, &sql, &options).unwrap();
    assert_eq!(query.dialect, table.dialect);
    assert_eq!(query.qualified_name, None);
    assert_eq!(query.native_types, [None]);
    assert!(query.inputs.is_empty() && query.plan_data.is_none());

    // The host supplies fresh SQL and the final schema, with no plan data from either source.
    let joined = "SELECT c.text FROM public.customers c JOIN (SELECT text FROM orders) o USING (text)";
    let call = table_metadata("remote_query", &[joined], SETTINGS).unwrap();
    let (call, size) = with_text_result(&call).unwrap();
    let run = pool
        .run_planned(&pages, Description::default(), &call, &options)
        .unwrap();
    assert_eq!(run.outputs.len(), 1);
    assert_eq!(
        text_output(&run.outputs[0]).unwrap(),
        format!("sales | {joined} | {size}")
    );
}

#[test]
fn a_table_requires_a_name() {
    let runtime = load("federation", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let request = table_request("remote_query", None, None, "", SETTINGS);
    let error = pool
        .plan(&GatedPages::new(0), &request, &Options::default())
        .unwrap_err();
    assert!(error.0.contains("missing federation table name"), "{error}");
}
