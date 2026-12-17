//! Run the same discovery, target matching and execution cases against both guest SDKs.

mod common;

use arrow_array::StringArray;
use arrow_ipc::reader::StreamReader;
use dbdcx_schemas::functions as fb;
use dbdcx_test_core::federation::{JOIN, PUBLIC_PARAMETERS, REMOTE_PARAMETERS, Source, join};
use dbdcx_test_core::functions::{
    Description, QualifiedName,
    Value::{Integer, Text, UnavailableText},
    string_output, text_output,
};
use dbdcx_test_core::scheduler::Options;
use dbdcx_test_native::RuntimeOptions;
use dbdcx_test_native::pool::Pool;

use common::{GatedPages, load};

fn remote(schema: Option<&'static str>, table: Option<&str>) -> Source<'static> {
    Source {
        extension: "federation",
        access: "user",
        function: "remote_query",
        parameters: REMOTE_PARAMETERS,
        arguments: vec![
            Text(table.is_none().then_some("SELECT text FROM customers")),
            Text(Some("mock://warehouse")),
            Text(Some("v_")),
            Text(Some("test-token")),
            Text(schema),
        ],
        table: table.map(|table| QualifiedName {
            table: table.into(),
            ..Default::default()
        }),
    }
}

fn plan(pool: &Pool<'_>, source: &Source<'_>) -> Description {
    pool.plan(&GatedPages::new(0), &source.request().unwrap(), &Options::default())
        .unwrap()
}

fn names(values: &[&str]) -> Option<Vec<String>> {
    Some(values.iter().map(|name| (*name).to_owned()).collect())
}

/// Check positions and NULL availability without printing values.
fn check_row(bytes: &[u8], expected: &[Option<&str>]) {
    let metadata = fb::root_as_metadata(bytes).unwrap();
    let arguments = metadata.arguments().unwrap();
    let mut reader = StreamReader::try_new(metadata.scalar_arguments().unwrap().bytes(), None).unwrap();
    let row = reader.next().unwrap().unwrap();
    assert!(reader.next().is_none());
    assert_eq!((row.num_rows(), row.num_columns(), arguments.len()), (1, 5, 5));
    for (i, value) in expected.iter().enumerate() {
        let scalar = arguments.get(i).data_as_scalar_argument().unwrap();
        assert!(scalar.name().is_none());
        assert!(scalar.constant() && scalar.value_available() && scalar.source() == fb::ArgumentSource::Metadata);
        let field = scalar.field() as usize;
        assert_eq!(field, i);
        let values = row.column(field).as_any().downcast_ref::<StringArray>().unwrap();
        assert!(values.iter().next().unwrap() == *value, "wrong value at slot {i}");
    }
}

#[test]
fn direct_sql_and_query_planning() {
    let runtime = load("federation", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let mut source = remote(Some("sales"), None);
    let bytes = source.request().unwrap();
    let request = fb::root_as_metadata(&bytes).unwrap();
    assert!(request.federation().is_none() && request.result_schema().is_none());
    let run = pool.run(&GatedPages::new(0), &bytes, &Options::default()).unwrap();
    assert_eq!(
        text_output(&run.outputs[0]).unwrap(),
        "sales | v_ | SELECT text FROM customers"
    );
    let query = run.description;
    assert_eq!(query.dialect.as_deref(), Some("postgresql_15"));
    assert_eq!(query.qualified_name, None);
    assert_eq!(query.native_types, [None]);
    assert_eq!(query.target_properties, None);
    let other = remote(Some("inventory"), None);
    assert!(source.target(&query).unwrap() != other.target(&plan(&pool, &other)).unwrap());

    let mut all = query.clone();
    all.target_properties = names(&["schema", "prefix", "token", "connection_url"]);
    assert!(source.target(&query).unwrap() == source.target(&all).unwrap());
    source.arguments[0] = Text(Some("SELECT 'constant' AS text"));
    let independent = plan(&pool, &source);
    assert_eq!(independent.target_properties, names(&["connection_url", "token"]));
    let table = remote(Some("inventory"), Some("orders"));
    assert!(source.target(&independent).unwrap() == table.target(&plan(&pool, &table)).unwrap());
}

#[test]
fn describe_two_sources_then_run_one_query() {
    let runtime = load("federation", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let left = remote(Some("sales"), Some("customers"));
    let mut right = remote(Some("inventory"), Some("orders"));
    let request = left.request().unwrap();
    check_row(
        &request,
        &[
            None,
            Some("mock://warehouse"),
            Some("v_"),
            Some("test-token"),
            Some("sales"),
        ],
    );
    let customers = plan(&pool, &left);
    let mut orders = plan(&pool, &right);
    assert_eq!(
        customers.qualified_name,
        Some(QualifiedName {
            database: None,
            schema: Some("sales".into()),
            table: "v_customers".into(),
        })
    );
    assert_eq!(customers.columns, ["text"]);
    assert_eq!(customers.native_types, [Some("VARCHAR(40)".into())]);
    assert!(customers.plan_data.is_some());
    assert_eq!(customers.target_properties, names(&["connection_url", "token"]));
    orders.target_properties.as_mut().unwrap().reverse();
    let bytes = join((&left, &customers), (&right, &orders)).unwrap().unwrap();
    let metadata = fb::root_as_metadata(&bytes).unwrap();
    assert!(metadata.federation().is_none() && metadata.plan_data().is_none());
    check_row(
        &bytes,
        &[Some(JOIN), Some("mock://warehouse"), None, Some("test-token"), None],
    );
    let execute = |request: &[u8]| {
        pool.run_planned(
            &GatedPages::new(0),
            Description::default(),
            request,
            &Options::default(),
        )
    };
    let run = execute(&bytes).unwrap();
    assert_eq!(run.outputs.len(), 1);
    assert_eq!(string_output(&run.outputs[0]).unwrap(), [Some(JOIN.into())]);
    let wrong = left
        .execution(&customers, JOIN, &["customer_text", "order_text"])
        .unwrap();
    assert!(execute(&wrong).unwrap_err().0.contains("unexpected projection"));
    let empty = left
        .execution(&customers, "SELECT FROM sales.v_customers", &[])
        .unwrap();
    assert!(execute(&empty).unwrap().outputs.is_empty());

    right.arguments[3] = Text(Some("other-token"));
    let other = plan(&pool, &right);
    assert!(join((&left, &customers), (&right, &other)).unwrap().is_none());
}

#[test]
fn empty_selection_still_checks_the_host_boundary() {
    let runtime = load("federation", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let mut source = remote(None, Some("places"));
    source.function = "public_query";
    source.parameters = PUBLIC_PARAMETERS;
    source.arguments = vec![Text(None), Text(None)];
    let public = plan(&pool, &source);
    // parse_description reads the vector directly, so this also tests C++'s encoding of a present empty vector.
    assert_eq!(public.target_properties, Some(vec![]));
    assert_eq!(
        public.qualified_name.as_ref().unwrap().schema.as_deref(),
        Some("public")
    );
    let mut qualified = source.clone();
    qualified.table = Some(QualifiedName {
        database: Some("Catalog".into()),
        schema: Some("Explicit Schema".into()),
        table: "Mixed Case".into(),
    });
    assert_eq!(plan(&pool, &qualified).qualified_name, qualified.table);
    let target = source.target(&public).unwrap();
    let mut other = source.clone();
    other.arguments[1] = Text(Some("other"));
    assert!(target == other.target(&plan(&pool, &other)).unwrap());
    for different in [
        Source {
            access: "other",
            ..other.clone()
        },
        Source {
            extension: "other",
            ..other.clone()
        },
        Source {
            function: "other",
            ..other.clone()
        },
    ] {
        assert!(target != different.target(&public).unwrap());
    }
    let different = Description {
        dialect: Some("unsupported".into()),
        ..public.clone()
    };
    assert!(target != other.target(&different).unwrap());
    assert!(other.execution(&different, "SELECT 1", &[]).is_err());
}

#[test]
fn validate_names_selection_and_typed_identity() {
    let runtime = load("federation", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let mut source = remote(None, Some("customers"));
    source.parameters = &["statement", "connection_url", "prefix", "token", "schema"];
    let mut description = plan(&pool, &source);
    for invalid in [
        names(&["unknown"]),
        names(&["token", "token"]),
        names(&["statement"]),
        names(&["Token"]),
    ] {
        description.target_properties = invalid;
        assert!(source.target(&description).is_err());
    }
    description.target_properties = None;
    let target = source.target(&description).unwrap();
    for value in [Text(Some("")), Integer(None)] {
        let mut other = source.clone();
        other.arguments[4] = value;
        assert!(target != other.target(&description).unwrap());
    }
    let subset = Description {
        target_properties: names(&["token"]),
        ..description.clone()
    };
    assert!(target != source.target(&subset).unwrap());
    for dialect in [None, Some(String::new())] {
        assert!(
            source
                .target(&Description {
                    dialect,
                    ..description.clone()
                })
                .is_err()
        );
    }
    description.qualified_name = None;
    assert!(source.target(&description).is_err());
    description.qualified_name = Some(QualifiedName::default());
    assert!(source.target(&description).is_err());
}

#[test]
fn invalid_arguments_fail_without_disclosing_values() {
    let runtime = load("federation", RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let reject = |source: &Source<'_>| {
        let error = pool
            .plan(&GatedPages::new(0), &source.request().unwrap(), &Options::default())
            .unwrap_err();
        assert!(!error.0.contains("test-token") && !error.0.contains("mock://warehouse"));
    };
    reject(&remote(None, Some("")));
    for position in [0, 3, 4] {
        for value in [UnavailableText, Integer(Some(42)), Integer(None), Text(None)] {
            if position == 4 && value == Text(None) {
                continue;
            }
            let mut source = remote(None, None);
            source.arguments[position] = value;
            reject(&source);
        }
    }
    let mut source = remote(None, None);
    source.arguments.pop();
    reject(&source);
}
