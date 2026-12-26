//! Describe sources separately, then check what the host sent to the executor.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use dbdcx::Error;
use dbdcx::arrow_array::{RecordBatch, StringArray};
use dbdcx::arrow_buffer::Buffer;
use dbdcx::arrow_ipc::reader::StreamReader;
use dbdcx::functions::{
    Description, FederationDescription, Function, HostContext, Metadata, NATIVE_TYPE, RunContext, TableWork, Worker,
};
use dbdcx_test_extension_common::{emit_state, text_column};

struct RemoteQuery;

fn projection() -> Schema {
    Schema::new(vec![
        Field::new("order_text", DataType::Utf8, false),
        Field::new("customer_text", DataType::Utf8, false),
    ])
}

async fn emit_join(sql: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    let sql = str::from_utf8(sql).map_err(|_| Error::new("invalid SQL"))?;
    let column = |text| Arc::new(StringArray::from(vec![text]));
    let batch = RecordBatch::try_new(Arc::new(projection()), vec![column(sql), column("customer")])
        .map_err(|e| Error::new(e.to_string()))?;
    worker.emit_rows(&batch).await?;
    Ok(Vec::new())
}

impl Function for RemoteQuery {
    async fn describe_call(metadata: &Metadata, _: &HostContext) -> Result<Description, Error> {
        let request = metadata.federation();
        let public = metadata.name() == "public_query";
        // Only this literal query is known to be independent of the source defaults.
        let independent = request.is_some() || metadata.string_argument(0)? == "SELECT 'constant' AS text";
        let schema = metadata
            .optional_string_argument(if public { 1 } else { 4 })?
            .unwrap_or_else(|| "public".into());
        let (prefix, target) = if public {
            (String::new(), vec![])
        } else {
            metadata.string_argument(1)?;
            let prefix = metadata.string_argument(2)?;
            metadata.string_argument(3)?;
            (prefix, vec!["connection_url".into(), "token".into()])
        };

        let (mut result, qualified_name) = if let Some(request) = request {
            let mut name = request.table_name;
            name.schema.get_or_insert(schema);
            name.table.insert_str(0, &prefix);
            let field = Field::new("text", DataType::Utf8, false).with_metadata([(NATIVE_TYPE, "VARCHAR(40)")]);
            let mut result = Description::from_schema(&Schema::new(vec![field]))?;
            result.plan_data = Some(name.table.as_bytes().to_vec());
            (result, Some(name))
        } else {
            (text_column()?, None)
        };
        result.federation = Some(FederationDescription {
            dialect: "postgresql_15".into(),
            qualified_name,
            target_properties: independent.then_some(target),
        });
        Ok(result)
    }

    async fn run(metadata: &Metadata, run: &mut RunContext) -> Result<(), Error> {
        let sql = metadata.string_argument(0)?;
        let public = metadata.name() == "public_query";
        if !public
            && (metadata.string_argument(1)? != "mock://warehouse" || metadata.string_argument(3)? != "test-token")
        {
            return Err(Error::new("unexpected credentials"));
        }
        let work = if let Some(bytes) = metadata.result_schema() {
            if metadata.federation().is_some() || metadata.plan_data().is_some() {
                return Err(Error::new("source data reached execution"));
            }
            let schema = StreamReader::try_new(bytes, None)
                .map_err(|_| Error::new("invalid projection"))?
                .schema();
            if schema.fields().is_empty() {
                return Ok(());
            }
            if *schema != projection() {
                return Err(Error::new("unexpected projection"));
            }
            TableWork::new(emit_join).constant_state(sql)
        } else {
            let schema = metadata
                .optional_string_argument(if public { 1 } else { 4 })?
                .unwrap_or_else(|| "public".into());
            let prefix = if public {
                String::new()
            } else {
                metadata.string_argument(2)?
            };
            TableWork::new(emit_state).constant_state(format!("{schema} | {prefix} | {sql}"))
        };
        run.yield_work(work.produces_output()).await?;
        Ok(())
    }
}

dbdcx::export! {
    table "remote_query" => RemoteQuery,
    table "public_query" => RemoteQuery,
}
