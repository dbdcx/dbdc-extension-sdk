//! Describe a table or query. Echo the execution request so the host can check what arrived.

use arrow_schema::{DataType, Field, Schema};
use dbdcx::Error;
use dbdcx::functions::{
    Description, FederationDescription, Function, HostContext, Metadata, NATIVE_TYPE, Scheduler, Task,
};
use dbdcx_test_extension_common::{emit_state, text_column};

struct RemoteQuery;

impl Function for RemoteQuery {
    async fn describe_call(metadata: &Metadata, _: &HostContext) -> Result<Description, Error> {
        let (mut result, qualified_name) = if let Some(request) = metadata.federation() {
            let mut name = request.table_name;
            if name.database.is_none() {
                name.database = metadata.setting("database").map(str::to_owned);
            }
            let field = Field::new("text", DataType::Utf8, false).with_metadata([(NATIVE_TYPE, "VARCHAR(40)")]);
            (Description::from_schema(&Schema::new(vec![field]))?, Some(name))
        } else {
            if metadata.string_argument(0)?.is_empty() {
                return Err(Error::new("missing SQL"));
            }
            (text_column()?, None)
        };
        result.federation = Some(FederationDescription {
            dialect: "postgresql_15".into(),
            qualified_name,
        });
        Ok(result)
    }

    async fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        let sql = metadata.string_argument(0)?;
        let database = metadata.setting("database").unwrap_or_default();
        let size = metadata.result_schema().map_or(0, <[u8]>::len);
        let text = format!("{database} | {sql} | {size}");
        scheduler
            .schedule_task(Task::new(emit_state).produces_output().constant_state(text))
            .await?;
        Ok(())
    }
}

dbdcx::export! {
    table "remote_query" => RemoteQuery,
}
