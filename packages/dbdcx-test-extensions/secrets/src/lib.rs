//! A function that reads a field of a secret.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use dbdcx::Error;
use dbdcx::functions::{Context, Description, Function, HostContext, Metadata};

/// Reads the field in its first argument, of the secret of type `credentials` for the URL in its second, and emits two
/// rows: the value and a NULL.
pub struct ReadSecret;

impl Function for ReadSecret {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::from_schema(&Schema::new(vec![Field::new("value", DataType::Utf8, true)]))
    }

    async fn run(metadata: &Metadata, cx: &mut Context) -> Result<(), Error> {
        let (field, url) = (metadata.string_argument(0)?, metadata.string_argument(1)?);
        let binding = metadata.secret("credentials").ok_or("the call has no credentials")?;
        let value = cx.read_secret(binding, &field, &url)?;
        let values = Arc::new(StringArray::from(vec![Some(value), None])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("value", values)]).map_err(|e| Error::new(e.to_string()))?;
        cx.emit_batch(&batch).await
    }
}

dbdcx::export! {
    table "read_secret" => ReadSecret,
}
