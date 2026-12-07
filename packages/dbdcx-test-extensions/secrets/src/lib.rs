//! A function that reads a field of a secret.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use dbdcx::Error;
use dbdcx::functions::{
    BoxedWorkStep, Context, Description, Function, HostContext, Metadata, Morsel, StepOptions, WorkStep,
};

/// Reads the field in its first argument, of the secret of type `credentials` for the URL in its second, and emits two
/// rows: the value and a NULL.
pub struct ReadSecret {
    value: String,
    claimed: AtomicBool,
}

impl Function for ReadSecret {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::from_schema(&Schema::new(vec![Field::new("value", DataType::Utf8, true)]))
    }

    async fn prepare_executor(metadata: &Metadata, cx: &HostContext) -> Result<Self, Error> {
        let (field, url) = (metadata.string_argument(0)?, metadata.string_argument(1)?);
        let binding = metadata.secret("credentials").ok_or("the call has no credentials")?;
        Ok(Self {
            value: cx.read_secret(binding, &field, &url)?,
            claimed: AtomicBool::new(false),
        })
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok(Some(self.boxed()))
    }
}

impl WorkStep for ReadSecret {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        StepOptions::new("read secret")
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if self.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        let values = Arc::new(StringArray::from(vec![Some(self.value.as_str()), None])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("value", values)]).map_err(|e| Error::new(e.to_string()))?;
        cx.emit_batch(&batch).await?;
        Ok(Morsel::More)
    }
}

dbdcx::export! {
    table "read_secret" => ReadSecret,
}
