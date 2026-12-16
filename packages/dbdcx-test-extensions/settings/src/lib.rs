//! A function that reads a setting.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use dbdcx::Error;
use dbdcx::arrow_buffer::Buffer;
use dbdcx::functions::{Description, Function, HostContext, Metadata, Scheduler, Task, Worker};

/// Reads the setting named in its first argument, and emits two rows: the value and a NULL.
pub struct ReadSetting;

impl Function for ReadSetting {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::from_schema(&Schema::new(vec![Field::new("value", DataType::Utf8, true)]))
    }

    async fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        let name = metadata.string_argument(0)?;
        let value = metadata
            .setting(&name)
            .ok_or_else(|| Error::new(format!("the setting {name} is not set")))?;
        scheduler
            .schedule_task(Task::new(emit_value).produces_output().constant_state(value))
            .await?;
        Ok(())
    }
}

async fn emit_value(value: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    let value = String::from_utf8_lossy(value);
    let values = Arc::new(StringArray::from(vec![Some(&*value), None])) as ArrayRef;
    let batch = RecordBatch::try_from_iter([("value", values)]).map_err(|e| Error::new(e.to_string()))?;
    worker.emit_rows(&batch).await?;
    Ok(Vec::new())
}

dbdcx::export! {
    table "read_setting" => ReadSetting,
}
