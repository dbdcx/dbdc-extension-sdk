//! Functions that read string arguments.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use dbdcx::Error;
use dbdcx::arrow_buffer::Buffer;
use dbdcx::functions::{
    Description, Function, HostContext, Metadata, Reporter, ScalarFunction, Scheduler, Task, Worker,
};

/// Emits two rows: its argument and a NULL.
pub struct Echo;

impl Function for Echo {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::from_schema(&Schema::new(vec![Field::new("value", DataType::Utf8, true)]))
    }

    async fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        let value = metadata.string_argument(0)?;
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

/// The text of each row between a prefix and a suffix, which are constants; a NULL suffix is none.
pub struct Affix {
    prefix: String,
    suffix: String,
}

impl ScalarFunction for Affix {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::scalar(DataType::Utf8)
    }

    async fn prepare_evaluator(metadata: &Metadata, _: &Buffer, _: &HostContext) -> Result<Self, Error> {
        Ok(Self {
            prefix: metadata.string_argument(1)?,
            suffix: metadata.optional_string_argument(2)?.unwrap_or_default(),
        })
    }

    async fn evaluate(&mut self, batch: &RecordBatch, _: &mut Reporter) -> Result<ArrayRef, Error> {
        if batch.num_columns() != 1 {
            return Err(Error::new(format!(
                "the input has {} columns, not 1",
                batch.num_columns()
            )));
        }
        let texts = batch.column(0).as_any().downcast_ref::<StringArray>();
        let texts = texts.ok_or_else(|| Error::new("the text is no string"))?;
        let affixed = texts
            .iter()
            .map(|text| text.map(|text| format!("{}{text}{}", self.prefix, self.suffix)));
        Ok(Arc::new(affixed.collect::<StringArray>()))
    }
}

dbdcx::export! {
    table "echo" => Echo,
    scalar "affix" => Affix,
}
