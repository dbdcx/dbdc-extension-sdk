//! Functions that read string arguments.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use dbdcx::Error;
use dbdcx::arrow_buffer::Buffer;
use dbdcx::functions::{
    Description, Function, HostContext, Metadata, RunContext, ScalarFunction, ScalarRunContext, ScalarWork,
    ScalarWorker, TableWork, Worker,
};

/// Emits two rows: its argument and a NULL.
pub struct Echo;

impl Function for Echo {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::from_schema(&Schema::new(vec![Field::new("value", DataType::Utf8, true)]))
    }

    async fn run(metadata: &Metadata, run: &mut RunContext) -> Result<(), Error> {
        let value = metadata.string_argument(0)?;
        run.yield_work(TableWork::new(emit_value).produces_output().constant_state(value))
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
pub struct Affix;

impl ScalarFunction for Affix {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::scalar(DataType::Utf8)
    }

    async fn run(metadata: &Metadata, cx: &mut ScalarRunContext<'_>) -> Result<(), Error> {
        let prefix = metadata.string_argument(1)?;
        let suffix = metadata.optional_string_argument(2)?.unwrap_or_default();
        // The prefix byte length, followed by the prefix and suffix.
        let mut state = (prefix.len() as u64).to_le_bytes().to_vec();
        state.extend_from_slice(prefix.as_bytes());
        state.extend_from_slice(suffix.as_bytes());
        cx.yield_work(ScalarWork::new(affix).constant_state(state)).await?;
        Ok(())
    }
}

async fn affix(state: &Buffer, worker: &mut ScalarWorker<'_>) -> Result<Vec<u8>, Error> {
    let (size, text) = state
        .as_slice()
        .split_first_chunk()
        .ok_or("the affix state has no prefix length")?;
    let size = usize::try_from(u64::from_le_bytes(*size)).map_err(|_| "the prefix is too large")?;
    let (prefix, suffix) = text
        .split_at_checked(size)
        .ok_or("the affix state has a truncated prefix")?;
    let prefix = str::from_utf8(prefix).map_err(|_| "the prefix is not UTF-8")?;
    let suffix = str::from_utf8(suffix).map_err(|_| "the suffix is not UTF-8")?;
    worker
        .map_batches(async |batch, _| {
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
                .map(|text| text.map(|text| format!("{prefix}{text}{suffix}")));
            Ok(Arc::new(affixed.collect::<StringArray>()) as ArrayRef)
        })
        .await?;
    Ok(Vec::new())
}

dbdcx::export! {
    table "echo" => Echo,
    scalar "affix" => Affix,
}
