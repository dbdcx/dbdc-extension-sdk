//! Scalar and source functions whose outputs are Arrow streams.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use dbdcx::Error;
use dbdcx::arrow_buffer::Buffer;
use dbdcx::functions::{
    Description, Function, HostContext, InputDescriptor, Metadata, MetricDescriptor, MetricKind, Reporter,
    ScalarFunction, Scheduler, Task, Unit, Worker,
};
use dbdcx_test_extension_common::{fetch_page, from_bytes, setting, to_bytes};

fn argument(batch: &RecordBatch) -> Result<&Int64Array, Error> {
    batch
        .columns()
        .first()
        .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
        .ok_or_else(|| Error::new("the argument is no BigInt"))
}

/// Twice the argument. Setting: `drop_rows`, how many results to leave out, which the SDK must reject.
pub struct Double {
    drop_rows: usize,
}

impl ScalarFunction for Double {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::scalar(DataType::Int64)
    }

    async fn prepare_evaluator(metadata: &Metadata, _: &Buffer, _: &HostContext) -> Result<Self, Error> {
        Ok(Self {
            drop_rows: setting(metadata, "drop_rows")? as usize,
        })
    }

    async fn evaluate(&mut self, batch: &RecordBatch, _: &mut Reporter) -> Result<ArrayRef, Error> {
        let values = argument(batch)?;
        let results = values.iter().skip(self.drop_rows).map(|value| value.map(|v| 2 * v));
        Ok(Arc::new(results.collect::<Int64Array>()))
    }
}

/// The length of `http://mock/pages/<argument>`.
pub struct PageLength;

impl ScalarFunction for PageLength {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::scalar(DataType::Int64)
    }

    async fn prepare_evaluator(_: &Metadata, _: &Buffer, _: &HostContext) -> Result<Self, Error> {
        Ok(Self)
    }

    async fn evaluate(&mut self, batch: &RecordBatch, cx: &mut Reporter) -> Result<ArrayRef, Error> {
        let mut lengths = Vec::with_capacity(batch.num_rows());
        for page in argument(batch)?.values() {
            let page = u32::try_from(*page).map_err(|_| Error::new(format!("there is no page {page}")))?;
            lengths.push(fetch_page(cx, page).await?.len() as i64);
        }
        Ok(Arc::new(Int64Array::from(lengths)))
    }
}

/// The number of the batch among those of its evaluator, for every row: an evaluator counts from the setting
/// `first`. The function is serial, so one evaluator counts every batch.
pub struct BatchNumber {
    next: i64,
}

impl ScalarFunction for BatchNumber {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Ok(Description {
            inputs: vec![InputDescriptor::pipelined().serial()],
            ..Description::scalar(DataType::Int64)?
        })
    }

    async fn prepare_evaluator(metadata: &Metadata, _: &Buffer, _: &HostContext) -> Result<Self, Error> {
        Ok(Self {
            next: i64::try_from(setting(metadata, "first")?).map_err(|_| Error::new("first is too large"))?,
        })
    }

    async fn evaluate(&mut self, batch: &RecordBatch, _: &mut Reporter) -> Result<ArrayRef, Error> {
        let number = self.next;
        self.next += 1;
        Ok(Arc::new(Int64Array::from(vec![number; batch.num_rows()])))
    }
}

/// Metric of number_json: the rows, reported at the end of an evaluator.
const ROWS: u32 = 1;

/// The argument as JSON, `{"<key>": <argument>}`. The type of the result needs field metadata. Planning chooses the key
/// and leaves it to the execution as plan data, from which the evaluators get it.
pub struct NumberJson {
    key: String,
    /// The rows of this evaluator
    rows: u64,
}

impl ScalarFunction for NumberJson {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        let json = [("dbdcx:type".to_owned(), "JSON".to_owned())];
        let result = Field::new("result", DataType::Utf8, true).with_metadata(json);
        Ok(Description {
            metrics: vec![MetricDescriptor {
                id: ROWS,
                name: "rows".to_owned(),
                unit: "rows".to_owned(),
                kind: MetricKind::Counter,
            }],
            plan_data: Some(b"number".to_vec()),
            ..Description::from_schema(&Schema::new(vec![result]))?
        })
    }

    async fn prepare_call(metadata: &Metadata, _: &HostContext) -> Result<Vec<u8>, Error> {
        Ok(metadata.plan_data().ok_or("the plan data is missing")?.to_vec())
    }

    async fn prepare_evaluator(_: &Metadata, prepared: &Buffer, _: &HostContext) -> Result<Self, Error> {
        let key = String::from_utf8_lossy(prepared).into_owned();
        Ok(Self { key, rows: 0 })
    }

    async fn evaluate(&mut self, batch: &RecordBatch, cx: &mut Reporter) -> Result<ArrayRef, Error> {
        self.rows += batch.num_rows() as u64;
        cx.progress(batch.num_rows() as u64);
        let json = |value| format!(r#"{{"{}": {value}}}"#, self.key);
        let results = argument(batch)?.iter().map(|value| value.map(json));
        Ok(Arc::new(results.collect::<StringArray>()))
    }

    async fn finish_evaluator(&mut self, cx: &mut Reporter) -> Result<(), Error> {
        cx.add_metric(ROWS, self.rows);
        Ok(())
    }
}

/// The integers from 0 in batches of 4, each a morsel. Setting: `count`.
pub struct Integers;

impl Integers {
    const BATCH: usize = 4;

    fn schema() -> Schema {
        Schema::new(vec![Field::new("value", DataType::Int64, false)])
    }
}

impl Function for Integers {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Ok(Description {
            progress: Unit::Rows,
            ..Description::from_schema(&Self::schema())?
        })
    }

    async fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        let count = setting(metadata, "count")?;
        scheduler.estimate(count);
        let ranges = (0..count).step_by(Self::BATCH);
        let ranges = ranges.map(|first| to_bytes([first, count.min(first + Self::BATCH as u64)]));
        scheduler
            .schedule_task(Task::new(emit_integers).produces_output().consumes_morsel_list(ranges))
            .await?;
        Ok(())
    }
}

async fn emit_integers(_: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    while let Some(range) = worker.next_morsel().await? {
        let [first, end] = from_bytes(&range)?;
        let values = Int64Array::from_iter_values(first as i64..end as i64);
        worker.progress(values.len() as u64);
        let batch = RecordBatch::try_new(Arc::new(Integers::schema()), vec![Arc::new(values)])
            .map_err(|e| Error::new(format!("invalid batch: {e}")))?;
        worker.emit_rows(&batch).await?;
    }
    Ok(Vec::new())
}

dbdcx::export! {
    scalar "double" => Double,
    scalar "page_length" => PageLength,
    scalar "batch_number" => BatchNumber,
    scalar "number_json" => NumberJson,
    table "integers" => Integers,
}
