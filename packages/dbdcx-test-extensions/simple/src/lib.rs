//! Scalar and source functions whose outputs are Arrow streams.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use dbdcx::Error;
use dbdcx::functions::{
    BoxedWorkStep, Context, Description, Function, HostContext, InputDescriptor, LocalStepSetup, Metadata,
    MetricDescriptor, MetricKind, Morsel, Reporter, ScalarFunction, StepOptions, Unit, WorkStep,
};
use dbdcx_test_extension_common::{fetch_page, setting};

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
    type LocalState = ();

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::scalar(DataType::Int64)
    }

    async fn prepare_executor(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self {
            drop_rows: setting(metadata, "drop_rows")? as usize,
        })
    }

    async fn evaluate(&self, _: &mut (), batch: &RecordBatch, _: &mut Reporter) -> Result<ArrayRef, Error> {
        let values = argument(batch)?;
        let results = values.iter().skip(self.drop_rows).map(|value| value.map(|v| 2 * v));
        Ok(Arc::new(results.collect::<Int64Array>()))
    }
}

/// The length of `http://mock/pages/<argument>`.
pub struct PageLength;

impl ScalarFunction for PageLength {
    type LocalState = ();

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::scalar(DataType::Int64)
    }

    async fn prepare_executor(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self)
    }

    async fn evaluate(&self, _: &mut (), batch: &RecordBatch, cx: &mut Reporter) -> Result<ArrayRef, Error> {
        let mut lengths = Vec::with_capacity(batch.num_rows());
        for page in argument(batch)?.values() {
            let page = u32::try_from(*page).map_err(|_| Error::new(format!("there is no page {page}")))?;
            lengths.push(fetch_page(cx, page).await?.len() as i64);
        }
        Ok(Arc::new(Int64Array::from(lengths)))
    }
}

/// The number of the batch among those of its local, for every row: a local counts in its state, from the setting
/// `first`. The function is serial, so one local counts every batch.
pub struct BatchNumber {
    first: i64,
}

impl ScalarFunction for BatchNumber {
    /// The number of the next batch
    type LocalState = i64;

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Ok(Description {
            inputs: vec![InputDescriptor::pipelined().serial()],
            ..Description::scalar(DataType::Int64)?
        })
    }

    async fn prepare_executor(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self {
            first: i64::try_from(setting(metadata, "first")?).map_err(|_| Error::new("first is too large"))?,
        })
    }

    async fn prepare_local_state(&self, _: &LocalStepSetup, _: &HostContext) -> Result<i64, Error> {
        Ok(self.first)
    }

    async fn evaluate(&self, next: &mut i64, batch: &RecordBatch, _: &mut Reporter) -> Result<ArrayRef, Error> {
        let number = *next;
        *next += 1;
        Ok(Arc::new(Int64Array::from(vec![number; batch.num_rows()])))
    }
}

/// Metric of number_json: the rows, reported when a local leaves.
const ROWS: u32 = 1;

/// The argument as JSON, `{"<key>": <argument>}`. The type of the result needs field metadata. Planning chooses the key
/// and leaves it to the execution as plan data.
pub struct NumberJson {
    key: String,
}

impl ScalarFunction for NumberJson {
    /// The rows of this local
    type LocalState = u64;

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

    async fn prepare_executor(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        let key = metadata.plan_data().ok_or("the plan data is missing")?;
        Ok(Self {
            key: String::from_utf8(key.to_vec()).map_err(|_| Error::new("the plan data is not UTF-8"))?,
        })
    }

    async fn prepare_local_state(&self, _: &LocalStepSetup, _: &HostContext) -> Result<u64, Error> {
        Ok(0)
    }

    async fn evaluate(&self, rows: &mut u64, batch: &RecordBatch, cx: &mut Reporter) -> Result<ArrayRef, Error> {
        *rows += batch.num_rows() as u64;
        cx.progress(batch.num_rows() as u64);
        let json = |value| format!(r#"{{"{}": {value}}}"#, self.key);
        let results = argument(batch)?.iter().map(|value| value.map(json));
        Ok(Arc::new(results.collect::<StringArray>()))
    }

    async fn finish_local_state(&self, rows: &mut u64, cx: &mut Reporter) -> Result<(), Error> {
        cx.add_metric(ROWS, *rows);
        Ok(())
    }
}

/// The integers from 0 in batches of 4. Setting: `count`.
pub struct Integers {
    next: AtomicI64,
    count: i64,
}

impl Integers {
    const BATCH: i64 = 4;

    fn schema() -> Schema {
        Schema::new(vec![Field::new("value", DataType::Int64, false)])
    }
}

impl Function for Integers {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::from_schema(&Self::schema())
    }

    async fn prepare_executor(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self {
            next: AtomicI64::new(0),
            count: i64::try_from(setting(metadata, "count")?).map_err(|_| Error::new("count is too large"))?,
        })
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok(Some(self.boxed()))
    }
}

impl WorkStep for Integers {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        StepOptions::new("integers")
            .unit(Unit::Rows)
            .estimate(self.count as u64)
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        let first = self.next.fetch_add(Self::BATCH, Ordering::Relaxed);
        if first >= self.count {
            return Ok(Morsel::Done);
        }
        let values = Int64Array::from_iter_values(first..self.count.min(first + Self::BATCH));
        cx.progress(values.len() as u64);
        let batch = RecordBatch::try_new(Arc::new(Self::schema()), vec![Arc::new(values)])
            .map_err(|e| Error::new(format!("invalid batch: {e}")))?;
        cx.emit_batch(&batch).await?;
        Ok(Morsel::More)
    }
}

dbdcx::export! {
    scalar "double" => Double,
    scalar "page_length" => PageLength,
    scalar "batch_number" => BatchNumber,
    scalar "number_json" => NumberJson,
    table "integers" => Integers,
}
