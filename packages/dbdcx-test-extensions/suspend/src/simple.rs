//! Scalar and source functions whose outputs are Arrow streams.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use dbdcx::Error;
use dbdcx::functions::{
    Context, Description, HostContext, LocalStepSetup, Metadata, Morsel, ScalarFunction, SourceFunction, StepOptions,
    Unit,
};

use crate::{fetch_page, setting};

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
    type GlobalState = Self;
    type LocalState = ();

    async fn result_type(_: &Metadata, _: &HostContext) -> Result<DataType, Error> {
        Ok(DataType::Int64)
    }

    async fn prepare_global_state(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self {
            drop_rows: setting(metadata, "drop_rows")? as usize,
        })
    }

    async fn evaluate(global: &Self, _: &mut (), batch: &RecordBatch, _: &HostContext) -> Result<ArrayRef, Error> {
        let values = argument(batch)?;
        let results = values.iter().skip(global.drop_rows).map(|value| value.map(|v| 2 * v));
        Ok(Arc::new(results.collect::<Int64Array>()))
    }
}

/// The length of `http://mock/pages/<argument>`, for at most two batches at the same time.
pub struct PageLength;

impl ScalarFunction for PageLength {
    type GlobalState = ();
    type LocalState = ();

    async fn result_type(_: &Metadata, _: &HostContext) -> Result<DataType, Error> {
        Ok(DataType::Int64)
    }

    fn max_parallelism(_: &Metadata) -> Result<u32, Error> {
        Ok(2)
    }

    async fn evaluate(_: &(), _: &mut (), batch: &RecordBatch, cx: &HostContext) -> Result<ArrayRef, Error> {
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
    type GlobalState = Self;
    /// The number of the next batch
    type LocalState = i64;

    async fn result_type(_: &Metadata, _: &HostContext) -> Result<DataType, Error> {
        Ok(DataType::Int64)
    }

    fn max_parallelism(_: &Metadata) -> Result<u32, Error> {
        Ok(1)
    }

    async fn prepare_global_state(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self {
            first: i64::try_from(setting(metadata, "first")?).map_err(|_| Error::new("first is too large"))?,
        })
    }

    async fn prepare_local_state(global: &Self, _: &LocalStepSetup, _: &HostContext) -> Result<i64, Error> {
        Ok(global.first)
    }

    async fn evaluate(_: &Self, next: &mut i64, batch: &RecordBatch, _: &HostContext) -> Result<ArrayRef, Error> {
        let number = *next;
        *next += 1;
        Ok(Arc::new(Int64Array::from(vec![number; batch.num_rows()])))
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

impl SourceFunction for Integers {
    type GlobalState = Self;
    type LocalState = ();

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::from_schema(&Self::schema())
    }

    async fn prepare_global_state(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self {
            next: AtomicI64::new(0),
            count: i64::try_from(setting(metadata, "count")?).map_err(|_| Error::new("count is too large"))?,
        })
    }

    fn options(global: &Self) -> StepOptions {
        StepOptions::new("integers")
            .unit(Unit::Rows)
            .estimate(global.count as u64)
    }

    async fn work(global: &Self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        let first = global.next.fetch_add(Self::BATCH, Ordering::Relaxed);
        if first >= global.count {
            return Ok(Morsel::Done);
        }
        let values = Int64Array::from_iter_values(first..global.count.min(first + Self::BATCH));
        cx.progress(values.len() as u64);
        let batch = RecordBatch::try_new(Arc::new(Self::schema()), vec![Arc::new(values)])
            .map_err(|e| Error::new(format!("invalid batch: {e}")))?;
        cx.emit_batch(&batch).await?;
        Ok(Morsel::More)
    }
}
