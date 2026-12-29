//! Scalar and source functions whose outputs are Arrow streams.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, ListArray, RecordBatch, StringArray, StructArray};
use arrow_schema::{ArrowError, DataType, Field, Fields, Schema};
use dbdcx::Error;
use dbdcx::arrow_buffer::{Buffer, NullBuffer, OffsetBuffer};
use dbdcx::functions::{
    Description, Function, HostContext, InputDescriptor, Metadata, MetricDescriptor, MetricKind, Reporter, RunContext,
    ScalarFunction, ScalarRunContext, ScalarWork, ScalarWorker, Unit, Work, Worker,
};
use dbdcx_test_extension_common::{fetch_page, from_bytes, number, to_bytes};

fn argument(batch: &RecordBatch) -> Result<&Int64Array, Error> {
    batch
        .columns()
        .first()
        .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
        .ok_or_else(|| Error::new("the argument is no BigInt"))
}

/// Twice the argument, and no result for a negative one, which the SDK must reject.
pub struct Double;

impl ScalarFunction for Double {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::scalar(DataType::Int64)
    }

    async fn run(_: &Metadata, cx: &mut ScalarRunContext<'_>) -> Result<(), Error> {
        cx.yield_work(ScalarWork::map(double_batch)).await?;
        Ok(())
    }
}

async fn double_batch(batch: &RecordBatch, _: &mut Reporter) -> Result<ArrayRef, Error> {
    let values = argument(batch)?.iter().filter(|value| value.is_none_or(|v| v >= 0));
    let results = values.map(|value| value.map(|v| 2 * v));
    Ok(Arc::new(results.collect::<Int64Array>()))
}

/// The length of `http://mock/pages/<argument>`.
pub struct PageLength;

impl ScalarFunction for PageLength {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::scalar(DataType::Int64)
    }

    async fn run(_: &Metadata, cx: &mut ScalarRunContext<'_>) -> Result<(), Error> {
        cx.yield_work(ScalarWork::map(page_lengths)).await?;
        Ok(())
    }
}

async fn page_lengths(batch: &RecordBatch, cx: &mut Reporter) -> Result<ArrayRef, Error> {
    let mut lengths = Vec::with_capacity(batch.num_rows());
    for page in argument(batch)?.values() {
        let page = u32::try_from(*page).map_err(|_| Error::new(format!("there is no page {page}")))?;
        lengths.push(fetch_page(cx, page).await?.len() as i64);
    }
    Ok(Arc::new(Int64Array::from(lengths)))
}

/// The number of the batch, starting from 0, for every row. The function is serial, so one worker counts every batch.
pub struct BatchNumber;

impl ScalarFunction for BatchNumber {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Ok(Description {
            inputs: vec![InputDescriptor::pipelined().serial()],
            ..Description::scalar(DataType::Int64)?
        })
    }

    async fn run(_: &Metadata, cx: &mut ScalarRunContext<'_>) -> Result<(), Error> {
        cx.yield_work(ScalarWork::new(number_batches)).await?;
        Ok(())
    }
}

async fn number_batches(_: &Buffer, worker: &mut ScalarWorker<'_>) -> Result<Vec<u8>, Error> {
    let mut next = 0_i64;
    worker
        .map_batches(async |batch, _| {
            let numbers = Int64Array::from(vec![next; batch.num_rows()]);
            next += 1;
            Ok(Arc::new(numbers) as ArrayRef)
        })
        .await?;
    Ok(Vec::new())
}

/// Metric of number_json: the rows, reported at the end of a worker.
const ROWS: u32 = 1;

/// The argument as JSON, `{"<key>": <argument>}`. The type of the result needs field metadata. Planning chooses the key
/// and leaves it as plan data for `run` to send to the workers.
pub struct NumberJson;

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

    async fn run(metadata: &Metadata, cx: &mut ScalarRunContext<'_>) -> Result<(), Error> {
        let key = metadata.plan_data().ok_or("the plan data is missing")?;
        cx.yield_work(ScalarWork::new(number_json).constant_state(key)).await?;
        Ok(())
    }
}

async fn number_json(state: &Buffer, worker: &mut ScalarWorker<'_>) -> Result<Vec<u8>, Error> {
    let key = String::from_utf8_lossy(state);
    let mut rows = 0;
    worker
        .map_batches(async |batch, cx| {
            let count = batch.num_rows() as u64;
            rows += count;
            cx.progress(count);
            let json = |value| format!(r#"{{"{key}": {value}}}"#);
            let results = argument(batch)?.iter().map(|value| value.map(json));
            Ok(Arc::new(results.collect::<StringArray>()) as ArrayRef)
        })
        .await?;
    worker.add_metric(ROWS, rows);
    Ok(Vec::new())
}

/// The first `count` integers from 0, in batches of 4, each a morsel.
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

    async fn run(metadata: &Metadata, run: &mut RunContext) -> Result<(), Error> {
        let count = number(metadata, 0)?;
        run.estimate(count);
        let ranges = (0..count).step_by(Self::BATCH);
        let ranges = ranges.map(|first| to_bytes([first, count.min(first + Self::BATCH as u64)]));
        run.yield_work(Work::new(emit_integers).produces_output().consumes_morsel_list(ranges))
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
        worker.yield_rows(&batch).await?;
    }
    Ok(Vec::new())
}

/// A row for each integer n from 0: a struct of it, which is NULL for 0, and an array of the structs of those before.
pub struct Structs;

impl Structs {
    fn fields() -> Fields {
        let number = Field::new("number", DataType::Int64, false);
        vec![number, Field::new("name", DataType::Utf8, false)].into()
    }

    fn schema() -> Schema {
        let pair = DataType::Struct(Self::fields());
        let pairs = DataType::List(Arc::new(Field::new("element", pair.clone(), false)));
        Schema::new(vec![Field::new("pair", pair, true), Field::new("pairs", pairs, false)])
    }

    fn pairs(numbers: &[i64], nulls: Option<NullBuffer>) -> Result<StructArray, ArrowError> {
        let names = StringArray::from_iter_values(numbers.iter().map(i64::to_string));
        let numbers = Int64Array::from(numbers.to_vec());
        StructArray::try_new(Self::fields(), vec![Arc::new(numbers), Arc::new(names)], nulls)
    }

    fn rows(count: i64) -> Result<RecordBatch, ArrowError> {
        let numbers: Vec<_> = (0..count).collect();
        let not_zero = NullBuffer::from_iter(numbers.iter().map(|number| *number != 0));
        let before: Vec<_> = numbers.iter().flat_map(|number| 0..*number).collect();
        let pairs = ListArray::try_new(
            Arc::new(Field::new("element", DataType::Struct(Self::fields()), false)),
            OffsetBuffer::from_lengths(numbers.iter().map(|number| *number as usize)),
            Arc::new(Self::pairs(&before, None)?),
            None,
        )?;
        let pair = Self::pairs(&numbers, Some(not_zero))?;
        RecordBatch::try_new(Arc::new(Self::schema()), vec![Arc::new(pair), Arc::new(pairs)])
    }
}

impl Function for Structs {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Description::from_schema(&Self::schema())
    }

    async fn run(metadata: &Metadata, run: &mut RunContext) -> Result<(), Error> {
        let count = to_bytes([number(metadata, 0)?]);
        run.yield_work(Work::new(emit_structs).constant_state(count).produces_output())
            .await?;
        Ok(())
    }
}

async fn emit_structs(count: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    let [count] = from_bytes(count)?;
    let rows = Structs::rows(count as i64).map_err(|e| Error::new(format!("invalid batch: {e}")))?;
    worker.yield_rows(&rows).await?;
    Ok(Vec::new())
}

dbdcx::export! {
    scalar "double" => Double,
    scalar "page_length" => PageLength,
    scalar "batch_number" => BatchNumber,
    scalar "number_json" => NumberJson,
    table "integers" => Integers,
    table "structs" => Structs,
}
