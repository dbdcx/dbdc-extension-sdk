//! Table functions with table inputs. Every input has one BigInt column; the outputs are text.

use std::collections::BTreeSet;

use arrow_array::{Int64Array, RecordBatch};
use dbdcx::Error;
use dbdcx::functions::{Context, Description, Function, HostContext, InputDescriptor, Metadata};
use dbdcx_test_extension_common::{fetch_page, from_bytes, no_columns, numbers, setting, to_bytes};

/// The values of an input batch.
fn values(batch: &RecordBatch) -> Result<&[i64], Error> {
    let column = batch.columns().first();
    let column = column.and_then(|column| column.as_any().downcast_ref::<Int64Array>());
    Ok(column.ok_or("the input has no BigInt column")?.values())
}

/// Adds up its breaking input, with as many readers as the host wants, and emits
/// `sum <s>, <n> rows, <n> batches, <n> readers`. Settings: `serial`, 1 for one reader; `emit_early`, 1 to emit before the
/// end of the input, which is a mistake.
pub struct SumRows;

impl Function for SumRows {
    async fn describe_call(metadata: &Metadata, _: &HostContext) -> Result<Description, Error> {
        let input = InputDescriptor {
            serial: setting(metadata, "serial")? == 1,
            ..InputDescriptor::breaking()
        };
        Ok(Description {
            inputs: vec![input],
            ..no_columns()?
        })
    }

    async fn run(metadata: &Metadata, cx: &mut Context) -> Result<(), Error> {
        if setting(metadata, "emit_early")? == 1 {
            cx.emit(b"too early".to_vec()).await?;
        }
        // The sum, and the numbers of rows, batches and readers
        let mut totals = [0u64; 4];
        if setting(metadata, "serial")? == 1 {
            totals = from_bytes(&sum_input(&[], cx).await?)?;
        } else {
            let readers: Vec<_> = (0..cx.parallelism())
                .map(|_| cx.spawn(sum_input, &[]))
                .collect::<Result<_, _>>()?;
            for reader in readers {
                let part: [u64; 4] = from_bytes(&reader.await?)?;
                for (total, part) in totals.iter_mut().zip(part) {
                    *total = total.wrapping_add(part);
                }
            }
        }
        let [sum, rows, batches, readers] = totals;
        let sum = sum as i64;
        let output = format!("sum {sum}, {rows} rows, {batches} batches, {readers} readers");
        cx.emit(output.into_bytes()).await
    }
}

/// The totals of one reader. The sum can be negative: it wraps around like that of signed numbers.
async fn sum_input(_: &[u8], cx: &mut Context) -> Result<Vec<u8>, Error> {
    let (mut sum, mut rows, mut batches) = (0i64, 0, 0);
    while let Some(batch) = cx.next_batch(0).await? {
        sum += values(&batch)?.iter().sum::<i64>();
        rows += batch.num_rows() as u64;
        batches += 1;
        cx.progress(batch.num_rows() as u64);
    }
    Ok(to_bytes([sum as u64, rows, batches, 1]))
}

/// A build and a probe side: collects the breaking input 1 in tasks, shares the set of its values, sorted, and emits
/// every value of the pipelined input 0 that is in the set. Setting: `probe_first`, 1 to read input 0 before the end of
/// input 1, which is a mistake.
pub struct EnrichRows;

impl Function for EnrichRows {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Ok(Description {
            inputs: vec![InputDescriptor::pipelined(), InputDescriptor::breaking()],
            ..no_columns()?
        })
    }

    async fn run(metadata: &Metadata, cx: &mut Context) -> Result<(), Error> {
        if setting(metadata, "probe_first")? == 1 {
            cx.next_batch(0).await?;
        }
        let builds: Vec<_> = (0..cx.parallelism())
            .map(|_| cx.spawn(collect, &to_bytes([1])))
            .collect::<Result<_, _>>()?;
        let mut set = BTreeSet::new();
        for build in builds {
            set.extend(numbers(&build.await?)?);
        }
        let set = cx.share(&set.into_iter().flat_map(u64::to_le_bytes).collect::<Vec<_>>())?;
        for _ in 0..cx.parallelism() {
            cx.spawn(probe, &to_bytes([set.into()]))?;
        }
        Ok(())
    }
}

/// The values of an input, as the bits of signed numbers.
async fn collect(input: &[u8], cx: &mut Context) -> Result<Vec<u8>, Error> {
    let [input] = from_bytes(input)?;
    let mut collected = Vec::new();
    while let Some(batch) = cx.next_batch(input as u32).await? {
        collected.extend(values(&batch)?.iter().flat_map(|value| value.to_le_bytes()));
    }
    Ok(collected)
}

/// Searches the shared set in place: it is a sorted array.
async fn probe(set: &[u8], cx: &mut Context) -> Result<Vec<u8>, Error> {
    let [set] = from_bytes(set)?;
    let set = cx.load(set as u32).await?;
    let set = set.typed_data::<u64>();
    while let Some(batch) = cx.next_batch(0).await? {
        for value in values(&batch)? {
            if set.binary_search(&(*value as u64)).is_ok() {
                cx.emit(value.to_string().into_bytes()).await?;
            }
        }
    }
    Ok(Vec::new())
}

/// Pipelined: fetches `http://mock/pages/<value>` for every value and emits `<value>: <body>`.
pub struct FetchRows;

impl Function for FetchRows {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Ok(Description {
            inputs: vec![InputDescriptor::pipelined()],
            ..no_columns()?
        })
    }

    async fn run(_: &Metadata, cx: &mut Context) -> Result<(), Error> {
        for _ in 0..cx.parallelism() {
            cx.spawn(fetch_rows, &[])?;
        }
        Ok(())
    }
}

async fn fetch_rows(_: &[u8], cx: &mut Context) -> Result<Vec<u8>, Error> {
    while let Some(batch) = cx.next_batch(0).await? {
        for value in values(&batch)? {
            let page = u32::try_from(*value).map_err(|_| Error::new(format!("there is no page {value}")))?;
            let page = fetch_page(cx, page).await?;
            cx.emit(format!("{value}: {page}").into_bytes()).await?;
        }
        cx.progress(batch.num_rows() as u64);
    }
    Ok(Vec::new())
}

/// Only for planning: describes a serial breaking input, a serial pipelined input and a parallel pipelined input.
pub struct DescribeInputs;

impl Function for DescribeInputs {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Ok(Description {
            inputs: vec![
                InputDescriptor::breaking().serial(),
                InputDescriptor::pipelined().serial(),
                InputDescriptor::pipelined(),
            ],
            ..no_columns()?
        })
    }

    async fn run(_: &Metadata, _: &mut Context) -> Result<(), Error> {
        Ok(())
    }
}

dbdcx::export! {
    table "sum_rows" => SumRows,
    table "enrich_rows" => EnrichRows,
    table "fetch_rows" => FetchRows,
    table "describe_inputs" => DescribeInputs,
}
