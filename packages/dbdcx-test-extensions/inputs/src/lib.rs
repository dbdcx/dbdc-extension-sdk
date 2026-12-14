//! Table functions with table inputs. Every input has one BigInt column; the outputs are text.

use std::collections::BTreeSet;

use arrow_array::{Int64Array, RecordBatch};
use dbdcx::Error;
use dbdcx::functions::{Context, Description, Function, HostContext, InputDescriptor, Metadata, Shared};
use dbdcx::serde::{Deserialize, Serialize};
use dbdcx_test_extension_common::{fetch_page, no_columns, setting};

/// The values of an input batch.
fn values(batch: &RecordBatch) -> Result<&[i64], Error> {
    let column = batch.columns().first();
    let column = column.and_then(|column| column.as_any().downcast_ref::<Int64Array>());
    Ok(column.ok_or("the input has no BigInt column")?.values())
}

/// What sum_rows adds up, per reader and then in total.
#[derive(Default, Serialize, Deserialize)]
#[serde(crate = "dbdcx::serde")]
struct Totals {
    sum: i64,
    rows: u64,
    batches: u64,
    readers: u64,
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
        let mut totals = Totals::default();
        if setting(metadata, "serial")? == 1 {
            totals = sum_input((), cx).await?;
        } else {
            let readers: Vec<_> = (0..cx.parallelism())
                .map(|_| cx.spawn(sum_input, ()))
                .collect::<Result<_, _>>()?;
            for reader in readers {
                let part = reader.await?;
                totals.sum += part.sum;
                totals.rows += part.rows;
                totals.batches += part.batches;
                totals.readers += part.readers;
            }
        }
        let Totals {
            sum,
            rows,
            batches,
            readers,
        } = totals;
        let output = format!("sum {sum}, {rows} rows, {batches} batches, {readers} readers");
        cx.emit(output.into_bytes()).await
    }
}

async fn sum_input((): (), cx: &mut Context) -> Result<Totals, Error> {
    let mut totals = Totals {
        readers: 1,
        ..Totals::default()
    };
    while let Some(batch) = cx.next_batch(0).await? {
        totals.sum += values(&batch)?.iter().sum::<i64>();
        totals.rows += batch.num_rows() as u64;
        totals.batches += 1;
        cx.progress(batch.num_rows() as u64);
    }
    Ok(totals)
}

/// A build and a probe side: collects the breaking input 1 in tasks, builds the set of its values, shares it, and emits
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
            .map(|_| cx.spawn(collect, 1))
            .collect::<Result<_, _>>()?;
        let mut set = BTreeSet::new();
        for build in builds {
            set.extend(build.await?);
        }
        let set = cx.share(&set)?;
        for _ in 0..cx.parallelism() {
            cx.spawn(probe, set)?;
        }
        Ok(())
    }
}

async fn collect(input: u32, cx: &mut Context) -> Result<Vec<i64>, Error> {
    let mut collected = Vec::new();
    while let Some(batch) = cx.next_batch(input).await? {
        collected.extend(values(&batch)?);
    }
    Ok(collected)
}

async fn probe(set: Shared<BTreeSet<i64>>, cx: &mut Context) -> Result<(), Error> {
    let set = cx.load(set).await?;
    while let Some(batch) = cx.next_batch(0).await? {
        for value in values(&batch)?.iter().filter(|value| set.contains(value)) {
            cx.emit(value.to_string().into_bytes()).await?;
        }
    }
    Ok(())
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
            cx.spawn(fetch_rows, ())?;
        }
        Ok(())
    }
}

async fn fetch_rows((): (), cx: &mut Context) -> Result<(), Error> {
    while let Some(batch) = cx.next_batch(0).await? {
        for value in values(&batch)? {
            let page = u32::try_from(*value).map_err(|_| Error::new(format!("there is no page {value}")))?;
            let page = fetch_page(cx, page).await?;
            cx.emit(format!("{value}: {page}").into_bytes()).await?;
        }
        cx.progress(batch.num_rows() as u64);
    }
    Ok(())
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
