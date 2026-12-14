//! Table functions with table inputs. Every input has one BigInt column; the outputs are text.

use std::collections::BTreeSet;

use arrow_array::{Int64Array, RecordBatch};
use dbdcx::Error;
use dbdcx::arrow_buffer::Buffer;
use dbdcx::functions::{Description, Function, HostContext, InputDescriptor, Metadata, Scheduler, Task, Worker};
use dbdcx_test_extension_common::{emit_state, fetch_page, from_bytes, no_columns, numbers, setting, to_bytes};

/// The values of an input batch.
fn values(batch: &RecordBatch) -> Result<&[i64], Error> {
    let column = batch.columns().first();
    let column = column.and_then(|column| column.as_any().downcast_ref::<Int64Array>());
    Ok(column.ok_or("the input has no BigInt column")?.values())
}

/// Adds up its breaking input, with as many readers as the host wants, and emits
/// `sum <s>, <n> rows, <n> batches`. Settings: `serial`, 1 for one reader; `emit_early`, 1 to emit before the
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

    async fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        let mut parts = Task::new(sum_input)
            .input(0)
            .state(to_bytes([setting(metadata, "emit_early")?]));
        scheduler.schedule_task(&mut parts).await?;
        // The sum, and the numbers of rows and batches
        let mut totals = [0u64; 3];
        for part in parts.results() {
            let part: [u64; 3] = from_bytes(part)?;
            for (total, part) in totals.iter_mut().zip(part) {
                *total = total.wrapping_add(part);
            }
        }
        let [sum, rows, batches] = totals;
        let output = format!("sum {}, {rows} rows, {batches} batches", sum as i64);
        scheduler.schedule_task(&mut Task::new(emit_state).state(output)).await
    }
}

/// The totals of one reader. The sum can be negative: it wraps around like that of signed numbers.
async fn sum_input(emit_early: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    if from_bytes(emit_early)? == [1] {
        worker.consume_output(b"too early".to_vec()).await?;
    }
    let (mut sum, mut rows, mut batches) = (0i64, 0, 0);
    while let Some(batch) = worker.produce_input_batch().await? {
        sum += values(&batch)?.iter().sum::<i64>();
        rows += batch.num_rows() as u64;
        batches += 1;
        worker.progress(batch.num_rows() as u64);
    }
    Ok(to_bytes([sum as u64, rows, batches]))
}

/// A build and a probe side: collects the breaking input 1, and emits every value of the pipelined input 0 that is among
/// its values. Setting: `probe_first`, 1 to read input 0 before the end of
/// input 1, which is a mistake.
pub struct EnrichRows;

impl Function for EnrichRows {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Ok(Description {
            inputs: vec![InputDescriptor::pipelined(), InputDescriptor::breaking()],
            ..no_columns()?
        })
    }

    async fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        if setting(metadata, "probe_first")? == 1 {
            scheduler.schedule_task(&mut Task::new(probe).input(0)).await?;
        }
        let mut build = Task::new(collect).input(1);
        scheduler.schedule_task(&mut build).await?;
        let mut set = BTreeSet::new();
        for part in build.results() {
            set.extend(numbers(part)?);
        }
        let set: Vec<u8> = set.into_iter().flat_map(u64::to_le_bytes).collect();
        scheduler.schedule_task(&mut Task::new(probe).input(0).state(set)).await
    }
}

/// The values of an input, as the bits of signed numbers.
async fn collect(_: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    let mut collected = Vec::new();
    while let Some(batch) = worker.produce_input_batch().await? {
        collected.extend(values(&batch)?.iter().flat_map(|value| value.to_le_bytes()));
    }
    Ok(collected)
}

/// Searches the set in place: it is a sorted array.
async fn probe(set: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    let set = set.typed_data::<u64>();
    while let Some(batch) = worker.produce_input_batch().await? {
        for value in values(&batch)? {
            if set.binary_search(&(*value as u64)).is_ok() {
                worker.consume_output(value.to_string().into_bytes()).await?;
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

    async fn run(_: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        scheduler.schedule_task(&mut Task::new(fetch_rows).input(0)).await
    }
}

async fn fetch_rows(_: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    while let Some(batch) = worker.produce_input_batch().await? {
        for value in values(&batch)? {
            let page = u32::try_from(*value).map_err(|_| Error::new(format!("there is no page {value}")))?;
            let page = fetch_page(worker, page).await?;
            worker.consume_output(format!("{value}: {page}").into_bytes()).await?;
        }
        worker.progress(batch.num_rows() as u64);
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

    async fn run(_: &Metadata, _: &mut Scheduler) -> Result<(), Error> {
        Ok(())
    }
}

dbdcx::export! {
    table "sum_rows" => SumRows,
    table "enrich_rows" => EnrichRows,
    table "fetch_rows" => FetchRows,
    table "describe_inputs" => DescribeInputs,
}
