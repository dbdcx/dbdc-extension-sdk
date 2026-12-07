//! Table functions with table inputs. Every input is an Arrow stream with one BigInt column; the outputs are text.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use arrow_array::Int64Array;
use dbdcx::Error;
use dbdcx::functions::{
    BoxedInputStep, BoxedWorkStep, Context, Description, Function, HostContext, InputDescriptor, InputStep,
    LocalStepSetup, Metadata, Morsel, StepOptions, WorkStep, read_batch,
};
use dbdcx::runtime::http::Request;
use dbdcx_test_extension_common::{no_columns, setting};

/// The values of an input batch.
fn values(input: &[u8]) -> Result<Vec<i64>, Error> {
    let batch = read_batch(input)?;
    let column = batch
        .columns()
        .first()
        .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
        .ok_or_else(|| Error::new("the input has no BigInt column"))?;
    Ok(column.values().to_vec())
}

fn poisoned<T>(_: T) -> Error {
    Error::new("poisoned")
}

/// What sum_rows adds up, per local and then per step.
#[derive(Clone, Copy, Default)]
struct Totals {
    sum: i64,
    rows: usize,
    batches: usize,
    locals: usize,
}

/// Breaks its input: each local adds up its batches and is merged into the step, which leaves the totals in the
/// function. The work step emits `sum <s>, <n> rows, <n> batches, <n> locals`. Settings: `serial`, 1
/// for a serial input; `emit_early`, 1 to emit while consuming, which a breaking input must not.
pub struct SumRows {
    emit_early: bool,
    /// Set by the input step
    totals: Arc<OnceLock<Totals>>,
}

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

    async fn prepare_executor(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self {
            emit_early: setting(metadata, "emit_early")? == 1,
            totals: Arc::default(),
        })
    }

    fn input_step(&self, _: u32) -> Result<BoxedInputStep, Error> {
        let sum = Sum {
            emit_early: self.emit_early,
            totals: Mutex::default(),
            result: self.totals.clone(),
        };
        Ok(sum.boxed())
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        let totals = self.totals.get().copied();
        let totals = totals.ok_or_else(|| Error::new("work began before the input finished"))?;
        Ok(Some(EmitTotals(totals).boxed()))
    }
}

struct Sum {
    emit_early: bool,
    totals: Mutex<Totals>,
    result: Arc<OnceLock<Totals>>,
}

impl InputStep for Sum {
    type LocalState = Totals;

    async fn prepare_local_state(&self, _: &LocalStepSetup, _: &HostContext) -> Result<Totals, Error> {
        Ok(Totals {
            locals: 1,
            ..Totals::default()
        })
    }

    async fn consume(&self, local: &mut Totals, cx: &mut Context, input: &[u8]) -> Result<(), Error> {
        let values = values(input)?;
        local.sum += values.iter().sum::<i64>();
        local.rows += values.len();
        local.batches += 1;
        if self.emit_early {
            cx.emit(b"too early".to_vec()).await?;
        }
        Ok(())
    }

    async fn finish_local_state(&self, local: &mut Totals, _: &mut Context) -> Result<(), Error> {
        let mut totals = self.totals.lock().map_err(poisoned)?;
        totals.sum += local.sum;
        totals.rows += local.rows;
        totals.batches += local.batches;
        totals.locals += local.locals;
        Ok(())
    }

    async fn finish(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        let totals = self.totals.into_inner().map_err(poisoned)?;
        self.result
            .set(totals)
            .map_err(|_| Error::new("the input finished twice"))?;
        Ok(None)
    }
}

struct EmitTotals(Totals);

impl WorkStep for EmitTotals {
    /// Whether the totals are emitted
    type LocalState = bool;

    fn options(&self) -> StepOptions {
        StepOptions::new("emit the totals").serial()
    }

    async fn prepare_local_state(&self, _: &LocalStepSetup, _: &HostContext) -> Result<bool, Error> {
        Ok(false)
    }

    async fn work(&self, emitted: &mut bool, cx: &mut Context) -> Result<Morsel, Error> {
        if std::mem::replace(emitted, true) {
            return Ok(Morsel::Done);
        }
        let Totals {
            sum,
            rows,
            batches,
            locals,
        } = self.0;
        let output = format!("sum {sum}, {rows} rows, {batches} batches, {locals} locals");
        cx.emit(output.into_bytes()).await?;
        Ok(Morsel::More)
    }
}

/// A build and a probe side: input 1 is breaking and collects its values, its tail is a work step that builds the set
/// of them, and input 0 is pipelined and emits every value that is in the set. The order of the plan is checked: the
/// probe side needs the set, and `begin_work` needs the probe side to be finished.
pub struct EnrichRows {
    set: Arc<OnceLock<BTreeSet<i64>>>,
    probed: Arc<AtomicBool>,
}

impl Function for EnrichRows {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Ok(Description {
            inputs: vec![InputDescriptor::pipelined(), InputDescriptor::breaking()],
            ..no_columns()?
        })
    }

    async fn prepare_executor(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self {
            set: Arc::default(),
            probed: Arc::default(),
        })
    }

    fn input_step(&self, input: u32) -> Result<BoxedInputStep, Error> {
        if input == 1 {
            let collect = Collect {
                values: Mutex::default(),
                set: self.set.clone(),
            };
            return Ok(collect.boxed());
        }
        if self.set.get().is_none() {
            return Err(Error::new("the probe side started before the tail of the build side"));
        }
        let probe = Probe {
            set: self.set.clone(),
            probed: self.probed.clone(),
        };
        Ok(probe.boxed())
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        if !self.probed.load(Ordering::SeqCst) {
            return Err(Error::new("work began before the probe side finished"));
        }
        Ok(None)
    }
}

/// The build side: moves the values into the step that builds the set.
struct Collect {
    values: Mutex<Vec<i64>>,
    set: Arc<OnceLock<BTreeSet<i64>>>,
}

impl InputStep for Collect {
    type LocalState = Vec<i64>;

    async fn prepare_local_state(&self, _: &LocalStepSetup, _: &HostContext) -> Result<Vec<i64>, Error> {
        Ok(Vec::new())
    }

    async fn consume(&self, local: &mut Vec<i64>, _: &mut Context, input: &[u8]) -> Result<(), Error> {
        local.extend(values(input)?);
        Ok(())
    }

    async fn finish_local_state(&self, local: &mut Vec<i64>, _: &mut Context) -> Result<(), Error> {
        self.values.lock().map_err(poisoned)?.append(local);
        Ok(())
    }

    async fn finish(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        let build = BuildSet {
            values: self.values.into_inner().map_err(poisoned)?,
            set: self.set,
        };
        Ok(Some(build.boxed()))
    }
}

/// The tail of the build side.
struct BuildSet {
    values: Vec<i64>,
    set: Arc<OnceLock<BTreeSet<i64>>>,
}

impl WorkStep for BuildSet {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        StepOptions::new("build the set").silent().serial()
    }

    async fn work(&self, _: &mut (), _: &mut Context) -> Result<Morsel, Error> {
        self.set
            .set(self.values.iter().copied().collect())
            .map_err(|_| Error::new("the set was built twice"))?;
        Ok(Morsel::Done)
    }
}

/// The probe side.
struct Probe {
    set: Arc<OnceLock<BTreeSet<i64>>>,
    probed: Arc<AtomicBool>,
}

impl InputStep for Probe {
    type LocalState = ();

    async fn consume(&self, _: &mut (), cx: &mut Context, input: &[u8]) -> Result<(), Error> {
        let set = self.set.get().ok_or_else(|| Error::new("the set is missing"))?;
        for value in values(input)?.into_iter().filter(|value| set.contains(value)) {
            cx.emit(value.to_string().into_bytes()).await?;
        }
        Ok(())
    }

    async fn finish(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        self.probed.store(true, Ordering::SeqCst);
        Ok(None)
    }
}

/// Pipelined: fetches `http://mock/pages/<value>` for every value and emits `<value>: <body>`. It decodes the batch
/// again after every wait, so the host must leave the input buffer alone while the morsel is suspended.
pub struct FetchRows;

impl Function for FetchRows {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Ok(Description {
            inputs: vec![InputDescriptor::pipelined()],
            ..no_columns()?
        })
    }

    async fn prepare_executor(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self)
    }

    fn input_step(&self, _: u32) -> Result<BoxedInputStep, Error> {
        Ok(FetchValues.boxed())
    }
}

struct FetchValues;

impl InputStep for FetchValues {
    type LocalState = ();

    async fn consume(&self, _: &mut (), cx: &mut Context, input: &[u8]) -> Result<(), Error> {
        let mut row = 0;
        while let Some(value) = values(input)?.get(row).copied() {
            let response = cx.http(Request::get(format!("http://mock/pages/{value}"))).await?;
            let again = values(input)?.get(row).copied();
            if again != Some(value) {
                return Err(Error::new(format!("row {row} changed from {value} to {again:?}")));
            }
            let body = String::from_utf8_lossy(&response.body);
            cx.emit(format!("{value}: {body}").into_bytes()).await?;
            row += 1;
        }
        cx.progress(row as u64);
        Ok(())
    }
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

    async fn prepare_executor(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self)
    }
}

dbdcx::export! {
    table "sum_rows" => SumRows,
    table "enrich_rows" => EnrichRows,
    table "fetch_rows" => FetchRows,
    table "describe_inputs" => DescribeInputs,
}
