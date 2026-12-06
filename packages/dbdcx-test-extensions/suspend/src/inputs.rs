//! Table functions with table inputs. Every input is an Arrow stream with one BigInt column; the outputs are text.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use arrow_array::Int64Array;
use arrow_ipc::reader::StreamReader;
use dbdcx::Error;
use dbdcx::functions::{
    BoxedInputStep, BoxedWorkStep, Context, Description, Function, HostContext, InputDescriptor, InputStep,
    LocalStepSetup, Metadata, Morsel, StepOptions, WorkStep,
};
use dbdcx::worker::http::Request;

use crate::{no_columns, setting};

/// The values of an input batch.
fn values(batch: &[u8]) -> Result<Vec<i64>, Error> {
    let invalid = |e| Error::new(format!("invalid input batch: {e}"));
    let batch = StreamReader::try_new(batch, None)
        .map_err(invalid)?
        .next()
        .ok_or_else(|| Error::new("the input stream has no batch"))?
        .map_err(invalid)?;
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
/// function. The work step emits `sum <s>, <n> rows, <n> batches, <n> locals`. Settings: `max_parallelism` of the
/// input; `emit_early`, 1 to emit while consuming, which a breaking input must not.
pub struct SumRows {
    emit_early: bool,
    totals: OnceLock<Totals>,
}

impl Function for SumRows {
    async fn describe_call(metadata: &Metadata, _: &HostContext) -> Result<Description, Error> {
        let limit = u32::try_from(setting(metadata, "max_parallelism")?)
            .map_err(|_| Error::new("max_parallelism is too large"))?;
        Ok(Description {
            inputs: vec![InputDescriptor::breaking().max_parallelism(limit)],
            ..no_columns()?
        })
    }

    async fn prepare_query(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self {
            emit_early: setting(metadata, "emit_early")? == 1,
            totals: OnceLock::new(),
        })
    }

    fn input_step(&self, _: u32) -> Result<BoxedInputStep<Self>, Error> {
        let sum = Sum {
            emit_early: self.emit_early,
            totals: Mutex::default(),
        };
        Ok(sum.boxed())
    }

    async fn begin_work(&self, _: &HostContext) -> Result<Option<BoxedWorkStep<Self>>, Error> {
        let totals = self.totals.get().copied();
        let totals = totals.ok_or_else(|| Error::new("work began before the input finished"))?;
        Ok(Some(EmitTotals(totals).boxed()))
    }
}

struct Sum {
    emit_early: bool,
    totals: Mutex<Totals>,
}

impl InputStep<SumRows> for Sum {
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

    async fn finish(self, function: &SumRows, _: &HostContext) -> Result<Option<BoxedWorkStep<SumRows>>, Error> {
        let totals = self.totals.into_inner().map_err(poisoned)?;
        function
            .totals
            .set(totals)
            .map_err(|_| Error::new("the input finished twice"))?;
        Ok(None)
    }
}

struct EmitTotals(Totals);

impl WorkStep<SumRows> for EmitTotals {
    /// Whether the totals are emitted
    type LocalState = bool;

    fn options(&self) -> StepOptions {
        StepOptions::new("emit the totals").emits().max_parallelism(1)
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
    set: OnceLock<Arc<BTreeSet<i64>>>,
    probed: AtomicBool,
}

impl Function for EnrichRows {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Ok(Description {
            inputs: vec![InputDescriptor::pipelined(), InputDescriptor::breaking()],
            ..no_columns()?
        })
    }

    async fn prepare_query(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self {
            set: OnceLock::new(),
            probed: AtomicBool::new(false),
        })
    }

    fn input_step(&self, input: u32) -> Result<BoxedInputStep<Self>, Error> {
        if input == 1 {
            return Ok(Collect::default().boxed());
        }
        let set = self.set.get().cloned();
        let set = set.ok_or_else(|| Error::new("the probe side started before the tail of the build side"))?;
        Ok(Probe(set).boxed())
    }

    async fn begin_work(&self, _: &HostContext) -> Result<Option<BoxedWorkStep<Self>>, Error> {
        if !self.probed.load(Ordering::SeqCst) {
            return Err(Error::new("work began before the probe side finished"));
        }
        Ok(None)
    }
}

/// The build side: moves the values into the step that builds the set.
#[derive(Default)]
struct Collect(Mutex<Vec<i64>>);

impl InputStep<EnrichRows> for Collect {
    type LocalState = Vec<i64>;

    async fn prepare_local_state(&self, _: &LocalStepSetup, _: &HostContext) -> Result<Vec<i64>, Error> {
        Ok(Vec::new())
    }

    async fn consume(&self, local: &mut Vec<i64>, _: &mut Context, input: &[u8]) -> Result<(), Error> {
        local.extend(values(input)?);
        Ok(())
    }

    async fn finish_local_state(&self, local: &mut Vec<i64>, _: &mut Context) -> Result<(), Error> {
        self.0.lock().map_err(poisoned)?.append(local);
        Ok(())
    }

    async fn finish(self, _: &EnrichRows, _: &HostContext) -> Result<Option<BoxedWorkStep<EnrichRows>>, Error> {
        let build = BuildSet {
            values: self.0.into_inner().map_err(poisoned)?,
            set: OnceLock::new(),
        };
        Ok(Some(build.boxed()))
    }
}

/// The tail of the build side.
struct BuildSet {
    values: Vec<i64>,
    set: OnceLock<BTreeSet<i64>>,
}

impl WorkStep<EnrichRows> for BuildSet {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        StepOptions::new("build the set").max_parallelism(1)
    }

    async fn prepare_local_state(&self, _: &LocalStepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }

    async fn work(&self, _: &mut (), _: &mut Context) -> Result<Morsel, Error> {
        self.set
            .set(self.values.iter().copied().collect())
            .map_err(|_| Error::new("the set was built twice"))?;
        Ok(Morsel::Done)
    }

    async fn finish(self, function: &EnrichRows, _: &HostContext) -> Result<Option<BoxedWorkStep<EnrichRows>>, Error> {
        let set = self.set.into_inner().ok_or_else(|| Error::new("the set is missing"))?;
        function
            .set
            .set(Arc::new(set))
            .map_err(|_| Error::new("the build side finished twice"))?;
        Ok(None)
    }
}

/// The probe side.
struct Probe(Arc<BTreeSet<i64>>);

impl InputStep<EnrichRows> for Probe {
    type LocalState = ();

    async fn prepare_local_state(&self, _: &LocalStepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }

    async fn consume(&self, _: &mut (), cx: &mut Context, input: &[u8]) -> Result<(), Error> {
        for value in values(input)?.into_iter().filter(|value| self.0.contains(value)) {
            cx.emit(value.to_string().into_bytes()).await?;
        }
        Ok(())
    }

    async fn finish(self, function: &EnrichRows, _: &HostContext) -> Result<Option<BoxedWorkStep<EnrichRows>>, Error> {
        function.probed.store(true, Ordering::SeqCst);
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

    async fn prepare_query(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self)
    }

    fn input_step(&self, _: u32) -> Result<BoxedInputStep<Self>, Error> {
        Ok(FetchValues.boxed())
    }
}

struct FetchValues;

impl InputStep<FetchRows> for FetchValues {
    type LocalState = ();

    async fn prepare_local_state(&self, _: &LocalStepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }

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
