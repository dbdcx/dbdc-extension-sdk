//! Table functions with table inputs. Every input is an Arrow stream with one BigInt column; the outputs are text.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, OnceLock};

use arrow_array::Int64Array;
use arrow_ipc::reader::StreamReader;
use dbdcx::Error;
use dbdcx::functions::{
    Context, Description, Function, HostContext, InputDescriptor, LocalStepSetup, Metadata, Morsel, Step, StepKind,
    StepSetup,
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

fn lock<T>(mutex: &Mutex<T>) -> Result<MutexGuard<'_, T>, Error> {
    mutex.lock().map_err(|_| Error::new("poisoned"))
}

/// What sum_rows adds up, per local and then per step.
#[derive(Clone, Copy, Default)]
pub struct Totals {
    sum: i64,
    rows: usize,
    batches: usize,
    locals: usize,
}

/// The step state of sum_rows.
pub struct SumStep {
    input: bool,
    totals: Mutex<Totals>,
    claimed: AtomicBool,
}

/// Breaks its input: each local adds up its batches, `finish_local_step_state` merges the local into the step and
/// `finish_step` hands the totals to the query. The work step emits `sum <s>, <n> rows, <n> batches, <n> locals`.
/// Settings: `max_parallelism` of the input; `emit_early`, 1 to emit while consuming, which a breaking input must not.
pub struct SumRows {
    totals: OnceLock<Totals>,
    emit_early: bool,
}

impl Function for SumRows {
    type StepState = SumStep;
    type LocalStepState = Totals;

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
            totals: OnceLock::new(),
            emit_early: setting(metadata, "emit_early")? == 1,
        })
    }

    async fn begin_work(&self, _: &HostContext) -> Result<Option<Step>, Error> {
        Ok(Some(Step::new(1, "emit the totals").emits().max_parallelism(1)))
    }

    async fn prepare_step(&self, setup: &StepSetup, _: &HostContext) -> Result<SumStep, Error> {
        Ok(SumStep {
            input: matches!(setup.kind, StepKind::Input(_)),
            totals: Mutex::default(),
            claimed: AtomicBool::new(false),
        })
    }

    async fn prepare_local_step_state(
        &self,
        _: &SumStep,
        _: &LocalStepSetup,
        _: &HostContext,
    ) -> Result<Totals, Error> {
        Ok(Totals {
            locals: 1,
            ..Totals::default()
        })
    }

    async fn consume(&self, _: &SumStep, local: &mut Totals, cx: &mut Context, input: &[u8]) -> Result<(), Error> {
        let values = values(input)?;
        local.sum += values.iter().sum::<i64>();
        local.rows += values.len();
        local.batches += 1;
        if self.emit_early {
            cx.emit(b"too early".to_vec()).await?;
        }
        Ok(())
    }

    async fn finish_local_step_state(&self, step: &SumStep, local: &mut Totals, _: &mut Context) -> Result<(), Error> {
        let mut totals = lock(&step.totals)?;
        totals.sum += local.sum;
        totals.rows += local.rows;
        totals.batches += local.batches;
        totals.locals += local.locals;
        Ok(())
    }

    async fn finish_step(&self, step: &SumStep, _: &HostContext) -> Result<Option<Step>, Error> {
        if step.input {
            let totals = *lock(&step.totals)?;
            self.totals
                .set(totals)
                .map_err(|_| Error::new("the input finished twice"))?;
        }
        Ok(None)
    }

    async fn work(&self, step: &SumStep, _: &mut Totals, cx: &mut Context) -> Result<Morsel, Error> {
        if step.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        let Totals {
            sum,
            rows,
            batches,
            locals,
        } = self
            .totals
            .get()
            .ok_or_else(|| Error::new("work began before the input finished"))?;
        let output = format!("sum {sum}, {rows} rows, {batches} batches, {locals} locals");
        cx.emit(output.into_bytes()).await?;
        Ok(Morsel::More)
    }
}

/// A build and a probe side: input 1 is breaking and collects its values, its tail is a work step that builds the set
/// of them, and input 0 is pipelined and emits every value that is in the set. The plan order is checked: the probe
/// fails without the set, and `begin_work` fails before the probe finished.
pub struct EnrichRows {
    collected: Mutex<Vec<i64>>,
    set: OnceLock<BTreeSet<i64>>,
    probed: AtomicBool,
}

impl Function for EnrichRows {
    type StepState = StepKind;
    type LocalStepState = ();

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Ok(Description {
            inputs: vec![InputDescriptor::pipelined(), InputDescriptor::breaking()],
            ..no_columns()?
        })
    }

    async fn prepare_query(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self {
            collected: Mutex::default(),
            set: OnceLock::new(),
            probed: AtomicBool::new(false),
        })
    }

    async fn begin_work(&self, _: &HostContext) -> Result<Option<Step>, Error> {
        if !self.probed.load(Ordering::SeqCst) {
            return Err(Error::new("work began before the probe side finished"));
        }
        Ok(None)
    }

    async fn prepare_step(&self, setup: &StepSetup, _: &HostContext) -> Result<StepKind, Error> {
        if setup.kind == StepKind::Input(0) && self.set.get().is_none() {
            return Err(Error::new("the probe side started before the tail of the build side"));
        }
        Ok(setup.kind.clone())
    }

    async fn prepare_local_step_state(&self, _: &StepKind, _: &LocalStepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }

    async fn consume(&self, step: &StepKind, _: &mut (), cx: &mut Context, input: &[u8]) -> Result<(), Error> {
        let values = values(input)?;
        if *step == StepKind::Input(1) {
            lock(&self.collected)?.extend(values);
            return Ok(());
        }
        let set = self.set.get().ok_or_else(|| Error::new("the set is missing"))?;
        for value in values.into_iter().filter(|value| set.contains(value)) {
            cx.emit(value.to_string().into_bytes()).await?;
        }
        Ok(())
    }

    async fn work(&self, _: &StepKind, _: &mut (), _: &mut Context) -> Result<Morsel, Error> {
        let values = std::mem::take(&mut *lock(&self.collected)?);
        self.set
            .set(values.into_iter().collect())
            .map_err(|_| Error::new("the set was built twice"))?;
        Ok(Morsel::Done)
    }

    async fn finish_step(&self, step: &StepKind, _: &HostContext) -> Result<Option<Step>, Error> {
        match step {
            StepKind::Input(1) => Ok(Some(Step::new(1, "build the set").max_parallelism(1))),
            StepKind::Input(_) => {
                self.probed.store(true, Ordering::SeqCst);
                Ok(None)
            }
            StepKind::Work(_) => Ok(None),
        }
    }
}

/// Pipelined: fetches `http://mock/pages/<value>` for every value and emits `<value>: <body>`. It decodes the batch
/// again after every wait, so the host must leave the input buffer alone while the morsel is suspended.
pub struct FetchRows;

impl Function for FetchRows {
    type StepState = ();
    type LocalStepState = ();

    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        Ok(Description {
            inputs: vec![InputDescriptor::pipelined()],
            ..no_columns()?
        })
    }

    async fn prepare_query(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self)
    }

    async fn prepare_step(&self, _: &StepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }

    async fn prepare_local_step_state(&self, _: &(), _: &LocalStepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }

    async fn consume(&self, _: &(), _: &mut (), cx: &mut Context, input: &[u8]) -> Result<(), Error> {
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
