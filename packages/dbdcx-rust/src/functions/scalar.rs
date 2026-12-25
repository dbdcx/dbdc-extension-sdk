//! Scalar functions: the trait that authors implement, and how the SDK runs them.

use std::future::Future;
use std::ops::{Deref, DerefMut};

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_buffer::Buffer;
use arrow_schema::{Field, Schema};
use std::sync::Arc;

use super::model::{Description, Metadata, RESULT};
use super::work::function;
use super::{HostContext, Reporter, RunContext, TableWork, Worker};
use crate::runtime::Error;

/// A scalar function: one value per row. Registered with `scalar "name" => Type` in
/// [`export!`](crate::export).
///
/// Use [`ScalarWork::map`] for a stateless batch callback, or [`ScalarWork::new`] for worker-local state and setup.
pub trait ScalarFunction: 'static {
    /// Planning one call. The result has one column, and input 0 is always pipelined.
    fn describe_call(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<Description, Error>>;

    /// Runs call-level setup and calls [`ScalarRunContext::yield_work`] once.
    fn run(metadata: &Metadata, cx: &mut ScalarRunContext<'_>) -> impl Future<Output = Result<(), Error>>;
}

/// Compatibility adapter for hook-based scalar functions. For new implementations, use [`ScalarFunction`] and
/// [`ScalarWork`] directly.
///
/// The host chooses how many evaluators there are and their batches, also while the query runs, so results must not depend
/// on them. A serial function has one.
pub trait ScalarEvaluator: Sized + 'static {
    /// Planning one call, like `Function::describe_call`: [`Description::scalar`] with the type of the result. Its
    /// `inputs` can have one descriptor, `InputDescriptor::pipelined().serial()`, to evaluate one batch at a time.
    fn describe_call(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<Description, Error>>;

    /// What is expensive and the same for every evaluator, e.g. a model that is downloaded. Called once per call; the
    /// evaluators get the bytes.
    fn prepare_call(_metadata: &Metadata, _cx: &HostContext) -> impl Future<Output = Result<Vec<u8>, Error>> {
        async { Ok(Vec::new()) }
    }

    /// Creates an evaluator. `prepared` is from `prepare_call`, aligned to 16 bytes.
    fn prepare_evaluator(
        metadata: &Metadata,
        prepared: &Buffer,
        cx: &HostContext,
    ) -> impl Future<Output = Result<Self, Error>>;

    /// The results for a batch of the argument columns: an array of the result type with one value per row. A batch
    /// without columns still has rows.
    fn evaluate(&mut self, batch: &RecordBatch, cx: &mut Reporter) -> impl Future<Output = Result<ArrayRef, Error>>;

    /// There are no more batches for the evaluator, e.g. to report what it counted.
    fn finish_evaluator(&mut self, _cx: &mut Reporter) -> impl Future<Output = Result<(), Error>> {
        async { Ok(()) }
    }
}

impl<S: ScalarEvaluator> ScalarFunction for S {
    fn describe_call(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<Description, Error>> {
        S::describe_call(metadata, cx)
    }

    async fn run(metadata: &Metadata, cx: &mut ScalarRunContext<'_>) -> Result<(), Error> {
        // What was prepared stays aligned, then the metadata, then where they begin.
        let mut state = S::prepare_call(metadata, cx).await?;
        let prepared = u32::try_from(state.len()).map_err(|_| "what was prepared exceeds 4 GiB")?;
        state.extend(metadata.bytes());
        state.extend(prepared.to_le_bytes());
        cx.yield_work(ScalarWork::new(evaluate::<S>).constant_state(state))
            .await?;
        Ok(())
    }
}

async fn evaluate<S: ScalarEvaluator>(state: &Buffer, worker: &mut ScalarWorker<'_>) -> Result<Vec<u8>, Error> {
    let (metadata, prepared) = split(state).ok_or("the state of an evaluator is invalid")?;
    let mut evaluator = S::prepare_evaluator(&Metadata::parse(metadata)?, &prepared, worker).await?;
    worker
        .map_batches(async |batch, cx| evaluator.evaluate(batch, cx).await)
        .await?;
    evaluator.finish_evaluator(worker).await?;
    Ok(Vec::new())
}

/// The evaluator for a scalar call. Its workers answer each argument batch in the database's pipeline.
pub struct ScalarWork(TableWork);

impl ScalarWork {
    /// Work whose body runs once per worker. Use [`ScalarWorker::map_batches`] to answer its input batches.
    pub fn new<F>(_: F) -> Self
    where
        F: AsyncFn(&Buffer, &mut ScalarWorker<'_>) -> Result<Vec<u8>, Error> + Copy + 'static,
    {
        Self(TableWork::new(scalar_worker::<F>).consumes_input(0).produces_output())
    }

    /// Work that evaluates each batch without worker setup.
    pub fn map<F>(_: F) -> Self
    where
        F: AsyncFn(&RecordBatch, &mut Reporter) -> Result<ArrayRef, Error> + Copy + 'static,
    {
        Self::new(async |_, worker| {
            worker.map_batches(function::<F>()).await?;
            Ok(Vec::new())
        })
    }

    /// The bytes passed to every worker.
    pub fn constant_state(self, state: impl Into<Vec<u8>>) -> Self {
        Self(self.0.constant_state(state))
    }

    /// The most workers at a time; 0 for any number.
    pub fn max_workers(self, workers: u32) -> Self {
        Self(self.0.max_workers(workers))
    }
}

async fn scalar_worker<F>(state: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error>
where
    F: AsyncFn(&Buffer, &mut ScalarWorker<'_>) -> Result<Vec<u8>, Error> + Copy + 'static,
{
    let mut cx = ScalarWorker { worker, drained: false };
    let result = function::<F>()(state, &mut cx).await?;
    if !cx.drained {
        return Err("a scalar worker must read input to its end".into());
    }
    Ok(result)
}

/// The scalar function's call context. The host drives one evaluation in the query pipeline.
pub struct ScalarRunContext<'a> {
    cx: &'a mut RunContext,
    submitted: bool,
    finished: bool,
}

pub(super) async fn run<S: ScalarFunction>(metadata: &Metadata, cx: &mut RunContext) -> Result<(), Error> {
    let mut cx = ScalarRunContext {
        cx,
        submitted: false,
        finished: false,
    };
    S::run(metadata, &mut cx).await?;
    if !cx.finished {
        return Err("a scalar function must evaluate its input to completion".into());
    }
    Ok(())
}

impl ScalarRunContext<'_> {
    /// Gives the host the scalar evaluator for input 0, the argument batches from the query pipeline.
    /// Resolves when the input ends and all workers have returned their results, in any order.
    pub async fn yield_work(&mut self, work: ScalarWork) -> Result<Vec<Buffer>, Error> {
        if std::mem::replace(&mut self.submitted, true) {
            return Err("a scalar function can evaluate its input only once".into());
        }
        let results = self.cx.yield_work(work.0).await?;
        self.finished = true;
        Ok(results)
    }
}

impl Deref for ScalarRunContext<'_> {
    type Target = Reporter;

    fn deref(&self) -> &Reporter {
        self.cx
    }
}

impl DerefMut for ScalarRunContext<'_> {
    fn deref_mut(&mut self) -> &mut Reporter {
        self.cx
    }
}

/// A scalar worker can report and answer batches; it cannot read or emit them independently.
pub struct ScalarWorker<'a> {
    worker: &'a mut Worker,
    drained: bool,
}

impl ScalarWorker<'_> {
    /// Answers each batch before asking for the next one. The callback returns one value per row.
    pub async fn map_batches(
        &mut self,
        mut evaluate: impl AsyncFnMut(&RecordBatch, &mut Reporter) -> Result<ArrayRef, Error>,
    ) -> Result<(), Error> {
        if !self.drained {
            while let Some(batch) = self.worker.next_input().await? {
                let column = evaluate(&batch, self.worker).await?;
                self.worker.emit_rows(&one_column(column, batch.num_rows())?).await?;
            }
            self.drained = true;
        }
        Ok(())
    }
}

impl Deref for ScalarWorker<'_> {
    type Target = Reporter;

    fn deref(&self) -> &Reporter {
        self.worker
    }
}

impl DerefMut for ScalarWorker<'_> {
    fn deref_mut(&mut self) -> &mut Reporter {
        self.worker
    }
}

/// The metadata and what was prepared, packed by the evaluator adapter.
fn split(state: &Buffer) -> Option<(Vec<u8>, Buffer)> {
    let (rest, prepared) = state.split_last_chunk()?;
    let prepared = u32::from_le_bytes(*prepared) as usize;
    Some((rest.get(prepared..)?.to_vec(), state.slice_with_length(0, prepared)))
}

/// The results for a batch of this many rows.
fn one_column(column: ArrayRef, rows: usize) -> Result<RecordBatch, Error> {
    if column.len() != rows {
        return Err(Error::new(format!(
            "the function returned {} results for {rows} rows",
            column.len()
        )));
    }
    let field = Field::new(RESULT, column.data_type().clone(), true);
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(Arc::new(Schema::new(vec![field])), vec![column], &options)
        .map_err(|e| Error::new(format!("invalid results: {e}")))
}
