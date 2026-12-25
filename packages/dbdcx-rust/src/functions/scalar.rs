//! Scalar functions: the trait that authors implement, and how the SDK runs them.

use std::future::Future;
use std::ops::{Deref, DerefMut};

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamReader;
use arrow_schema::{Field, Metadata as FieldMetadata, Schema};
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
        let state = join(S::prepare_call(metadata, cx).await?, metadata.bytes())?;
        cx.yield_work(ScalarWork::new(evaluate::<S>).constant_state(state))
            .await?;
        Ok(())
    }
}

async fn evaluate<S: ScalarEvaluator>(state: &Buffer, worker: &mut ScalarWorker<'_>) -> Result<Vec<u8>, Error> {
    let (metadata, prepared) = split(state).ok_or("the state of an evaluator is invalid")?;
    let mut evaluator = S::prepare_evaluator(&Metadata::parse(metadata.to_vec())?, &prepared, worker).await?;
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
    let (result, state) = split(state).ok_or("the state of a scalar worker is invalid")?;
    let mut cx = ScalarWorker {
        worker,
        result: field_metadata(result)?,
        drained: false,
    };
    let result = function::<F>()(&state, &mut cx).await?;
    if !cx.drained {
        return Err("a scalar worker must read input to its end".into());
    }
    Ok(result)
}

/// The scalar function's call context. The host drives one evaluation in the query pipeline.
pub struct ScalarRunContext<'a> {
    cx: &'a mut RunContext,
    /// The schema of the result, if the host gives it
    result: &'a [u8],
    submitted: bool,
    finished: bool,
}

pub(super) async fn run<S: ScalarFunction>(metadata: &Metadata, cx: &mut RunContext) -> Result<(), Error> {
    let mut cx = ScalarRunContext {
        cx,
        result: metadata.result_schema().unwrap_or_default(),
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
        let results = self.cx.yield_work(work.0.join_state(self.result)?).await?;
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
    /// The metadata of the field of the result, e.g. for JSON, whose Arrow type is that of text
    result: FieldMetadata,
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
                self.worker
                    .emit_rows(&one_column(column, batch.num_rows(), &self.result)?)
                    .await?;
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

/// The state, which stays aligned, then the tail, then where that begins.
pub(super) fn join(mut state: Vec<u8>, tail: &[u8]) -> Result<Vec<u8>, Error> {
    let begin = u32::try_from(state.len()).map_err(|_| "the state exceeds 4 GiB")?;
    state.extend(tail);
    state.extend(begin.to_le_bytes());
    Ok(state)
}

/// The tail and the state, packed by [`join`].
fn split(state: &Buffer) -> Option<(&[u8], Buffer)> {
    let (rest, begin) = state.split_last_chunk()?;
    let begin = u32::from_le_bytes(*begin) as usize;
    Some((rest.get(begin..)?, state.slice_with_length(0, begin)))
}

/// The metadata of the only field of the schema of the result, none without a schema.
fn field_metadata(schema: &[u8]) -> Result<FieldMetadata, Error> {
    if schema.is_empty() {
        return Ok(FieldMetadata::default());
    }
    let reader =
        StreamReader::try_new(schema, None).map_err(|e| Error::new(format!("invalid schema of the result: {e}")))?;
    let schema = reader.schema();
    Ok(schema
        .fields()
        .first()
        .map(|field| field.metadata().clone())
        .unwrap_or_default())
}

/// The results for a batch of this many rows.
fn one_column(column: ArrayRef, rows: usize, metadata: &FieldMetadata) -> Result<RecordBatch, Error> {
    if column.len() != rows {
        return Err(Error::new(format!(
            "the function returned {} results for {rows} rows",
            column.len()
        )));
    }
    let field = Field::new(RESULT, column.data_type().clone(), true).with_metadata(metadata.clone());
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(Arc::new(Schema::new(vec![field])), vec![column], &options)
        .map_err(|e| Error::new(format!("invalid results: {e}")))
}
