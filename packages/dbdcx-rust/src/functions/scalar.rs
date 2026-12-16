//! Scalar functions: the trait that authors implement, and how the SDK runs them.

use std::future::Future;

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_buffer::Buffer;
use arrow_schema::{Field, Schema};
use std::sync::Arc;

use super::model::{Description, Metadata, RESULT};
use super::{HostContext, Reporter, Scheduler, Task, Worker};
use crate::runtime::Error;

/// A scalar function: one value per row. `Self` is an evaluator, which evaluates one batch at a time and can keep what it
/// needs between them, e.g. a parser or a scratch buffer. Registered with `scalar "name" => Type` in
/// [`export!`](crate::export).
///
/// The host chooses how many evaluators there are and their batches, also while the query runs, so results must not depend
/// on them. A serial function has one.
pub trait ScalarFunction: Sized + 'static {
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

/// Runs a scalar function: one task, whose workers are the evaluators.
pub(super) async fn run<S: ScalarFunction>(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
    // What was prepared stays aligned, then the metadata, then where they begin
    let mut state = S::prepare_call(metadata, scheduler).await?;
    let prepared = u32::try_from(state.len()).map_err(|_| "what was prepared exceeds 4 GiB")?;
    state.extend(metadata.bytes());
    state.extend(prepared.to_le_bytes());
    let task = Task::new(evaluate::<S>)
        .constant_state(state)
        .consumes_input(0)
        .produces_output();
    scheduler.schedule_task(task).await?;
    Ok(())
}

async fn evaluate<S: ScalarFunction>(state: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    let (metadata, prepared) = split(state).ok_or("the state of an evaluator is invalid")?;
    let mut evaluator = S::prepare_evaluator(&Metadata::parse(metadata)?, &prepared, worker).await?;
    while let Some(batch) = worker.next_input().await? {
        let column = evaluator.evaluate(&batch, worker).await?;
        worker.emit_rows(&one_column(column, batch.num_rows())?).await?;
    }
    evaluator.finish_evaluator(worker).await?;
    Ok(Vec::new())
}

/// The metadata and what was prepared, from the state that [`run`] wrote.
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
