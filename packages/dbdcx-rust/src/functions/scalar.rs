//! Scalar functions: the trait that authors implement, and how the SDK runs them.

use std::future::Future;

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_buffer::Buffer;
use arrow_schema::{Field, Schema};
use std::sync::Arc;

use super::model::{Description, Metadata, RESULT};
use super::{Context, HostContext, Reporter};
use crate::runtime::Error;

/// A scalar function: one value per row. `Self` is an evaluator, which evaluates one batch at a time and can keep what it
/// needs between them, e.g. a parser or a scratch buffer. Registered with `scalar "name" => Type` in
/// [`export!`](crate::export).
///
/// The host chooses how many evaluators there are and their batches, so results must not depend on them. A serial function
/// has one.
pub trait ScalarFunction: Sized + 'static {
    /// Planning one call, like `Function::describe_call`: [`Description::scalar`] with the type of the result. Its
    /// `inputs` can have one descriptor, `InputDescriptor::pipelined().serial()`, to evaluate one batch at a time.
    fn describe_call(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<Description, Error>>;

    /// What is expensive and the same for every evaluator, e.g. a model that is downloaded. Called once per call; the
    /// evaluators get the bytes, which are [shared](Context::share).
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

/// Runs a scalar function: as many evaluators as the host wants.
pub(super) async fn run<S: ScalarFunction>(metadata: &Metadata, cx: &mut Context) -> Result<(), Error> {
    let prepared = S::prepare_call(metadata, cx).await?;
    // Also if the function is serial
    if cx.parallelism() <= 1 {
        return evaluate_input::<S>(metadata, &Buffer::from(prepared.as_slice()), cx).await;
    }
    let shared = [cx.share(metadata.bytes())?, cx.share(&prepared)?];
    let argument = shared.map(u32::to_le_bytes).concat();
    for _ in 0..cx.parallelism() {
        cx.spawn(evaluate_shared::<S>, &argument)?;
    }
    Ok(())
}

async fn evaluate_shared<S: ScalarFunction>(argument: &[u8], cx: &mut Context) -> Result<Vec<u8>, Error> {
    let ([metadata, prepared], []) = argument.as_chunks() else {
        return Err(Error::new("the argument of an evaluator is not two numbers"));
    };
    let metadata = cx.load(u32::from_le_bytes(*metadata)).await?;
    let prepared = cx.load(u32::from_le_bytes(*prepared)).await?;
    evaluate_input::<S>(&Metadata::parse(metadata.to_vec())?, &prepared, cx).await?;
    Ok(Vec::new())
}

async fn evaluate_input<S: ScalarFunction>(
    metadata: &Metadata,
    prepared: &Buffer,
    cx: &mut Context,
) -> Result<(), Error> {
    let mut evaluator = S::prepare_evaluator(metadata, prepared, cx).await?;
    while let Some(batch) = cx.next_batch(0).await? {
        let column = evaluator.evaluate(&batch, cx).await?;
        cx.emit_batch(&one_column(column, batch.num_rows())?).await?;
    }
    evaluator.finish_evaluator(cx).await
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
