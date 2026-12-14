//! Scalar functions: the trait that authors implement, and how the SDK runs them.

use std::future::Future;

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{Field, Schema};
use std::any::Any;
use std::sync::Arc;

use super::model::{Description, Metadata, RESULT};
use super::{Context, HostContext, Reporter, Shared, Transfer};
use crate::runtime::Error;

/// A scalar function: one value per row. `Self` is what every evaluation needs, e.g. a model. Registered with
/// `scalar "name" => Type` in [`export!`](crate::export).
///
/// The host evaluates several batches at the same time, unless the function is serial. Then `Self` is created once and
/// [shared](Context::share), so it is serialized. What cannot be belongs to the `LocalState`.
pub trait ScalarFunction: Transfer {
    /// What is kept between the batches of one evaluator, e.g. a parser or a scratch buffer; `()` for none. An evaluator
    /// evaluates one batch at a time. The host chooses how many there are and their batches, so results must not depend
    /// on them.
    type LocalState: 'static;

    /// Planning one call, like `Function::describe_call`: [`Description::scalar`] with the type of the result. Its
    /// `inputs` can have one descriptor, `InputDescriptor::pipelined().serial()`, to evaluate one batch at a time.
    fn describe_call(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<Description, Error>>;

    /// Creates what every evaluation needs. Called once per call.
    fn prepare_executor(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<Self, Error>>;

    /// The state of a new evaluator. Can be left out if `LocalState` is `()`.
    fn prepare_local_state(&self, _cx: &HostContext) -> impl Future<Output = Result<Self::LocalState, Error>> {
        async { no_state() }
    }

    /// The results for a batch of the argument columns: an array of the result type with one value per row. A batch
    /// without columns still has rows.
    fn evaluate(
        &self,
        local: &mut Self::LocalState,
        batch: &RecordBatch,
        cx: &mut Reporter,
    ) -> impl Future<Output = Result<ArrayRef, Error>>;

    /// There are no more batches for the evaluator, e.g. to report what it counted.
    fn finish_local_state(
        &self,
        _local: &mut Self::LocalState,
        _cx: &mut Reporter,
    ) -> impl Future<Output = Result<(), Error>> {
        async { Ok(()) }
    }
}

/// The state if a function leaves out the hook that prepares it: only `()`. Another type does not compile, unless it has
/// no size; then it is an error at runtime.
fn no_state<T: 'static>() -> Result<T, Error> {
    const {
        assert!(
            size_of::<T>() == 0,
            "this state is not (): implement the hook that prepares it"
        )
    }
    (Box::new(()) as Box<dyn Any>)
        .downcast::<T>()
        .map(|state| *state)
        .map_err(|_| Error::new("a state is not (), but the hook that prepares it is missing"))
}

/// Runs a scalar function: as many evaluators as the host wants.
pub(super) async fn run<S: ScalarFunction>(metadata: &Metadata, cx: &mut Context) -> Result<(), Error> {
    let function = S::prepare_executor(metadata, cx).await?;
    // Also if the function is serial
    if cx.parallelism() <= 1 {
        return evaluate_input(&function, cx).await;
    }
    let function = cx.share(&function)?;
    for _ in 0..cx.parallelism() {
        cx.spawn(evaluate_shared::<S>, function)?;
    }
    Ok(())
}

async fn evaluate_shared<S: ScalarFunction>(function: Shared<S>, cx: &mut Context) -> Result<(), Error> {
    let function = cx.load(function).await?;
    evaluate_input(&*function, cx).await
}

async fn evaluate_input<S: ScalarFunction>(function: &S, cx: &mut Context) -> Result<(), Error> {
    let mut local = function.prepare_local_state(cx).await?;
    while let Some(batch) = cx.next_batch(0).await? {
        let column = function.evaluate(&mut local, &batch, cx).await?;
        cx.emit_batch(&one_column(column, batch.num_rows())?).await?;
    }
    function.finish_local_state(&mut local, cx).await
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
