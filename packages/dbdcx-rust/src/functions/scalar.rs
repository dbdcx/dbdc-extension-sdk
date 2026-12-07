//! Scalar functions. The contract fixes their shape: one pipelined input, no tail and no work. So they have a trait of
//! their own, with the hooks of [`Function`] and [`InputStep`] that fit it. Only the setup of the step is not passed on.

use std::future::Future;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{Field, Schema};

use super::model::{Description, LocalStepSetup, Metadata, RESULT, read_batch};
use super::step::no_state;
use super::{BoxedInputStep, Context, Function, HostContext, InputStep, Reporter};
use crate::worker::abi::Error;

/// A scalar function: one value per row. `Self` is the query state, as in [`Function`], e.g. with a model. Every local
/// uses it at the same time. Registered with `scalar "name" => Type` in [`export!`](crate::export).
pub trait ScalarFunction: Sized + Send + Sync + 'static {
    /// What a local keeps between batches, e.g. a parser or a scratch buffer; `()` for none. A local evaluates one
    /// batch at a time, so its state needs no locks, also across awaits. The host chooses the locals and their batches,
    /// so results must not depend on them.
    type LocalState: Send + 'static;

    /// Planning one call, like [`Function::describe_call`]: [`Description::scalar`] with the type of the result. Its
    /// `inputs` can have one descriptor, `InputDescriptor::pipelined().serial()`, to evaluate one batch at a time.
    fn describe_call(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<Description, Error>> + Send;

    /// The query state, like [`Function::prepare_query`].
    fn prepare_query(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<Self, Error>> + Send;

    /// The state of a new local. Can be left out if `LocalState` is `()`.
    fn prepare_local_state(
        &self,
        _setup: &LocalStepSetup,
        _cx: &HostContext,
    ) -> impl Future<Output = Result<Self::LocalState, Error>> + Send {
        async { no_state() }
    }

    /// The results for a batch of the argument columns: an array of the result type with one value per row. A batch
    /// without columns still has rows.
    fn evaluate(
        &self,
        local: &mut Self::LocalState,
        batch: &RecordBatch,
        cx: &mut Reporter,
    ) -> impl Future<Output = Result<ArrayRef, Error>> + Send;

    /// The input is exhausted and the local leaves on the success path, e.g. to report what it counted.
    fn finish_local_state(
        &self,
        _local: &mut Self::LocalState,
        _cx: &mut Reporter,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        async { Ok(()) }
    }
}

/// A scalar function as a [`Function`].
#[doc(hidden)]
pub struct Scalar<S>(Arc<S>);

impl<S: ScalarFunction> Function for Scalar<S> {
    async fn describe_call(metadata: &Metadata, cx: &HostContext) -> Result<Description, Error> {
        S::describe_call(metadata, cx).await
    }

    async fn prepare_query(metadata: &Metadata, cx: &HostContext) -> Result<Self, Error> {
        Ok(Self(Arc::new(S::prepare_query(metadata, cx).await?)))
    }

    fn input_step(&self, input: u32) -> Result<BoxedInputStep, Error> {
        match input {
            0 => Ok(Evaluate(self.0.clone()).boxed()),
            _ => Err(Error::new(format!("a scalar function has no input {input}"))),
        }
    }
}

struct Evaluate<S>(Arc<S>);

impl<S: ScalarFunction> InputStep for Evaluate<S> {
    type LocalState = S::LocalState;

    async fn prepare_local_state(&self, setup: &LocalStepSetup, cx: &HostContext) -> Result<S::LocalState, Error> {
        self.0.prepare_local_state(setup, cx).await
    }

    async fn consume(&self, local: &mut S::LocalState, cx: &mut Context, input: &[u8]) -> Result<(), Error> {
        let batch = read_batch(input)?;
        let rows = batch.num_rows();
        let result = self.0.evaluate(local, &batch, cx).await?;
        if result.len() != rows {
            return Err(Error::new(format!("{} results for {rows} rows", result.len())));
        }
        let schema = Schema::new(vec![Field::new(RESULT, result.data_type().clone(), true)]);
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        let output = RecordBatch::try_new_with_options(Arc::new(schema), vec![result], &options)
            .map_err(|e| Error::new(format!("invalid results: {e}")))?;
        cx.emit_batch(&output).await
    }

    async fn finish_local_state(&self, local: &mut S::LocalState, cx: &mut Context) -> Result<(), Error> {
        self.0.finish_local_state(local, cx).await
    }
}
