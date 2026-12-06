//! Functions in a simple form: scalar functions, and table functions without inputs and with one step. Both are
//! [`Function`]s with their steps supplied.

use std::future::Future;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema};

use super::model::{Description, InputDescriptor, LocalStepSetup, Metadata, Morsel, StepOptions, read_batch};
use super::{BoxedInputStep, BoxedWorkStep, Context, Function, HostContext, InputStep, WorkStep};
use crate::worker::abi::Error;

/// A scalar function: one value per row. `Self` is the query state, used by every thread of the pipeline at the same
/// time. Registered with `scalar "name" => Type` in [`export!`](crate::export).
pub trait ScalarFunction: Sized + Send + Sync + 'static {
    /// Planning one call: the type of the result.
    fn result_type(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<DataType, Error>>;

    /// Planning one call: how many batches are evaluated at the same time at most, e.g. to limit the requests to an
    /// API; 0 = no limit, 1 = serial.
    fn max_parallelism(_metadata: &Metadata) -> Result<u32, Error> {
        Ok(0)
    }

    /// The query state. Load here what every batch needs, e.g. a model over HTTP.
    fn prepare_query(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<Self, Error>>;

    /// The results for a batch of the argument columns: an array of the result type with one value per row. A batch
    /// without columns still has rows.
    fn evaluate(&self, batch: &RecordBatch, cx: &HostContext) -> impl Future<Output = Result<ArrayRef, Error>>;
}

/// A table function without table inputs and with one work step, which emits. `Self` is the query state and the state
/// of the step, used by every local at the same time. Registered with `source "name" => Type` in
/// [`export!`](crate::export).
pub trait SourceFunction: Sized + Send + Sync + 'static {
    /// Planning one call, like [`Function::describe_call`].
    fn describe_call(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<Description, Error>>;

    /// The query state, like [`Function::prepare_query`].
    fn prepare_query(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<Self, Error>>;

    /// The label of the step, its unit, estimate and parallelism. The step always emits.
    fn options(&self) -> StepOptions;

    /// Claims one morsel, e.g. with an atomic counter, and emits its rows; or returns [`Morsel::Done`].
    fn work(&self, cx: &mut Context) -> impl Future<Output = Result<Morsel, Error>>;
}

/// A scalar function as a [`Function`].
#[doc(hidden)]
pub struct Scalar<S>(Arc<S>);

impl<S: ScalarFunction> Function for Scalar<S> {
    async fn describe_call(metadata: &Metadata, cx: &HostContext) -> Result<Description, Error> {
        let result = S::result_type(metadata, cx).await?;
        let inputs = match S::max_parallelism(metadata)? {
            0 => vec![],
            limit => vec![InputDescriptor::pipelined().max_parallelism(limit)],
        };
        Ok(Description {
            inputs,
            ..Description::from_schema(&Schema::new(vec![Field::new(RESULT, result, true)]))?
        })
    }

    async fn prepare_query(metadata: &Metadata, cx: &HostContext) -> Result<Self, Error> {
        S::prepare_query(metadata, cx).await.map(|query| Self(Arc::new(query)))
    }

    fn input_step(&self, input: u32) -> Result<BoxedInputStep<Self>, Error> {
        match input {
            0 => Ok(Evaluate(self.0.clone()).boxed()),
            _ => Err(Error::new(format!("a scalar function has no input {input}"))),
        }
    }
}

/// The name of the output column of scalar functions.
const RESULT: &str = "result";

struct Evaluate<S>(Arc<S>);

impl<S: ScalarFunction> InputStep<Scalar<S>> for Evaluate<S> {
    type LocalState = ();

    async fn prepare_local_state(&self, _: &LocalStepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }

    async fn consume(&self, _: &mut (), cx: &mut Context, input: &[u8]) -> Result<(), Error> {
        let batch = read_batch(input)?;
        let rows = batch.num_rows();
        let result = self.0.evaluate(&batch, cx).await?;
        if result.len() != rows {
            return Err(Error::new(format!("{} results for {rows} rows", result.len())));
        }
        let schema = Schema::new(vec![Field::new(RESULT, result.data_type().clone(), true)]);
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        let output = RecordBatch::try_new_with_options(Arc::new(schema), vec![result], &options)
            .map_err(|e| Error::new(format!("invalid results: {e}")))?;
        cx.emit_batch(&output).await
    }
}

/// A source function as a [`Function`].
#[doc(hidden)]
pub struct Source<S>(Arc<S>);

impl<S: SourceFunction> Function for Source<S> {
    async fn describe_call(metadata: &Metadata, cx: &HostContext) -> Result<Description, Error> {
        S::describe_call(metadata, cx).await
    }

    async fn prepare_query(metadata: &Metadata, cx: &HostContext) -> Result<Self, Error> {
        S::prepare_query(metadata, cx).await.map(|query| Self(Arc::new(query)))
    }

    async fn begin_work(&self, _: &HostContext) -> Result<Option<BoxedWorkStep<Self>>, Error> {
        Ok(Some(Generate(self.0.clone()).boxed()))
    }
}

struct Generate<S>(Arc<S>);

impl<S: SourceFunction> WorkStep<Source<S>> for Generate<S> {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        self.0.options().emits()
    }

    async fn prepare_local_state(&self, _: &LocalStepSetup, _: &HostContext) -> Result<(), Error> {
        Ok(())
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        self.0.work(cx).await
    }
}
