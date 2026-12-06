//! Functions in a simple form: scalar functions, and table functions without inputs and with one step. Both are
//! [`Function`]s with their steps supplied.
//!
//! The implementing type only names the function. What it keeps is in two states: the global state, one per call site
//! in a query and shared by every local, and the local state. Both can be `()`, then nothing prepares them.

use std::future::Future;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema};

use super::model::{Description, InputDescriptor, LocalStepSetup, Metadata, Morsel, StepOptions, read_batch};
use super::step::no_state;
use super::{BoxedInputStep, BoxedWorkStep, Context, Function, HostContext, InputStep, WorkStep};
use crate::worker::abi::Error;

/// A scalar function: one value per row. Registered with `scalar "name" => Type` in [`export!`](crate::export).
pub trait ScalarFunction: Sized + 'static {
    /// What every batch of the query shares, e.g. a model; `()` for none. Used by every local at the same time.
    type GlobalState: Send + Sync + 'static;
    /// What a local keeps between batches, e.g. a parser or a scratch buffer; `()` for none. A local evaluates one
    /// batch at a time, so its state needs no locks, also across awaits. The host chooses the locals and their batches,
    /// so results must not depend on them.
    type LocalState: Send + 'static;

    /// Planning one call: the type of the result.
    fn result_type(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<DataType, Error>> + Send;

    /// Planning one call: how many batches are evaluated at the same time at most, e.g. to limit the requests to an
    /// API; 0 = no limit, 1 = serial.
    fn max_parallelism(_metadata: &Metadata) -> Result<u32, Error> {
        Ok(0)
    }

    /// The global state, once per query, before any batch. May load it over HTTP. Can be left out if `GlobalState` is
    /// `()`.
    fn prepare_global_state(
        _metadata: &Metadata,
        _cx: &HostContext,
    ) -> impl Future<Output = Result<Self::GlobalState, Error>> + Send {
        async { no_state() }
    }

    /// The state of a new local. Can be left out if `LocalState` is `()`.
    fn prepare_local_state(
        _global: &Self::GlobalState,
        _setup: &LocalStepSetup,
        _cx: &HostContext,
    ) -> impl Future<Output = Result<Self::LocalState, Error>> + Send {
        async { no_state() }
    }

    /// The results for a batch of the argument columns: an array of the result type with one value per row. A batch
    /// without columns still has rows.
    fn evaluate(
        global: &Self::GlobalState,
        local: &mut Self::LocalState,
        batch: &RecordBatch,
        cx: &HostContext,
    ) -> impl Future<Output = Result<ArrayRef, Error>> + Send;
}

/// A table function without table inputs and with one work step, which emits. Registered with `source "name" => Type`
/// in [`export!`](crate::export).
pub trait SourceFunction: Sized + 'static {
    /// What every morsel of the query shares, e.g. the counter that they are claimed with; `()` for none. Used by every
    /// local at the same time.
    type GlobalState: Send + Sync + 'static;
    /// What a local keeps between morsels, e.g. an open reader; `()` for none. A local runs one morsel at a time.
    type LocalState: Send + 'static;

    /// Planning one call, like [`Function::describe_call`].
    fn describe_call(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<Description, Error>> + Send;

    /// The global state, once per query. May load it over HTTP. Can be left out if `GlobalState` is `()`.
    fn prepare_global_state(
        _metadata: &Metadata,
        _cx: &HostContext,
    ) -> impl Future<Output = Result<Self::GlobalState, Error>> + Send {
        async { no_state() }
    }

    /// The label of the step, its unit, estimate and parallelism. The step always emits.
    fn options(global: &Self::GlobalState) -> StepOptions;

    /// The state of a new local. Can be left out if `LocalState` is `()`.
    fn prepare_local_state(
        _global: &Self::GlobalState,
        _setup: &LocalStepSetup,
        _cx: &HostContext,
    ) -> impl Future<Output = Result<Self::LocalState, Error>> + Send {
        async { no_state() }
    }

    /// Claims one morsel, e.g. with an atomic counter, and emits its rows; or returns [`Morsel::Done`].
    fn work(
        global: &Self::GlobalState,
        local: &mut Self::LocalState,
        cx: &mut Context,
    ) -> impl Future<Output = Result<Morsel, Error>> + Send;
}

/// A scalar function as a [`Function`].
#[doc(hidden)]
pub struct Scalar<S: ScalarFunction>(Arc<S::GlobalState>);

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
        Ok(Self(Arc::new(S::prepare_global_state(metadata, cx).await?)))
    }

    fn input_step(&self, input: u32) -> Result<BoxedInputStep<Self>, Error> {
        match input {
            0 => Ok(Evaluate::<S>(self.0.clone()).boxed()),
            _ => Err(Error::new(format!("a scalar function has no input {input}"))),
        }
    }
}

/// The name of the output column of scalar functions.
const RESULT: &str = "result";

struct Evaluate<S: ScalarFunction>(Arc<S::GlobalState>);

impl<S: ScalarFunction> InputStep<Scalar<S>> for Evaluate<S> {
    type LocalState = S::LocalState;

    async fn prepare_local_state(&self, setup: &LocalStepSetup, cx: &HostContext) -> Result<S::LocalState, Error> {
        S::prepare_local_state(&self.0, setup, cx).await
    }

    async fn consume(&self, local: &mut S::LocalState, cx: &mut Context, input: &[u8]) -> Result<(), Error> {
        let batch = read_batch(input)?;
        let rows = batch.num_rows();
        let result = S::evaluate(&self.0, local, &batch, cx).await?;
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
pub struct Source<S: SourceFunction>(Arc<S::GlobalState>);

impl<S: SourceFunction> Function for Source<S> {
    async fn describe_call(metadata: &Metadata, cx: &HostContext) -> Result<Description, Error> {
        S::describe_call(metadata, cx).await
    }

    async fn prepare_query(metadata: &Metadata, cx: &HostContext) -> Result<Self, Error> {
        Ok(Self(Arc::new(S::prepare_global_state(metadata, cx).await?)))
    }

    async fn begin_work(&self, _: &HostContext) -> Result<Option<BoxedWorkStep<Self>>, Error> {
        Ok(Some(Generate::<S>(self.0.clone()).boxed()))
    }
}

struct Generate<S: SourceFunction>(Arc<S::GlobalState>);

impl<S: SourceFunction> WorkStep<Source<S>> for Generate<S> {
    type LocalState = S::LocalState;

    fn options(&self) -> StepOptions {
        S::options(&self.0).emits()
    }

    async fn prepare_local_state(&self, setup: &LocalStepSetup, cx: &HostContext) -> Result<S::LocalState, Error> {
        S::prepare_local_state(&self.0, setup, cx).await
    }

    async fn work(&self, local: &mut S::LocalState, cx: &mut Context) -> Result<Morsel, Error> {
        S::work(&self.0, local, cx).await
    }
}
