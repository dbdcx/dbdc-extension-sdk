//! Scalar functions: the trait that authors implement, and functions with their types erased for the interfaces. They
//! have one step, without a state of its own.

use std::any::Any;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{Field, Schema};

use super::model::{Description, LocalStepSetup, Metadata, RESULT, read_batch, write_stream};
use super::step::no_state;
use super::{HostContext, Reporter};
use crate::runtime::Error;
use crate::runtime::task::Operation;

/// A scalar function: one value per row. `Self` is the operator state, as in [`Function`](super::Function), e.g. with a
/// model. Every local uses it at the same time. Registered with `scalar "name" => Type` in [`export!`](crate::export).
pub trait ScalarFunction: Sized + Send + Sync + 'static {
    /// What a local keeps between batches, e.g. a parser or a scratch buffer; `()` for none. A local evaluates one
    /// batch at a time, so its state needs no locks, also across awaits. The host chooses the locals and their batches,
    /// so results must not depend on them.
    type LocalState: Send + 'static;

    /// Planning one call, like `Function::describe_call`: [`Description::scalar`] with the type of the result. Its
    /// `inputs` can have one descriptor, `InputDescriptor::pipelined().serial()`, to evaluate one batch at a time.
    fn describe_call(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<Description, Error>> + Send;

    /// The operator state, like `Function::prepare_operator`.
    fn prepare_operator(metadata: &Metadata, cx: &HostContext) -> impl Future<Output = Result<Self, Error>> + Send;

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

/// The operator of a scalar function with its type erased.
pub(super) trait AnyScalar: Send + Sync {
    fn prepare_local_state(self: Arc<Self>, setup: LocalStepSetup) -> Operation<Box<dyn Any + Send>>;
    /// Returns an Arrow stream with the results.
    fn evaluate<'a>(
        &'a self,
        local: &'a mut (dyn Any + Send),
        input: &'a [u8],
        cx: &'a mut Reporter,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, Error>> + Send + 'a>>;
    fn finish_local_state<'a>(
        &'a self,
        local: &'a mut (dyn Any + Send),
        cx: &'a mut Reporter,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;
}

pub(super) struct Scalar<S>(pub(super) S);

fn local_state<S: ScalarFunction>(local: &mut (dyn Any + Send)) -> Result<&mut S::LocalState, Error> {
    local
        .downcast_mut::<S::LocalState>()
        .ok_or_else(|| Error::new("the local belongs to another function"))
}

impl<S: ScalarFunction> AnyScalar for Scalar<S> {
    fn prepare_local_state(self: Arc<Self>, setup: LocalStepSetup) -> Operation<Box<dyn Any + Send>> {
        Box::pin(async move {
            let local = self.0.prepare_local_state(&setup, &HostContext::default()).await?;
            Ok(Box::new(local) as Box<dyn Any + Send>)
        })
    }

    fn evaluate<'a>(
        &'a self,
        local: &'a mut (dyn Any + Send),
        input: &'a [u8],
        cx: &'a mut Reporter,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, Error>> + Send + 'a>> {
        Box::pin(async move {
            let local = local_state::<S>(local)?;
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
            write_stream(&output.schema(), Some(&output))
        })
    }

    fn finish_local_state<'a>(
        &'a self,
        local: &'a mut (dyn Any + Send),
        cx: &'a mut Reporter,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async move { self.0.finish_local_state(local_state::<S>(local)?, cx).await })
    }
}
