//! An engine: the instances of one runtime, each with a memory of its own. Each instance runs one call at a time, but
//! different instances run at the same time: on their own threads natively, in their own Web Workers in browsers. So
//! every call is asynchronous for the host.

use std::future::Future;
use std::pin::Pin;

use crate::Result;
use crate::functions::{Kind, Status};

/// A call into an instance that completes later.
pub type Call<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + 'a>>;

/// A resource of the extension that the host creates.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Create {
    /// Of `scalar-function` or `table-function`, with the metadata
    Planner(Kind, Vec<u8>),
    Executor(Kind, Vec<u8>),
    /// Of `task-execution`, with the body and the state
    Worker(u32, Vec<u8>),
    MorselGenerator(u32, Vec<u8>),
}

/// A resource of the extension on its instance, by a number of the engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Handle(pub u32);

/// The instances of a runtime. The executor is on instance 0; workers are on all of them. Calls that fail, also with a
/// message of the extension, are errors.
pub trait Engine {
    fn instances(&self) -> usize;
    /// Creates a resource on an instance.
    fn create(&self, instance: usize, create: Create) -> Call<'_, Handle>;
    /// Calls the function of a resource: `describe` or `run`.
    fn start(&self, instance: usize, resource: Handle) -> Call<'_, Status>;
    /// Calls its `-resume`.
    fn resume(&self, instance: usize, resource: Handle) -> Call<'_, Status>;
    /// Calls `consume` of a worker.
    fn consume(&self, instance: usize, worker: Handle, morsel: Option<Vec<u8>>) -> Call<'_, Status>;
    /// Drops a resource, which cancels its call.
    fn drop(&self, instance: usize, resource: Handle) -> Call<'_, ()>;
}
