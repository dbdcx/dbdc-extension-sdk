//! An engine: the instances of one worker on one shared heap. Each instance runs one call at a time, but different
//! instances run at the same time: on their own threads natively, in their own Web Workers in browsers. So every call
//! is asynchronous for the host.

use std::future::Future;
use std::pin::Pin;

use crate::abi::{self, OP_CANCEL, OP_RESUME, Status};
use crate::{Error, Heap, Result};

/// A call into an instance that completes later.
pub type Call<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + 'a>>;

/// The instances of a worker. Instance 0 is the owner; every instance has its own result record and yield flag.
pub trait Engine {
    fn heap(&self) -> &dyn Heap;
    fn instances(&self) -> usize;
    fn result_record(&self, instance: usize) -> u32;
    /// The yield flag of an instance, 0 if the worker has none.
    fn yield_flag(&self, instance: usize) -> u32;
    /// Calls `dbdcx_worker_step` on an idle instance with that instance's result record; resolves with the status.
    fn call_step(&self, instance: usize, operation: u32, handle: u32, input: u32, length: u32) -> Call<'_, i32>;
    fn alloc(&self, instance: usize, size: u32) -> Call<'_, u32>;
    fn free(&self, instance: usize, pointer: u32) -> Call<'_, ()>;
    /// Calls `dbdcx_worker_input`: resolves with the input buffer of an idle handle, or 0.
    fn input(&self, instance: usize, handle: u32, length: u32) -> Call<'_, u32>;
}

/// Steps with decoding, payload copies and frees, for every engine.
#[allow(async_fn_in_trait)]
pub trait EngineExt: Engine {
    /// Runs one operation on a range that is already in the heap, e.g. an input buffer of dbdcx_worker_input.
    async fn step_raw(&self, instance: usize, operation: u32, handle: u32, input: u32, length: u32) -> Result<Status> {
        let flag = self.yield_flag(instance);
        if flag != 0 {
            self.heap().write_u32(flag, 0)?;
        }
        let status = self.call_step(instance, operation, handle, input, length).await?;
        let decoded = abi::decode(self.heap(), self.result_record(instance), status)?;
        if decoded.free != 0 {
            self.free(instance, decoded.free).await?;
        }
        Ok(decoded.status)
    }

    /// Copies an operation input into an allocation that the caller frees when the operation ended. Returns the pointer
    /// and the length.
    async fn put_input(&self, instance: usize, input: &[u8]) -> Result<(u32, u32)> {
        if input.is_empty() {
            return Ok((0, 0));
        }
        let length = u32::try_from(input.len()).map_err(Error::other)?;
        let pointer = self.alloc(instance, length).await?;
        if pointer == 0 {
            return Err(Error::new("no memory for the operation input"));
        }
        self.heap().write(pointer, input)?;
        Ok((pointer, length))
    }

    /// Runs one operation that does not suspend; its input is copied into the heap for the call. [`Host::complete`]
    /// runs the ones that may suspend.
    ///
    /// [`Host::complete`]: crate::Host::complete
    async fn step(&self, instance: usize, operation: u32, handle: u32, input: &[u8]) -> Result<Status> {
        if input.is_empty() {
            return self.step_raw(instance, operation, handle, 0, 0).await;
        }
        let (pointer, length) = self.put_input(instance, input).await?;
        let status = self.step_raw(instance, operation, handle, pointer, length).await;
        self.free(instance, pointer).await?;
        let status = status?;
        if status.continuation().is_some() {
            return Err(Error::new("an operation with a copied input suspended"));
        }
        Ok(status)
    }

    async fn resume(&self, instance: usize, continuation: u32) -> Result<Status> {
        self.step_raw(instance, OP_RESUME, continuation, 0, 0).await
    }

    async fn cancel(&self, instance: usize, continuation: u32) -> Result<Status> {
        self.step_raw(instance, OP_CANCEL, continuation, 0, 0).await
    }
}

impl<E: Engine + ?Sized> EngineExt for E {}
