//! An engine: the instances of one worker on one shared heap, and their exports.

use crate::abi::{self, OP_CANCEL, OP_RESUME, Status};
use crate::{Error, Heap, Result};

/// The instances of a worker. Instance 0 is the owner; every instance has its own result record and yield flag.
pub trait Engine {
    fn heap(&self) -> &dyn Heap;
    fn instances(&self) -> usize;
    /// Calls `dbdcx_worker_step` on an instance with that instance's result record.
    fn call_step(&mut self, instance: usize, operation: u32, handle: u32, input: u32, length: u32) -> Result<i32>;
    fn result_record(&self, instance: usize) -> u32;
    fn alloc(&mut self, instance: usize, size: u32) -> Result<u32>;
    fn free(&mut self, instance: usize, pointer: u32) -> Result<()>;
    /// The yield flag of an instance, 0 if the worker has none.
    fn yield_flag(&self, instance: usize) -> u32;
}

/// Steps with decoding, payload copies and frees, for every engine.
pub trait EngineExt: Engine {
    /// Runs one operation on a range that is already in the heap, e.g. an input buffer of dbdcx_worker_input.
    fn step_raw(&mut self, instance: usize, operation: u32, handle: u32, input: u32, length: u32) -> Result<Status> {
        let flag = self.yield_flag(instance);
        if flag != 0 {
            self.heap().write_u32(flag, 0)?;
        }
        let status = self.call_step(instance, operation, handle, input, length)?;
        let decoded = abi::decode(self.heap(), self.result_record(instance), status)?;
        if decoded.free != 0 {
            self.free(instance, decoded.free)?;
        }
        Ok(decoded.status)
    }

    /// Runs one operation whose input is copied into the heap for the call. Operations with such inputs (metadata)
    /// must not suspend: the input is freed when the step returns.
    fn step(&mut self, instance: usize, operation: u32, handle: u32, input: &[u8]) -> Result<Status> {
        if input.is_empty() {
            return self.step_raw(instance, operation, handle, 0, 0);
        }
        let length = u32::try_from(input.len()).map_err(Error::other)?;
        let pointer = self.alloc(instance, length)?;
        if pointer == 0 {
            return Err(Error::new("no memory for the operation input"));
        }
        self.heap().write(pointer, input)?;
        let status = self.step_raw(instance, operation, handle, pointer, length);
        self.free(instance, pointer)?;
        let status = status?;
        if status.continuation().is_some() {
            return Err(Error::new("an operation with a copied input suspended"));
        }
        Ok(status)
    }

    fn resume(&mut self, instance: usize, continuation: u32) -> Result<Status> {
        self.step_raw(instance, OP_RESUME, continuation, 0, 0)
    }

    fn cancel(&mut self, instance: usize, continuation: u32) -> Result<Status> {
        self.step_raw(instance, OP_CANCEL, continuation, 0, 0)
    }
}

impl<E: Engine + ?Sized> EngineExt for E {}
