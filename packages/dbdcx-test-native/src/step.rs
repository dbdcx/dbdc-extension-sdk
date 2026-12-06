//! Steps of the step ABI on wasmtime instances: synchronous calls and, for preemption, async calls. Decoding is the
//! host core's (`dbdcx_test_core::abi`).

use dbdcx_test_core::abi::{self, OP_CANCEL, OP_RESUME};
use wasmtime::{Result, ensure};

use crate::{Instance, Status};

impl Instance {
    /// Copies an operation input into an allocation of the guest, which the caller frees when the operation ended.
    pub fn put_input(&mut self, input: &[u8]) -> Result<(u32, u32)> {
        if input.is_empty() {
            return Ok((0, 0));
        }
        let length = u32::try_from(input.len())?;
        let pointer = self.call::<u32, u32>("dbdcx_worker_alloc", length)?;
        ensure!(pointer != 0, "no memory for the operation input");
        self.heap.write(pointer, input)?;
        Ok((pointer, length))
    }

    fn reset_yield_flag(&self) -> Result<()> {
        if self.yield_flag != 0 {
            self.heap.write_u32(self.yield_flag, 0)?;
        }
        Ok(())
    }

    /// Runs one operation whose input is copied into the heap for the call. An operation with an input must not
    /// suspend here, because the input is freed when the step returns; use `put_input` and `step_raw` for those.
    pub fn step(&mut self, operation: u32, handle: u32, input: &[u8]) -> Result<Status> {
        let (pointer, length) = self.put_input(input)?;
        let status = self.step_raw(operation, handle, pointer, length);
        if pointer != 0 {
            self.call::<u32, ()>("dbdcx_worker_free", pointer)?;
        }
        let status = status?;
        ensure!(
            pointer == 0 || status.continuation().is_none(),
            "an operation with a copied input suspended"
        );
        Ok(status)
    }

    /// Calls dbdcx_worker_step with this instance's result record and returns the raw status.
    pub(crate) fn call_step(&mut self, operation: u32, handle: u32, input: u32, length: u32) -> Result<i32> {
        self.reset_yield_flag()?;
        self.call::<(u32, u32, u32, u32, u32), i32>(
            "dbdcx_worker_step",
            (operation, handle, input, length, self.result),
        )
    }

    /// Runs one operation on a range that is already in the heap, e.g. an input buffer of dbdcx_worker_input.
    pub fn step_raw(&mut self, operation: u32, handle: u32, input: u32, length: u32) -> Result<Status> {
        let status = self.call_step(operation, handle, input, length)?;
        let decoded = abi::decode(&self.heap, self.result, status)?;
        if decoded.free != 0 {
            self.call::<u32, ()>("dbdcx_worker_free", decoded.free)?;
        }
        Ok(decoded.status)
    }

    pub fn resume(&mut self, continuation: u32) -> Result<Status> {
        self.step_raw(OP_RESUME, continuation, 0, 0)
    }

    pub fn cancel(&mut self, continuation: u32) -> Result<Status> {
        self.step_raw(OP_CANCEL, continuation, 0, 0)
    }

    /// Like `step_raw`, as an async call: with epoch interruption the step can be parked and resumed.
    pub async fn step_async(&mut self, operation: u32, handle: u32, input: u32, length: u32) -> Result<Status> {
        self.reset_yield_flag()?;
        let step = self
            .instance
            .get_typed_func::<(u32, u32, u32, u32, u32), i32>(&mut self.store, "dbdcx_worker_step")?;
        let status = step
            .call_async(&mut self.store, (operation, handle, input, length, self.result))
            .await?;
        let decoded = abi::decode(&self.heap, self.result, status)?;
        if decoded.free != 0 {
            let free = self
                .instance
                .get_typed_func::<u32, ()>(&mut self.store, "dbdcx_worker_free")?;
            free.call_async(&mut self.store, decoded.free).await?;
        }
        Ok(decoded.status)
    }
}
