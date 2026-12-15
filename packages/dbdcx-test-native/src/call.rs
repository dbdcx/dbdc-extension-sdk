//! Calls of the functions of resources on a wasmtime instance: synchronous and, for preemption, async. The layout
//! of their results is the host core's (`dbdcx_test_core::canonical`).

use std::sync::atomic::Ordering;

use dbdcx_test_core::functions::Outcome;
use dbdcx_test_core::interfaces::runtime::heap;
use dbdcx_test_core::interfaces::runtime::task_execution::{Worker, WorkerResult, worker};
use dbdcx_test_core::{Function, Resource, ResourceType, Status, Value, address};
use wasmtime::error::Context;
use wasmtime::{Func, Result, Val, ensure};

use crate::Instance;

fn values(arguments: &[Value]) -> Vec<Val> {
    let value = |argument: &Value| match argument {
        Value::I32(value) => Val::I32(*value as i32),
        Value::I64(value) => Val::I64(*value as i64),
    };
    arguments.iter().map(value).collect()
}

/// The result of an export, or 0 if it has none.
fn result(results: &[Val]) -> u32 {
    results.first().and_then(Val::i32).unwrap_or(0) as u32
}

impl Instance {
    /// Prepares the call of an export: looks it up and resets the yield flag.
    fn export(&mut self, name: &str) -> Result<(Func, Vec<Val>)> {
        self.store.data().yield_flag.store(false, Ordering::Relaxed);
        let function = self
            .instance
            .get_func(&mut self.store, name)
            .with_context(|| format!("export {name}"))?;
        let results = vec![Val::I32(0); function.ty(&self.store).results().len()];
        Ok((function, results))
    }

    /// Calls an export with core values.
    pub fn call_export(&mut self, name: &str, arguments: &[Value]) -> Result<u32> {
        let (function, mut results) = self.export(name)?;
        function
            .call(&mut self.store, &values(arguments), &mut results)
            .with_context(|| format!("calling {name}"))?;
        Ok(result(&results))
    }

    async fn call_export_async(&mut self, name: &str, arguments: &[Value]) -> Result<u32> {
        let (function, mut results) = self.export(name)?;
        function
            .call_async(&mut self.store, &values(arguments), &mut results)
            .await
            .with_context(|| format!("calling {name}"))?;
        Ok(result(&results))
    }

    /// Copies bytes into an allocation, which the caller frees or the extension takes over.
    pub fn put(&mut self, bytes: &[u8]) -> Result<u32> {
        let length = u32::try_from(bytes.len())?;
        let address = self.call_export(heap::ALLOC, &[length.into()])?;
        ensure!(address != 0, "no memory in the extension");
        self.heap.write(address, bytes)?;
        Ok(address)
    }

    pub fn free(&mut self, address: u32) -> Result<()> {
        self.call_export(heap::FREE, &[address.into()]).map(|_| ())
    }

    fn lift<T: Outcome>(&self, address: u32) -> Result<Status> {
        Ok(T::lift(&self.heap, address)?.status(&self.heap)?)
    }

    fn outcome<T: Outcome>(&mut self, export: &str, arguments: &[Value]) -> Result<Status> {
        let address = self.call_export(export, arguments)?;
        let status = self.lift::<T>(address);
        if T::OWNS {
            self.call_export(&format!("cabi_post_{export}"), &[address.into()])?;
        }
        status
    }

    /// Creates a resource.
    pub fn construct<R: ResourceType>(&mut self, arguments: &[Value]) -> Result<Resource<R>> {
        let export = format!("{}#[constructor]{}", R::INTERFACE, R::NAME);
        self.call_export(&export, arguments).map(Resource::new)
    }

    /// Drops a resource, which cancels its call.
    pub fn drop<R: ResourceType>(&mut self, resource: Resource<R>) -> Result<()> {
        let address = self.resources.lock().unwrap().remove(&R::id(), resource.handle())?;
        let export = format!("{}#[dtor]{}", R::INTERFACE, R::NAME);
        self.call_export(&export, &[address.into()]).map(|_| ())
    }

    /// Calls a function. A call that failed is an error.
    pub fn start<R: ResourceType, T: Outcome>(
        &mut self,
        function: Function<R, T>,
        resource: Resource<R>,
    ) -> Result<Status> {
        let address = address(&self.resources, resource)?;
        self.outcome::<T>(function.name, &[address])
    }

    /// Continues the call of a function that waits.
    pub fn resume<R: ResourceType, T: Outcome>(
        &mut self,
        function: Function<R, T>,
        resource: Resource<R>,
    ) -> Result<Status> {
        let address = address(&self.resources, resource)?;
        self.outcome::<T>(function.resume, &[address])
    }

    /// Continues a worker that waits for a morsel with a copy of these bytes, or with the end.
    pub fn consume(&mut self, worker: Resource<Worker>, morsel: Option<&[u8]>) -> Result<Status> {
        let address = address(&self.resources, worker)?;
        let (offset, length) = match morsel {
            Some(morsel) => (self.put(morsel)?, morsel.len() as u32),
            None => (0, 0),
        };
        let arguments = [
            address,
            u32::from(morsel.is_some()).into(),
            offset.into(),
            length.into(),
        ];
        self.outcome::<WorkerResult>(worker::CONSUME, &arguments)
    }

    /// Like `start`, as an async call: with epoch interruption the call can be parked and resumed.
    pub async fn start_async<R: ResourceType, T: Outcome>(
        &mut self,
        function: Function<R, T>,
        resource: Resource<R>,
    ) -> Result<Status> {
        let address = address(&self.resources, resource)?;
        let address = self.call_export_async(function.name, &[address]).await?;
        let status = self.lift::<T>(address);
        if T::OWNS {
            self.call_export_async(&format!("cabi_post_{}", function.name), &[address.into()])
                .await?;
        }
        status
    }
}
