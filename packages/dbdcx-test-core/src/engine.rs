//! An engine: the instances of one runtime on one shared heap. Each instance runs one call at a time, but different
//! instances run at the same time: on their own threads natively, in their own Web Workers in browsers. So every call
//! is asynchronous for the host.

use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Mutex;

use crate::canonical::Layout;
use crate::functions::{Outcome, Status};
use crate::interfaces::runtime::heap;
use crate::interfaces::runtime::task_execution::{Worker, WorkerResult, worker};
use crate::interfaces::runtime::types::Buffer;
use crate::resources::{Resource, ResourceTable, ResourceType};
use crate::{Error, Heap, Result};

/// A call into an instance that completes later.
pub type Call<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + 'a>>;

/// An argument of an export.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Value {
    I32(u32),
    I64(u64),
}

impl From<u32> for Value {
    fn from(value: u32) -> Self {
        Self::I32(value)
    }
}

/// The instances of a runtime. The executor is on instance 0, the owner; workers are on all of them.
pub trait Engine {
    fn heap(&self) -> &dyn Heap;
    fn instances(&self) -> usize;
    /// The resources of the runtime, which its instances share.
    fn resources(&self) -> &Mutex<ResourceTable>;
    /// Calls an export of the extension on an idle instance; resolves with its result, or 0 if it has none.
    fn call(&self, instance: usize, export: &str, arguments: &[Value]) -> Call<'_, u32>;
}

/// A function of the resource `R` that may wait, and its `-resume`, which has no arguments: both return `T`.
pub struct Function<R, T> {
    pub name: &'static str,
    pub resume: &'static str,
    types: PhantomData<fn(R) -> T>,
}

impl<R, T> Clone for Function<R, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<R, T> Copy for Function<R, T> {}

impl<R, T> Function<R, T> {
    pub const fn new(name: &'static str, resume: &'static str) -> Self {
        Self {
            name,
            resume,
            types: PhantomData,
        }
    }
}

/// The address of a resource, which its functions get.
pub fn address<R: ResourceType>(resources: &Mutex<ResourceTable>, resource: Resource<R>) -> Result<Value> {
    let table = resources.lock().map_err(|_| Error::new("the resources are poisoned"))?;
    table.address(&R::id(), resource.handle()).map(Value::I32)
}

/// Calls of the functions of resources, with their results read from the heap, for every engine.
#[allow(async_fn_in_trait)]
pub trait EngineExt: Engine {
    /// Creates a resource.
    async fn construct<R: ResourceType>(&self, instance: usize, arguments: &[Value]) -> Result<Resource<R>> {
        let export = format!("{}#[constructor]{}", R::INTERFACE, R::NAME);
        self.call(instance, &export, arguments).await.map(Resource::new)
    }

    /// Drops a resource, which cancels its call.
    async fn drop<R: ResourceType>(&self, instance: usize, resource: Resource<R>) -> Result<()> {
        let address = {
            let mut table = self
                .resources()
                .lock()
                .map_err(|_| Error::new("the resources are poisoned"))?;
            table.remove(&R::id(), resource.handle())?
        };
        let export = format!("{}#[dtor]{}", R::INTERFACE, R::NAME);
        self.call(instance, &export, &[address.into()]).await.map(|_| ())
    }

    /// Calls a function. The status has a copy of the result.
    async fn start<R: ResourceType, T: Outcome>(
        &self,
        instance: usize,
        function: Function<R, T>,
        resource: Resource<R>,
    ) -> Result<Status> {
        let address = address(self.resources(), resource)?;
        self.outcome::<T>(instance, function.name, &[address]).await
    }

    /// Continues the call of a function that waits, on the same instance.
    async fn resume<R: ResourceType, T: Outcome>(
        &self,
        instance: usize,
        function: Function<R, T>,
        resource: Resource<R>,
    ) -> Result<Status> {
        let address = address(self.resources(), resource)?;
        self.outcome::<T>(instance, function.resume, &[address]).await
    }

    /// Continues a worker that waits for a morsel with the next one, in its memory, or with the end.
    async fn consume(&self, instance: usize, worker: Resource<Worker>, morsel: Option<Buffer>) -> Result<Status> {
        let address = address(self.resources(), worker)?;
        let Buffer { offset, length } = morsel.unwrap_or(Buffer { offset: 0, length: 0 });
        let arguments = [
            address,
            u32::from(morsel.is_some()).into(),
            offset.into(),
            length.into(),
        ];
        self.outcome::<WorkerResult>(instance, worker::CONSUME, &arguments)
            .await
    }

    async fn outcome<T: Outcome>(&self, instance: usize, export: &str, arguments: &[Value]) -> Result<Status> {
        let address = self.call(instance, export, arguments).await?;
        let status = T::lift(self.heap(), address).and_then(|outcome| outcome.status(self.heap()));
        if <T as Layout>::OWNS {
            self.call(instance, &format!("cabi_post_{export}"), &[address.into()])
                .await?;
        }
        status
    }

    /// Copies bytes into an allocation, which the caller frees or the extension takes over.
    async fn put(&self, instance: usize, bytes: &[u8]) -> Result<u32> {
        let length = u32::try_from(bytes.len()).map_err(Error::other)?;
        let address = self.call(instance, heap::ALLOC, &[length.into()]).await?;
        if address == 0 {
            return Err(Error::new("no memory in the extension"));
        }
        self.heap().write(address, bytes)?;
        Ok(address)
    }

    async fn free(&self, instance: usize, address: u32) -> Result<()> {
        self.call(instance, heap::FREE, &[address.into()]).await.map(|_| ())
    }
}

impl<E: Engine + ?Sized> EngineExt for E {}
