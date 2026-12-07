//! An engine: the instances of one runtime on one shared heap. Each instance runs one call at a time, but different
//! instances run at the same time: on their own threads natively, in their own Web Workers in browsers. So every call
//! is asynchronous for the host.

use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Mutex;

use crate::canonical::{Layout, Lift};
use crate::functions::{Outcome, Status};
use crate::interfaces::runtime::heap;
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

/// The instances of a runtime. Instance 0 is the owner; every instance has its own yield flag.
pub trait Engine {
    fn heap(&self) -> &dyn Heap;
    fn instances(&self) -> usize;
    /// The resources of the runtime, which its instances share.
    fn resources(&self) -> &Mutex<ResourceTable>;
    /// The address of the yield flag of an instance.
    fn yield_flag(&self, instance: usize) -> u32;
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

/// A function of the resource `P` that creates a child of it, a `C`. It does not wait.
pub struct Create<P, C> {
    pub name: &'static str,
    types: PhantomData<fn(P) -> C>,
}

impl<P, C> Clone for Create<P, C> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<P, C> Copy for Create<P, C> {}

impl<P, C> Create<P, C> {
    pub const fn new(name: &'static str) -> Self {
        Self {
            name,
            types: PhantomData,
        }
    }
}

/// Another function of the resource `R`, which returns `T` at once.
pub struct Method<R, T> {
    pub name: &'static str,
    types: PhantomData<fn(R) -> T>,
}

impl<R, T> Clone for Method<R, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<R, T> Copy for Method<R, T> {}

impl<R, T> Method<R, T> {
    pub const fn new(name: &'static str) -> Self {
        Self {
            name,
            types: PhantomData,
        }
    }
}

/// The address of a resource, for its functions, before their other arguments.
pub fn with_self<R: ResourceType>(
    resources: &Mutex<ResourceTable>,
    resource: Resource<R>,
    arguments: &[Value],
) -> Result<Vec<Value>> {
    let table = resources.lock().map_err(|_| Error::new("the resources are poisoned"))?;
    let address = table.address(&R::id(), resource.handle())?;
    Ok([&[address.into()], arguments].concat())
}

/// Calls of the functions of resources, with their results read from the heap, for every engine.
#[allow(async_fn_in_trait)]
pub trait EngineExt: Engine {
    /// Creates a resource that has no parent.
    async fn construct<R: ResourceType>(&self, instance: usize, arguments: &[Value]) -> Result<Resource<R>> {
        let export = format!("{}#[constructor]{}", R::INTERFACE, R::NAME);
        self.call(instance, &export, arguments).await.map(Resource::new)
    }

    /// Creates a child of a resource.
    async fn create<P: ResourceType, C>(
        &self,
        instance: usize,
        create: Create<P, C>,
        parent: Resource<P>,
        arguments: &[Value],
    ) -> Result<Resource<C>> {
        let arguments = with_self(self.resources(), parent, arguments)?;
        self.call(instance, create.name, &arguments).await.map(Resource::new)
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

    /// Calls a function that returns at once; its result owns nothing.
    async fn method<R: ResourceType, T: Lift>(
        &self,
        instance: usize,
        method: Method<R, T>,
        resource: Resource<R>,
        arguments: &[Value],
    ) -> Result<T> {
        let arguments = with_self(self.resources(), resource, arguments)?;
        let address = self.call(instance, method.name, &arguments).await?;
        T::lift(self.heap(), address)
    }

    /// Calls a function. The status has a copy of output and documents.
    async fn start<R: ResourceType, T: Outcome>(
        &self,
        instance: usize,
        function: Function<R, T>,
        resource: Resource<R>,
        arguments: &[Value],
    ) -> Result<Status<T::Done>> {
        let arguments = with_self(self.resources(), resource, arguments)?;
        self.outcome::<T>(instance, function.name, &arguments).await
    }

    /// Continues the call of a function that waits, or whose output the host has taken.
    async fn resume<R: ResourceType, T: Outcome>(
        &self,
        instance: usize,
        function: Function<R, T>,
        resource: Resource<R>,
    ) -> Result<Status<T::Done>> {
        let arguments = with_self(self.resources(), resource, &[])?;
        self.outcome::<T>(instance, function.resume, &arguments).await
    }

    async fn outcome<T: Outcome>(&self, instance: usize, export: &str, arguments: &[Value]) -> Result<Status<T::Done>> {
        self.heap().write_u32(self.yield_flag(instance), 0)?;
        let address = self.call(instance, export, arguments).await?;
        let status = T::lift(self.heap(), address).and_then(|outcome| outcome.status(self.heap()));
        if <T as Layout>::OWNS {
            self.call(instance, &format!("cabi_post_{export}"), &[address.into()])
                .await?;
        }
        status
    }

    /// Copies a document into an allocation, which the caller frees.
    async fn put(&self, instance: usize, document: &[u8]) -> Result<u32> {
        let length = u32::try_from(document.len()).map_err(Error::other)?;
        let address = self.call(instance, heap::ALLOC, &[length.into()]).await?;
        if address == 0 {
            return Err(Error::new("no memory for a document"));
        }
        self.heap().write(address, document)?;
        Ok(address)
    }

    async fn free(&self, instance: usize, address: u32) -> Result<()> {
        self.call(instance, heap::FREE, &[address.into()]).await.map(|_| ())
    }
}

impl<E: Engine + ?Sized> EngineExt for E {}
