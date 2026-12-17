//! The instances of a runtime as an engine of the host core, each called on a blocking thread of tokio, so calls on
//! different instances run in parallel.

use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use dbdcx_test_core::functions::Description;
use dbdcx_test_core::scheduler::{Options, Run, plan_call_site, run_call_site, run_planned};
use dbdcx_test_core::{Call, Create, Engine, Error, Handle, Host, Imports, Status, Transport};
use wasmtime::Result;

use crate::{Instance, Runtime, YieldFlag};

/// Compatibility for callers that name the lifetime of the borrowed runtime.
pub type Pool<'w> = InstancePool;

/// A pool owns its instances and their shared imports, so it can outlive the compiler.
pub struct InstancePool {
    imports: Arc<Imports>,
    instances: Vec<Arc<Mutex<Instance>>>,
    /// By instance
    yield_flags: Vec<YieldFlag>,
    /// The calls that run now
    running: Arc<AtomicUsize>,
}

impl InstancePool {
    /// A pool of the first instance and `others` more.
    pub fn new(runtime: &Runtime, others: usize) -> Result<Self> {
        let mut instances = Vec::new();
        for index in 0..=others {
            let mut instance = runtime.instance()?;
            instance.set_index(index);
            instances.push(instance);
        }
        let yield_flags = instances.iter().map(Instance::yield_flag).collect();
        let instances = instances
            .into_iter()
            .map(|instance| Arc::new(Mutex::new(instance)))
            .collect();
        Ok(Self {
            imports: runtime.imports.clone(),
            instances,
            yield_flags,
            running: Arc::default(),
        })
    }

    /// The yield flags of every instance, for a host thread that sets them.
    pub fn yield_flags(&self) -> Vec<YieldFlag> {
        self.yield_flags.clone()
    }

    /// The number of calls that run now, each on an instance of its own.
    pub fn running(&self) -> Arc<AtomicUsize> {
        self.running.clone()
    }

    /// Runs a future of the scheduler of the host core on a tokio runtime of its own.
    fn block_on<T>(&self, future: impl Future<Output = dbdcx_test_core::Result<T>>) -> dbdcx_test_core::Result<T> {
        let tokio = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()
            .map_err(Error::other)?;
        tokio.block_on(future)
    }

    fn host<'a>(&'a self, transport: &'a dyn Transport) -> Host<'a> {
        Host {
            engine: self,
            imports: &self.imports,
            transport,
        }
    }

    /// Plans and runs a call site to its end.
    pub fn run(&self, transport: &dyn Transport, metadata: &[u8], options: &Options) -> dbdcx_test_core::Result<Run> {
        self.block_on(run_call_site(self.host(transport), metadata, options))
    }

    /// Only plans a call site, e.g. to change what it reads before [`run_planned`](Self::run_planned).
    pub fn plan(
        &self,
        transport: &dyn Transport,
        metadata: &[u8],
        options: &Options,
    ) -> dbdcx_test_core::Result<Description> {
        self.block_on(plan_call_site(self.host(transport), metadata, options))
    }

    /// Runs a call site that was planned before.
    pub fn run_planned(
        &self,
        transport: &dyn Transport,
        description: Description,
        metadata: &[u8],
        options: &Options,
    ) -> dbdcx_test_core::Result<Run> {
        self.block_on(run_planned(self.host(transport), description, metadata, options))
    }

    /// Calls an instance on a blocking thread of tokio.
    fn on<T: Send + 'static>(
        &self,
        instance: usize,
        call: impl FnOnce(&mut Instance) -> Result<T> + Send + 'static,
    ) -> Call<'_, T> {
        let (target, running) = (self.instances.get(instance).cloned(), self.running.clone());
        Box::pin(async move {
            let target = target.ok_or_else(|| Error::new(format!("no instance {instance}")))?;
            tokio::task::spawn_blocking(move || {
                let mut instance = target.lock().map_err(|_| Error::new("an instance panicked"))?;
                running.fetch_add(1, Ordering::SeqCst);
                let result = call(&mut instance);
                // The cause is what a function of the host refused, or a trap; a failure of the extension is its own cause
                let result = result.map_err(|error| match error.root_cause().to_string() {
                    _ if error.downcast_ref::<wasmtime::WasmBacktrace>().is_some() => Error::new(format!("{error:#}")),
                    cause if cause == error.to_string() => Error(cause),
                    cause => Error::new(format!("{error}: {cause}")),
                });
                running.fetch_sub(1, Ordering::SeqCst);
                result
            })
            .await
            .map_err(Error::other)?
        })
    }
}

impl Engine for InstancePool {
    fn instances(&self) -> usize {
        self.instances.len()
    }

    fn create(&self, instance: usize, create: Create) -> Call<'_, Handle> {
        self.on(instance, move |target| target.create(create))
    }

    fn start(&self, instance: usize, resource: Handle) -> Call<'_, Status> {
        self.on(instance, move |target| target.start(resource))
    }

    fn resume(&self, instance: usize, resource: Handle) -> Call<'_, Status> {
        self.on(instance, move |target| target.resume(resource))
    }

    fn drop(&self, instance: usize, resource: Handle) -> Call<'_, ()> {
        self.on(instance, move |target| target.drop(resource))
    }
}
