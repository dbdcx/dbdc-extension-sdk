//! The instances of a runtime as an engine of the host core: the owner and attached instances, each called on a
//! blocking thread of tokio, so calls on different instances run in parallel.

use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use dbdcx_test_core::functions::Description;
use dbdcx_test_core::scheduler::{Options, Run, plan_call_site, run_call_site, run_planned};
use dbdcx_test_core::{Call, Engine, Error, Host, ResourceTable, Transport, Value};
use wasmtime::Result;

use crate::{Instance, ReservedThread, Runtime, YieldFlag};

/// The owner (instance 0) and the attached instances of a runtime.
pub struct Pool<'w> {
    runtime: &'w Runtime,
    instances: Vec<Arc<Mutex<Instance>>>,
    threads: Vec<ReservedThread>,
    /// By instance
    yield_flags: Vec<YieldFlag>,
    /// The calls that run now
    running: Arc<AtomicUsize>,
}

impl<'w> Pool<'w> {
    pub fn new(runtime: &'w Runtime, attached: usize) -> Result<Self> {
        let mut owner = runtime.owner()?;
        let mut instances = Vec::new();
        let mut threads = Vec::new();
        for index in 1..=attached {
            let thread = runtime.reserve(&mut owner, 256 * 1024)?;
            let mut instance = runtime.attach(&thread)?;
            instance.set_index(index);
            instances.push(instance);
            threads.push(thread);
        }
        instances.insert(0, owner);
        let yield_flags = instances.iter().map(Instance::yield_flag).collect();
        let instances = instances
            .into_iter()
            .map(|instance| Arc::new(Mutex::new(instance)))
            .collect();
        Ok(Self {
            runtime,
            instances,
            threads,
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

    /// Runs the exit path of every reserved thread and joins it.
    pub fn release(self) -> Result<()> {
        let mut instances = self
            .instances
            .into_iter()
            .map(|instance| Arc::try_unwrap(instance).ok().and_then(|m| m.into_inner().ok()))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| wasmtime::format_err!("an instance is still in use"))?;
        let attached = instances.split_off(1);
        let mut owner = instances.pop().ok_or_else(|| wasmtime::format_err!("no owner"))?;
        for (instance, thread) in attached.into_iter().zip(self.threads) {
            self.runtime.release(&mut owner, instance, thread)?;
        }
        Ok(())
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
            imports: self.runtime.imports(),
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
}

impl Engine for Pool<'_> {
    fn heap(&self) -> &dyn dbdcx_test_core::Heap {
        self.runtime.heap()
    }

    fn instances(&self) -> usize {
        self.instances.len()
    }

    fn resources(&self) -> &Mutex<ResourceTable> {
        self.runtime.resources()
    }

    fn call(&self, instance: usize, export: &str, arguments: &[Value]) -> Call<'_, u32> {
        let target = self.instances.get(instance).cloned();
        let (export, arguments, running) = (export.to_owned(), arguments.to_vec(), self.running.clone());
        Box::pin(async move {
            let target = target.ok_or_else(|| Error::new(format!("no instance {instance}")))?;
            tokio::task::spawn_blocking(move || {
                let mut instance = target.lock().map_err(|_| Error::new("an instance panicked"))?;
                running.fetch_add(1, Ordering::SeqCst);
                let result = instance.call_export(&export, &arguments);
                // The cause is what a function of the host refused, or a trap
                let result = result.map_err(|error| Error::new(format!("{error}: {}", error.root_cause())));
                running.fetch_sub(1, Ordering::SeqCst);
                result
            })
            .await
            .map_err(Error::other)?
        })
    }
}
