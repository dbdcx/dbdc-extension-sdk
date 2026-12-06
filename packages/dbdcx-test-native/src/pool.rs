//! The instances of a worker as an engine of the host core: the owner and attached instances, each called on a
//! blocking thread of tokio, so steps on different instances run in parallel.

use std::sync::{Arc, Mutex};

use dbdcx_test_core::coroutine::{Options, Run, run_call_site};
use dbdcx_test_core::{Call, Engine, Error, Transport};
use wasmtime::Result;

use crate::{Instance, ReservedThread, Worker};

/// The owner (instance 0) and the attached instances of a worker.
pub struct Pool<'w> {
    worker: &'w Worker,
    instances: Vec<Arc<Mutex<Instance>>>,
    threads: Vec<ReservedThread>,
    /// Result records and yield flags by instance, fixed after preparing them
    records: Vec<(u32, u32)>,
}

impl<'w> Pool<'w> {
    pub fn new(worker: &'w Worker, attached: usize) -> Result<Self> {
        let mut owner = worker.owner()?;
        let mut instances = Vec::new();
        let mut threads = Vec::new();
        for _ in 0..attached {
            let thread = worker.reserve(&mut owner, 256 * 1024)?;
            instances.push(worker.attach(&thread)?);
            threads.push(thread);
        }
        instances.insert(0, owner);
        let records = instances
            .iter()
            .map(|instance| (instance.result, instance.yield_flag()))
            .collect();
        let instances = instances
            .into_iter()
            .map(|instance| Arc::new(Mutex::new(instance)))
            .collect();
        Ok(Self {
            worker,
            instances,
            threads,
            records,
        })
    }

    /// The yield flags of every instance, for a host thread that sets them.
    pub fn yield_flags(&self) -> Vec<u32> {
        self.records
            .iter()
            .map(|(_, flag)| *flag)
            .filter(|flag| *flag != 0)
            .collect()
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
            self.worker.release(&mut owner, instance, thread)?;
        }
        Ok(())
    }

    /// Plans and runs a call site to its end with the scheduler of the host core, on a tokio runtime of its own.
    pub fn run(&self, transport: &dyn Transport, metadata: &[u8], options: &Options) -> dbdcx_test_core::Result<Run> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()
            .map_err(Error::other)?;
        runtime.block_on(run_call_site(self, self.worker.http(), transport, metadata, options))
    }

    /// Runs a call on an instance on a blocking thread.
    fn call<T: Send + 'static>(
        &self,
        instance: usize,
        call: impl FnOnce(&mut Instance) -> Result<T> + Send + 'static,
    ) -> Call<'_, T> {
        let target = self.instances.get(instance).cloned();
        Box::pin(async move {
            let target = target.ok_or_else(|| Error::new(format!("no instance {instance}")))?;
            tokio::task::spawn_blocking(move || {
                let mut instance = target.lock().map_err(|_| Error::new("an instance panicked"))?;
                call(&mut instance).map_err(Error::other)
            })
            .await
            .map_err(Error::other)?
        })
    }
}

impl Engine for Pool<'_> {
    fn heap(&self) -> &dyn dbdcx_test_core::Heap {
        self.worker.heap()
    }

    fn instances(&self) -> usize {
        self.instances.len()
    }

    fn result_record(&self, instance: usize) -> u32 {
        self.records.get(instance).map_or(0, |(record, _)| *record)
    }

    fn yield_flag(&self, instance: usize) -> u32 {
        self.records.get(instance).map_or(0, |(_, flag)| *flag)
    }

    fn call_step(&self, instance: usize, operation: u32, handle: u32, input: u32, length: u32) -> Call<'_, i32> {
        self.call(instance, move |i| i.call_step(operation, handle, input, length))
    }

    fn alloc(&self, instance: usize, size: u32) -> Call<'_, u32> {
        self.call(instance, move |i| i.call::<u32, u32>("dbdcx_worker_alloc", size))
    }

    fn free(&self, instance: usize, pointer: u32) -> Call<'_, ()> {
        self.call(instance, move |i| i.call::<u32, ()>("dbdcx_worker_free", pointer))
    }

    fn input(&self, instance: usize, handle: u32, length: u32) -> Call<'_, u32> {
        self.call(instance, move |i| {
            i.call::<(u32, u32), u32>("dbdcx_worker_input", (handle, length))
        })
    }
}
