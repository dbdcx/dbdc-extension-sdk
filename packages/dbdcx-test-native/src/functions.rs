//! The functions capability on wasmtime instances, for tests that do the work of the scheduler themselves. Metadata and
//! resources are the host core's (`dbdcx_test_core::functions`).

use dbdcx_test_core::execution::{Caller, MAIN, Phase};
use dbdcx_test_core::functions::{Input, Outcome};
pub use dbdcx_test_core::functions::{Kind, with_plan_data};
pub use dbdcx_test_core::interfaces::functions::{scalar_function, table_function};
use dbdcx_test_core::interfaces::runtime::task_execution::{Worker, worker};
use dbdcx_test_core::{Function, Resource, ResourceType, Status};
use table_function::{Executor, executor};
use wasmtime::error::Context;
use wasmtime::{Result, bail};

use crate::{Instance, Runtime};

/// The metadata of a call site: the selector and integer settings.
pub fn metadata(name: &str, settings: &[(&str, i64)]) -> Vec<u8> {
    dbdcx_test_core::functions::metadata(name, settings).expect("integer settings are valid Arrow")
}

impl Instance {
    /// Creates a planner or an executor with its metadata, which are never freed.
    pub fn with_metadata<R: ResourceType>(&mut self, metadata: &[u8]) -> Result<Resource<R>> {
        let address = self.put(metadata)?;
        self.construct(&[address.into(), (metadata.len() as u32).into()])
    }

    /// Creates a planner or an executor and calls its function.
    pub fn call_with_metadata<R: ResourceType, T: Outcome>(
        &mut self,
        function: Function<R, T>,
        metadata: &[u8],
    ) -> Result<(Resource<R>, Status)> {
        let resource = self.with_metadata(metadata)?;
        Ok((resource, self.start(function, resource)?))
    }
}

/// The number of the only worker of [`Runtime::begin_worker`].
pub const WORKER: Caller = 1;

impl Runtime {
    /// Begins to run a table function with these inputs on the owner.
    pub fn begin(
        &self,
        owner: &mut Instance,
        metadata: &[u8],
        inputs: Vec<(Input, Vec<Vec<u8>>)>,
    ) -> Result<(Resource<Executor>, Status)> {
        self.imports()
            .execution()?
            .begin(Phase::Running { scalar: false, inputs });
        self.imports().enter(0, MAIN)?;
        owner.call_with_metadata(executor::NEXT, metadata)
    }

    /// The same for a function that returns a task at once: also begins one worker of the task on the owner.
    pub fn begin_worker(
        &self,
        owner: &mut Instance,
        metadata: &[u8],
        inputs: Vec<(Input, Vec<Vec<u8>>)>,
    ) -> Result<(Resource<Executor>, Resource<Worker>, Status)> {
        let (executor, status) = self.begin(owner, metadata, inputs)?;
        let worker = self.create_worker(owner, status)?;
        Ok((executor, worker, owner.start(worker::RUN, worker)?))
    }

    /// Creates the first worker of the task that an executor returned, on the owner.
    pub fn create_worker(&self, owner: &mut Instance, status: Status) -> Result<Resource<Worker>> {
        let Status::Scheduled(task) = status else {
            bail!("expected a task: {status:?}");
        };
        let mut execution = self.imports().execution()?;
        execution.schedule(task)?;
        let new = execution.join().context("the task wants no worker")?;
        drop(execution);
        let state = owner.put(&new.state)?;
        self.imports().enter(0, new.worker)?;
        owner.construct(&[new.body.into(), state.into(), (new.state.len() as u32).into()])
    }
}
