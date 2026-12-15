//! The functions capability on wasmtime instances, for tests that do the work of the scheduler themselves. Metadata are
//! the host core's (`dbdcx_test_core::functions`).

use dbdcx_test_core::execution::{Caller, MAIN, Phase};
use dbdcx_test_core::functions::Input;
pub use dbdcx_test_core::functions::{Kind, with_plan_data};
use dbdcx_test_core::{Create, Handle, Status};
use wasmtime::error::Context;
use wasmtime::{Result, bail};

use crate::{Instance, Runtime};

/// The metadata of a call site: the selector and integer settings.
pub fn metadata(name: &str, settings: &[(&str, i64)]) -> Vec<u8> {
    dbdcx_test_core::functions::metadata(name, settings).expect("integer settings are valid Arrow")
}

impl Instance {
    /// Creates the planner of a table function and calls `describe`.
    pub fn describe(&mut self, metadata: &[u8]) -> Result<(Handle, Status)> {
        let planner = self.create(Create::Planner(Kind::Table, metadata.to_vec()))?;
        Ok((planner, self.start(planner)?))
    }
}

/// The number of the only worker of [`Runtime::begin_worker`].
pub const WORKER: Caller = 1;

impl Runtime {
    /// Begins to run a table function with these inputs on an instance.
    pub fn begin(
        &self,
        instance: &mut Instance,
        metadata: &[u8],
        inputs: Vec<(Input, Vec<Vec<u8>>)>,
    ) -> Result<(Handle, Status)> {
        self.imports()
            .execution()?
            .begin(Phase::Running { scalar: false, inputs });
        self.imports().enter(0, MAIN)?;
        let executor = instance.create(Create::Executor(Kind::Table, metadata.to_vec()))?;
        Ok((executor, instance.start(executor)?))
    }

    /// The same for a function that returns a task at once: also begins one worker of the task on the instance.
    pub fn begin_worker(
        &self,
        instance: &mut Instance,
        metadata: &[u8],
        inputs: Vec<(Input, Vec<Vec<u8>>)>,
    ) -> Result<(Handle, Handle, Status)> {
        let (executor, status) = self.begin(instance, metadata, inputs)?;
        let worker = self.create_worker(instance, status)?;
        Ok((executor, worker, instance.start(worker)?))
    }

    /// Creates the first worker of the task that an executor returned, on the instance.
    pub fn create_worker(&self, instance: &mut Instance, status: Status) -> Result<Handle> {
        let Status::Scheduled(task) = status else {
            bail!("expected a task: {status:?}");
        };
        let mut execution = self.imports().execution()?;
        execution.schedule(task)?;
        let new = execution.join().context("the task wants no worker")?;
        drop(execution);
        self.imports().enter(0, new.caller)?;
        instance.create(Create::Worker(new.body, new.state.to_vec()))
    }
}
