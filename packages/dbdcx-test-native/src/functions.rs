//! The functions capability on wasmtime instances, for table functions whose calls outside the morsels do not wait. Metadata
//! and resources are the host core's (`dbdcx_test_core::functions`).

use dbdcx_test_core::functions::Outcome;
pub use dbdcx_test_core::functions::{Kind, input_step_arguments, with_plan_data};
pub use dbdcx_test_core::interfaces::functions::{scalar_function, table_function};
use dbdcx_test_core::{Function, Resource, ResourceType};
use table_function::{AnnouncedStep, Executor, WorkStep, WorkStepLocal, executor, work_step, work_step_local};
use wasmtime::{Result, bail};

use crate::Instance;

/// The metadata of a call site: the selector and integer settings.
pub fn metadata(name: &str, settings: &[(&str, i64)]) -> Vec<u8> {
    dbdcx_test_core::functions::metadata(name, settings).expect("integer settings are valid Arrow")
}

/// A started call site: its executor, its first work step and one local of that step.
#[derive(Clone, Copy, Debug)]
pub struct CallSite {
    pub executor: Resource<Executor>,
    pub step: Resource<WorkStep>,
    pub local: Resource<WorkStepLocal>,
}

impl Instance {
    /// Creates a resource with the metadata in the heap and completes a function of it, e.g. `executor::PREPARE`.
    pub fn with_metadata<R: ResourceType, T: Outcome>(
        &mut self,
        function: Function<R, T>,
        metadata: &[u8],
    ) -> Result<(Resource<R>, T::Done)> {
        let address = self.put(metadata)?;
        let resource = self.construct(&[address.into(), (metadata.len() as u32).into()])?;
        let done = self.complete(function, resource, &[]);
        self.free(address)?;
        Ok((resource, done?))
    }

    pub fn prepare_executor(&mut self, metadata: &[u8]) -> Result<Resource<Executor>> {
        let (executor, ()) = self.with_metadata(executor::PREPARE, metadata)?;
        Ok(executor)
    }

    /// Creates and prepares a local of a work step.
    pub fn prepare_work_local(&mut self, step: Resource<WorkStep>, index: u32) -> Result<Resource<WorkStepLocal>> {
        let local = self.create(work_step::CREATE_LOCAL, step, &[index.into()])?;
        self.complete(work_step_local::PREPARE, local, &[])?;
        Ok(local)
    }

    /// Sets up an executor, its first work step and one local of it.
    pub fn call_site(&mut self, metadata: &[u8]) -> Result<CallSite> {
        let executor = self.prepare_executor(metadata)?;
        let Some(AnnouncedStep { step, .. }) = self.complete(executor::BEGIN_WORK, executor, &[])? else {
            bail!("the function has no work step");
        };
        self.complete(work_step::PREPARE, step, &[1.into()])?;
        let local = self.prepare_work_local(step, 0)?;
        Ok(CallSite { executor, step, local })
    }

    /// Drops a call site of `call_site`, children first.
    pub fn drop_call_site(&mut self, site: CallSite) -> Result<()> {
        self.drop(site.local)?;
        self.drop(site.step)?;
        self.drop(site.executor)
    }
}
