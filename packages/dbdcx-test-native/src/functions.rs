//! The functions capability on wasmtime instances, for functions whose calls outside the morsels do not wait. Metadata
//! and resources are the host core's (`dbdcx_test_core::functions`).

use dbdcx_test_core::functions::Outcome;
pub use dbdcx_test_core::functions::{
    AnnouncedStep, InputStep, InputStepLocal, Kind, Operator, PlannedCall, WorkStep, WorkStepLocal, input_step,
    input_step_arguments, input_step_local, operator, planned_call, scalar_step, scalar_step_local, with_plan_data,
    work_step, work_step_local,
};
use dbdcx_test_core::{Function, Resource, ResourceType};
use wasmtime::{Result, bail};

use crate::Instance;

/// The metadata of a call site: the selector, the kind and integer settings.
pub fn metadata(name: &str, kind: Kind, settings: &[(&str, i64)]) -> Vec<u8> {
    dbdcx_test_core::functions::metadata(name, kind, settings).expect("integer settings are valid Arrow")
}

/// A started call site: its operator, its first work step and one local of that step.
#[derive(Clone, Copy, Debug)]
pub struct CallSite {
    pub operator: Resource<Operator>,
    pub step: Resource<WorkStep>,
    pub local: Resource<WorkStepLocal>,
}

impl Instance {
    /// Creates a resource with the metadata in the heap and completes a function of it, e.g. `operator::PREPARE`.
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

    pub fn prepare_operator(&mut self, metadata: &[u8]) -> Result<Resource<Operator>> {
        let (operator, ()) = self.with_metadata(operator::PREPARE, metadata)?;
        Ok(operator)
    }

    /// Creates and prepares a local of a work step.
    pub fn prepare_work_local(&mut self, step: Resource<WorkStep>, index: u32) -> Result<Resource<WorkStepLocal>> {
        let local = self.create(work_step::CREATE_LOCAL, step, &[index.into()])?;
        self.complete(work_step_local::PREPARE, local, &[])?;
        Ok(local)
    }

    /// Sets up an operator, its first work step and one local of it.
    pub fn call_site(&mut self, metadata: &[u8]) -> Result<CallSite> {
        let operator = self.prepare_operator(metadata)?;
        let Some(AnnouncedStep { step, .. }) = self.complete(operator::BEGIN_WORK, operator, &[])? else {
            bail!("the function has no work step");
        };
        self.complete(work_step::PREPARE, step, &[1.into()])?;
        let local = self.prepare_work_local(step, 0)?;
        Ok(CallSite { operator, step, local })
    }

    /// Drops a call site of `call_site`, children first.
    pub fn drop_call_site(&mut self, site: CallSite) -> Result<()> {
        self.drop(site.local)?;
        self.drop(site.step)?;
        self.drop(site.operator)
    }
}
