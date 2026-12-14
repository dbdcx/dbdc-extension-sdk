//! The functions capability on wasmtime instances, for tests that do the work of the scheduler themselves. Metadata and
//! resources are the host core's (`dbdcx_test_core::functions`).

use dbdcx_test_core::execution::Phase;
use dbdcx_test_core::functions::Outcome;
pub use dbdcx_test_core::functions::{Kind, with_plan_data};
pub use dbdcx_test_core::interfaces::functions::{scalar_function, table_function};
use dbdcx_test_core::{Function, Resource, ResourceType, Status};
use table_function::{Executor, executor};
use wasmtime::Result;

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

impl Runtime {
    /// Begins to run a table function without inputs on the owner.
    pub fn begin(&self, owner: &mut Instance, metadata: &[u8]) -> Result<(Resource<Executor>, Status)> {
        self.imports().execution()?.begin(Phase::Running {
            scalar: false,
            parallelism: 1,
            inputs: vec![],
        });
        owner.call_with_metadata(executor::RUN, metadata)
    }
}
