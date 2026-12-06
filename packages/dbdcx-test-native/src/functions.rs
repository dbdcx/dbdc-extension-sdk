//! The functions capability on wasmtime instances. Metadata, setups, steps and operations are the host core's
//! (`dbdcx_test_core::functions`).

pub use dbdcx_test_core::functions::{
    Kind, OP_CONSUME, OP_DESCRIBE, OP_DESTROY_LOCAL_STEP_STATE, OP_DESTROY_QUERY, OP_DESTROY_STEP,
    OP_FINISH_LOCAL_STEP_STATE, OP_FINISH_STEP, OP_FIRST_WORK_STEP, OP_PREPARE_LOCAL_STEP_STATE, OP_PREPARE_QUERY,
    OP_PREPARE_STEP, OP_WORK, Step, local_step_setup, parse_step, work_step_setup,
};
use wasmtime::{Result, bail};

use crate::{Instance, Status};

/// The metadata of a call site: the selector, the kind and integer settings.
pub fn metadata(name: &str, kind: Kind, settings: &[(&str, i64)]) -> Vec<u8> {
    dbdcx_test_core::functions::metadata(name, kind, settings).expect("integer settings are valid Arrow")
}

fn expect_handle(status: Status, what: &str) -> Result<u32> {
    match status {
        Status::Done { value, .. } if value != 0 => Ok(value),
        other => bail!("{what}: {other:?}"),
    }
}

fn expect_done(status: Status, what: &str) -> Result<()> {
    match status {
        Status::Done { .. } => Ok(()),
        other => bail!("{what}: {other:?}"),
    }
}

fn next_step(status: Status, what: &str) -> Result<Option<Step>> {
    match status {
        Status::Done { payload, .. } if payload.is_empty() => Ok(None),
        Status::Done { payload, .. } => Ok(Some(parse_step(&payload)?)),
        other => bail!("{what}: {other:?}"),
    }
}

/// The handles of a started call site: its query, its first step and one local of that step.
#[derive(Clone, Copy, Debug)]
pub struct CallSite {
    pub query: u32,
    pub step: u32,
    pub local: u32,
}

impl Instance {
    pub fn prepare_query(&mut self, metadata: &[u8]) -> Result<u32> {
        expect_handle(self.step(OP_PREPARE_QUERY, 0, metadata)?, "prepare-query")
    }

    pub fn first_work_step(&mut self, query: u32) -> Result<Option<Step>> {
        next_step(self.step(OP_FIRST_WORK_STEP, query, &[])?, "first-work-step")
    }

    /// Starts a work step with the given number of planned locals.
    pub fn prepare_step(&mut self, query: u32, step: &Step, parallelism: u32) -> Result<u32> {
        expect_handle(
            self.step(OP_PREPARE_STEP, query, &work_step_setup(step, parallelism))?,
            "prepare-step",
        )
    }

    pub fn prepare_local_step_state(&mut self, step: u32, index: u32) -> Result<u32> {
        expect_handle(
            self.step(OP_PREPARE_LOCAL_STEP_STATE, step, &local_step_setup(index))?,
            "prepare-local-step-state",
        )
    }

    pub fn destroy_local_step_state(&mut self, local: u32) -> Result<()> {
        expect_done(
            self.step(OP_DESTROY_LOCAL_STEP_STATE, local, &[])?,
            "destroy-local-step-state",
        )
    }

    pub fn finish_step(&mut self, step: u32) -> Result<Option<Step>> {
        next_step(self.step(OP_FINISH_STEP, step, &[])?, "finish-step")
    }

    pub fn destroy_step(&mut self, step: u32) -> Result<()> {
        expect_done(self.step(OP_DESTROY_STEP, step, &[])?, "destroy-step")
    }

    pub fn destroy_query(&mut self, query: u32) -> Result<()> {
        expect_done(self.step(OP_DESTROY_QUERY, query, &[])?, "destroy-query")
    }

    /// Sets up a query, its first work step and one local of it.
    pub fn call_site(&mut self, metadata: &[u8]) -> Result<CallSite> {
        let query = self.prepare_query(metadata)?;
        let Some(first) = self.first_work_step(query)? else {
            bail!("the function has no work step");
        };
        let step = self.prepare_step(query, &first, 1)?;
        let local = self.prepare_local_step_state(step, 0)?;
        Ok(CallSite { query, step, local })
    }

    /// Destroys a call site of `call_site`, children first.
    pub fn destroy_call_site(&mut self, site: CallSite) -> Result<()> {
        self.destroy_local_step_state(site.local)?;
        self.destroy_step(site.step)?;
        self.destroy_query(site.query)
    }
}
