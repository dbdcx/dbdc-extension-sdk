//! The functions capability on wasmtime instances. Metadata, steps and operations are the host core's
//! (`dbdcx_testhost_core::functions`).

pub use dbdcx_testhost_core::functions::{
    Kind, OP_CONSUME, OP_CREATE_LOCAL, OP_CREATE_SHARED, OP_DESCRIBE, OP_DROP_LOCAL, OP_DROP_SHARED, OP_FINISH_LOCAL,
    OP_FINISH_STEP, OP_START, OP_WORK, Step, StepKind, parse_step,
};
use wasmtime::error::Context;
use wasmtime::{Result, bail};

use crate::{Instance, Status};

/// The metadata of a call site: the selector, the kind and integer settings.
pub fn metadata(name: &str, kind: Kind, settings: &[(&str, i64)]) -> Vec<u8> {
    dbdcx_testhost_core::functions::metadata(name, kind, settings).expect("integer settings are valid Arrow")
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

impl Instance {
    pub fn create_shared(&mut self, metadata: &[u8]) -> Result<u32> {
        expect_handle(self.step(OP_CREATE_SHARED, 0, metadata)?, "create-shared")
    }

    pub fn start(&mut self, shared: u32) -> Result<Step> {
        let (_, payload, _) = self.step(OP_START, shared, &[])?.done().context("start")?;
        Ok(parse_step(&payload)?)
    }

    pub fn create_local(&mut self, shared: u32, step: u32, metadata: &[u8]) -> Result<u32> {
        let mut input = Vec::with_capacity(8 + metadata.len());
        input.extend(step.to_le_bytes());
        input.extend(0u32.to_le_bytes());
        input.extend(metadata);
        expect_handle(self.step(OP_CREATE_LOCAL, shared, &input)?, "create-local")
    }

    pub fn finish_step(&mut self, shared: u32, step: u32) -> Result<Option<Step>> {
        let (_, payload, _) = self
            .step_raw(OP_FINISH_STEP, shared, step, 0)?
            .done()
            .context("finish-step")?;
        if payload.is_empty() {
            Ok(None)
        } else {
            Ok(Some(parse_step(&payload)?))
        }
    }

    pub fn drop_local(&mut self, local: u32) -> Result<()> {
        expect_done(self.step(OP_DROP_LOCAL, local, &[])?, "drop-local")
    }

    pub fn drop_shared(&mut self, shared: u32) -> Result<()> {
        expect_done(self.step(OP_DROP_SHARED, shared, &[])?, "drop-shared")
    }
}
