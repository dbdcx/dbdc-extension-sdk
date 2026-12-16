//! A function that does not cooperate.

use dbdcx::Error;
use dbdcx::arrow_buffer::Buffer;
use dbdcx::functions::{Description, Function, HostContext, Metadata, Scheduler, Task, Worker};
use dbdcx_test_extension_common::{emit_text, spin_until_yield_requested, text_column};

/// Ignores cooperation: it spins until the host wants its thread back, without ever suspending, then emits `released`.
/// Only preemption lets anything else run on its thread meanwhile.
pub struct SpinUntilFlag;

impl Function for SpinUntilFlag {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        text_column()
    }

    async fn run(_: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        scheduler.schedule_task(Task::new(spin).produces_output()).await?;
        Ok(())
    }
}

async fn spin(_: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    spin_until_yield_requested(worker);
    emit_text(worker, "released").await?;
    Ok(Vec::new())
}

dbdcx::export! {
    table "spin_until_flag" => SpinUntilFlag,
}
