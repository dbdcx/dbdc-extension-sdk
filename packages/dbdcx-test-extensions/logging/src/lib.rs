//! A function that logs at every level: while it is planned, in `run` and in a worker.

use dbdcx::Error;
use dbdcx::arrow_buffer::Buffer;
use dbdcx::functions::{Description, Function, HostContext, Metadata, Scheduler, Task, Worker};
use dbdcx::log::{debug, info, trace};
use dbdcx::runtime::logging::{Level, log};
use dbdcx_test_extension_common::text_column;

/// Logs the text in its first argument, which must need no escaping in JSON: `info` while it is planned, `warning` in
/// `run`, and `trace` and `error` in its one worker. Emits nothing.
pub struct Log;

impl Function for Log {
    async fn describe_call(metadata: &Metadata, _: &HostContext) -> Result<Description, Error> {
        info!(target: "planning", "for \"{}\"", metadata.string_argument(0)?);
        text_column()
    }

    async fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        let text = metadata.string_argument(0)?;
        log(Level::Warning, "running", &format!(r#"{{"text":"{text}"}}"#));
        scheduler.schedule_task(Task::new(work).constant_state(text)).await?;
        Ok(())
    }
}

async fn work(text: &Buffer, _: &mut Worker) -> Result<Vec<u8>, Error> {
    let text = String::from_utf8_lossy(text);
    trace!(target: "working", "on {text}");
    // The host has no level of its own for it
    debug!(target: "working", "still");
    log(Level::Error, "failed", &format!(r#"{{"text":"{text}","retries":2}}"#));
    Ok(Vec::new())
}

dbdcx::export! {
    table "log" => Log,
}
