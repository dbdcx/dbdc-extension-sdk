//! What the functions that an extension imports work on, for every engine. The engine calls the tables with the
//! arguments of its bindings; `dbdcx:runtime/scheduler` is up to it, as it knows its instances.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard};

use crate::execution::{Caller, ExecutionTable, MAIN};
use crate::types::{LogEvent, LogLevel};
use crate::{Error, ExternalSourceTable, HttpTable, Result, SecretTable};

/// The tables of a runtime, and who runs on each of its instances.
#[derive(Default)]
pub struct Imports {
    pub http: Mutex<HttpTable>,
    pub secrets: Mutex<SecretTable>,
    pub external_sources: Mutex<ExternalSourceTable>,
    pub execution: Mutex<ExecutionTable>,
    /// What the extension logged (`dbdcx:runtime/logging`), in order
    pub logs: Mutex<Vec<LogEvent>>,
    /// Who runs on each instance; the executor if nobody said so
    callers: Mutex<HashMap<usize, Caller>>,
}

fn lock<T>(table: &Mutex<T>) -> Result<MutexGuard<'_, T>> {
    table.lock().map_err(|_| Error::new("a table of the host is poisoned"))
}

impl Imports {
    pub fn http(&self) -> Result<MutexGuard<'_, HttpTable>> {
        lock(&self.http)
    }

    pub fn secrets(&self) -> Result<MutexGuard<'_, SecretTable>> {
        lock(&self.secrets)
    }

    pub fn external_sources(&self) -> Result<MutexGuard<'_, ExternalSourceTable>> {
        lock(&self.external_sources)
    }

    pub fn execution(&self) -> Result<MutexGuard<'_, ExecutionTable>> {
        lock(&self.execution)
    }

    pub fn logs(&self) -> Result<MutexGuard<'_, Vec<LogEvent>>> {
        lock(&self.logs)
    }

    /// `logging.log(level, topic, json)` of whoever runs on the instance.
    pub fn log(&self, instance: usize, level: LogLevel, topic: String, json: String) -> Result<()> {
        let caller = self.caller(instance)?;
        self.logs()?.push(LogEvent {
            caller,
            level,
            topic,
            json,
        });
        Ok(())
    }

    /// Says who runs on an instance from now on.
    pub fn enter(&self, instance: usize, caller: Caller) -> Result<()> {
        lock(&self.callers)?.insert(instance, caller);
        Ok(())
    }

    /// Who runs on an instance.
    pub fn caller(&self, instance: usize) -> Result<Caller> {
        Ok(lock(&self.callers)?.get(&instance).copied().unwrap_or(MAIN))
    }
}
