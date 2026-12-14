//! The functions that an extension imports, for every engine: by their names, with core values.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard};

use crate::Value::{self, I32, I64};
use crate::execution::{Caller, ExecutionTable, MAIN};
use crate::http::RawRequest;
use crate::interfaces::functions::execution;
use crate::interfaces::runtime::{external_sources, http, secrets, tasks};
use crate::{Error, ExternalSourceTable, Heap, HttpTable, Result, SecretTable};

/// What the functions of the host work on.
#[derive(Default)]
pub struct Imports {
    pub http: Mutex<HttpTable>,
    pub secrets: Mutex<SecretTable>,
    pub external_sources: Mutex<ExternalSourceTable>,
    pub execution: Mutex<ExecutionTable>,
    /// Who runs on each instance; `run` if nobody said so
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

    /// Says who runs on an instance from now on.
    pub fn enter(&self, instance: usize, caller: Caller) -> Result<()> {
        lock(&self.callers)?.insert(instance, caller);
        Ok(())
    }

    /// Calls a function for an instance; returns its result, or 0 if it has none. A result that is more than one core
    /// value goes to the address in the last argument.
    pub fn call(
        &self,
        instance: usize,
        heap: &dyn Heap,
        interface: &str,
        name: &str,
        arguments: &[Value],
    ) -> Result<u32> {
        let caller = || Ok(lock(&self.callers)?.get(&instance).copied().unwrap_or(MAIN));
        match interface {
            tasks::INTERFACE => self
                .execution()?
                .call_tasks(heap, (instance, caller()?), name, arguments),
            execution::INTERFACE => self.execution()?.call_execution(heap, caller()?, name, arguments),
            http::INTERFACE => self.call_http(heap, name, arguments).map(|()| 0),
            secrets::INTERFACE => self.call_secrets(heap, name, arguments).map(|()| 0),
            external_sources::INTERFACE => self.call_external_sources(heap, name, arguments),
            _ => Err(unknown(name, arguments)),
        }
        .map_err(|error| Error::new(format!("{interface}: {error}")))
    }

    fn call_http(&self, heap: &dyn Heap, name: &str, arguments: &[Value]) -> Result<()> {
        let mut table = self.http()?;
        match (name, arguments) {
            (
                "start",
                &[
                    I32(method),
                    I32(method_length),
                    I32(url),
                    I32(url_length),
                    I32(headers),
                    I32(headers_length),
                    I32(has_body),
                    I32(body),
                    I32(body_length),
                    I32(has_secret),
                    I32(secret),
                    I32(result),
                ],
            ) => {
                let request = RawRequest {
                    method: (method, method_length),
                    url: (url, url_length),
                    headers: (headers, headers_length),
                    body: (has_body, body, body_length),
                    secret: (has_secret, secret),
                };
                table.start(heap, request, result)
            }
            ("get-response", &[I32(id), I32(headers), I32(length), I32(result)]) => {
                table.get_response(heap, id, (headers, length), result)
            }
            ("read-body", &[I32(id), I32(into), I32(length), I32(result)]) => {
                table.read_body(heap, id, (into, length), result)
            }
            ("close", &[I32(id)]) => {
                table.close(id);
                Ok(())
            }
            _ => Err(unknown(name, arguments)),
        }
    }

    fn call_secrets(&self, heap: &dyn Heap, name: &str, arguments: &[Value]) -> Result<()> {
        match (name, arguments) {
            (
                "read",
                &[
                    I32(binding),
                    I32(field),
                    I32(field_length),
                    I32(has_url),
                    I32(url),
                    I32(url_length),
                    I32(into),
                    I32(length),
                    I32(result),
                ],
            ) => {
                let (field, url) = ((field, field_length), (has_url, url, url_length));
                self.secrets()?.read(heap, binding, field, url, (into, length), result)
            }
            _ => Err(unknown(name, arguments)),
        }
    }

    fn call_external_sources(&self, heap: &dyn Heap, name: &str, arguments: &[Value]) -> Result<u32> {
        let mut table = self.external_sources()?;
        // The functions that open or start something return its handle
        match (name, arguments) {
            ("open-random-reader", &[I32(binding), I32(index)]) => return Ok(table.open_random_reader(binding, index)),
            ("open-stream-reader", &[I32(binding), I32(index)]) => return Ok(table.open_stream_reader(binding, index)),
            ("[method]random-reader.start-read", &[I32(reader), I64(offset), I32(length)]) => {
                return table.start_read(reader, offset, length);
            }
            ("[method]stream-reader.start-skip", &[I32(stream), I64(length)]) => {
                return table.start_skip(stream, length);
            }
            ("[method]random-reader.opened" | "[method]stream-reader.opened", &[I32(reader), I32(result)]) => {
                table.opened(heap, reader, result)
            }
            ("[method]random-reader.size", &[I32(reader), I32(result)]) => table.size(heap, reader, result),
            ("[method]pending-read.get", &[I32(read), I32(into), I32(length), I32(result)]) => {
                table.get_read(heap, read, (into, length), result)
            }
            ("[method]stream-reader.next", &[I32(stream), I32(into), I32(length), I32(result)]) => {
                table.next(heap, stream, (into, length), result)
            }
            ("[method]pending-skip.get", &[I32(skip), I32(result)]) => table.get_skip(heap, skip, result),
            (name, &[I32(handle)]) if name.starts_with("[resource-drop]") => {
                table.release(handle);
                Ok(())
            }
            _ => Err(unknown(name, arguments)),
        }
        .map(|()| 0)
    }
}

fn unknown(name: &str, arguments: &[Value]) -> Error {
    Error::new(format!(
        "the host has no function {name} with the arguments {arguments:?}"
    ))
}
