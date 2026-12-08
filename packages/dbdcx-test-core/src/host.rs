//! Calls outside the morsels that may wait: describing a call, preparing a state, beginning work and finishing a step.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Mutex, MutexGuard};

use futures::StreamExt;
use futures::stream::FuturesUnordered;

use crate::functions::{Outcome, Status};
use crate::interfaces::runtime::types::Wait;
use crate::resources::{Resource, ResourceType};
use crate::{
    Engine, EngineExt, Error, ExternalSourceTable, Function, HttpRequest, HttpResponse, HttpTable, Result, Value,
};

/// Sends HTTP requests: a mock natively, `fetch` in a browser.
pub trait Transport {
    fn send(&self, request: HttpRequest) -> Pin<Box<dyn Future<Output = HttpResponse>>>;
}

/// What a call site runs on: the instances of the runtime, its requests and how they are sent, and its external
/// sources.
#[derive(Clone, Copy)]
pub struct Host<'a> {
    pub engine: &'a dyn Engine,
    pub http: &'a Mutex<HttpTable>,
    pub transport: &'a dyn Transport,
    pub external_sources: &'a Mutex<ExternalSourceTable>,
}

impl Host<'_> {
    pub(crate) fn requests(&self) -> Result<MutexGuard<'_, HttpTable>> {
        self.http.lock().map_err(|_| Error::new("the HTTP table is poisoned"))
    }

    /// Does what a call waits for with this handle of `dbdcx:runtime/external-sources`.
    fn complete_external_source(&self, handle: u32) -> Result<()> {
        let sources = self.external_sources.lock();
        sources
            .map_err(|_| Error::new("the sources are poisoned"))?
            .complete(handle);
        Ok(())
    }

    /// Whether a call that waits for one of these can go on. What it waits for at external sources is done then.
    pub(crate) fn is_ready(&self, waits: &[Wait]) -> Result<bool> {
        if waits.is_empty() {
            return Err(Error::new("a call waits for nothing"));
        }
        let mut ready = false;
        for wait in waits {
            ready |= match wait {
                Wait::Turn => true,
                Wait::ExternalSource(handle) => {
                    self.complete_external_source(*handle)?;
                    true
                }
                Wait::Http(request) => !self.requests()?.is_pending(*request),
            };
        }
        Ok(ready)
    }

    /// Calls a function of a resource and runs it to its end, while nothing else runs on the runtime: waits for its
    /// requests and external sources, and resumes it after yields. It starts on instance 0 and every resumption moves to
    /// the next instance, because a call must not depend on the instance it started on.
    pub async fn complete<R: ResourceType, T: Outcome>(
        &self,
        function: Function<R, T>,
        resource: Resource<R>,
        arguments: &[Value],
    ) -> Result<T::Done> {
        let mut instance = 0;
        let mut responses = FuturesUnordered::new();
        let mut status = self.engine.start(instance, function, resource, arguments).await?;
        loop {
            for (id, request) in self.requests()?.take_started() {
                let response = self.transport.send(request);
                responses.push(async move { (id, response.await) });
            }
            match status {
                Status::Done(done) => return Ok(done),
                Status::Waiting(waits) => {
                    while !self.is_ready(&waits)? {
                        let Some((id, response)) = responses.next().await else {
                            return Err(Error::new(format!("{waits:?}: the requests were never sent")));
                        };
                        self.requests()?.complete(id, response);
                    }
                }
                Status::Output(_) => return Err(Error::new(format!("{} must not offer output", function.name))),
            }
            instance = (instance + 1) % self.engine.instances();
            status = self.engine.resume(instance, function, resource).await?;
        }
    }
}
