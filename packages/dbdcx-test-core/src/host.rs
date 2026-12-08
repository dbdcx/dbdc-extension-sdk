//! Calls outside the morsels that may wait: describing a call, preparing a state, beginning work and finishing a step.

use std::future::Future;
use std::pin::Pin;

use futures::StreamExt;
use futures::stream::FuturesUnordered;

use crate::functions::{Outcome, Status};
use crate::interfaces::runtime::types::Wait;
use crate::resources::{Resource, ResourceType};
use crate::{Engine, EngineExt, Error, Function, HttpRequest, HttpResponse, Imports, Result, Value};

/// Sends HTTP requests: a mock natively, `fetch` in a browser.
pub trait Transport {
    fn send(&self, request: HttpRequest) -> Pin<Box<dyn Future<Output = HttpResponse>>>;
}

/// What a call site runs on: the instances of the runtime, the functions that they import, and how HTTP requests are
/// sent.
#[derive(Clone, Copy)]
pub struct Host<'a> {
    pub engine: &'a dyn Engine,
    pub imports: &'a Imports,
    pub transport: &'a dyn Transport,
}

impl Host<'_> {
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
                    self.imports.external_sources()?.complete(*handle);
                    true
                }
                Wait::Http(request) => !self.imports.http()?.is_pending(*request),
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
            for (id, request) in self.imports.http()?.take_started() {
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
                        self.imports.http()?.complete(id, response);
                    }
                }
                Status::Output(_) => return Err(Error::new(format!("{} must not offer output", function.name))),
            }
            instance = (instance + 1) % self.engine.instances();
            status = self.engine.resume(instance, function, resource).await?;
        }
    }
}
