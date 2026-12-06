//! Operations outside the morsels that may suspend: `describe-call`, the prepare operations, `begin-work` and
//! `finish-step`.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Mutex, MutexGuard};

use futures::StreamExt;
use futures::stream::FuturesUnordered;

use crate::{Engine, EngineExt, Error, HttpRequest, HttpResponse, HttpTable, Result, Status};

/// Sends HTTP requests: a mock natively, `fetch` in a browser.
pub trait Transport {
    fn send(&self, request: HttpRequest) -> Pin<Box<dyn Future<Output = HttpResponse>>>;
}

/// What a call site runs on: the instances of the worker, its requests and how they are sent.
#[derive(Clone, Copy)]
pub struct Host<'a> {
    pub engine: &'a dyn Engine,
    pub http: &'a Mutex<HttpTable>,
    pub transport: &'a dyn Transport,
}

impl Host<'_> {
    pub(crate) fn requests(&self) -> Result<MutexGuard<'_, HttpTable>> {
        self.http.lock().map_err(|_| Error::new("the HTTP table is poisoned"))
    }

    /// Runs an operation to its end, while nothing else runs on the worker: waits for its requests, resumes it after
    /// yields, and keeps its input until it ended. It starts on instance 0 and every resumption moves to the next
    /// instance, because an operation must not depend on the instance it started on.
    pub async fn complete(&self, operation: u32, handle: u32, input: &[u8]) -> Result<Status> {
        let (pointer, length) = self.engine.put_input(0, input).await?;
        let status = self.drive(operation, handle, pointer, length).await;
        if pointer != 0 {
            self.engine.free(0, pointer).await?;
        }
        status
    }

    async fn drive(&self, operation: u32, handle: u32, input: u32, length: u32) -> Result<Status> {
        let mut instance = 0;
        let mut responses = FuturesUnordered::new();
        let mut status = self.engine.step_raw(instance, operation, handle, input, length).await?;
        loop {
            for (id, request) in self.requests()?.take_started() {
                let response = self.transport.send(request);
                responses.push(async move { (id, response.await) });
            }
            let continuation = match status {
                Status::Http { continuation, request } => {
                    while self.requests()?.ready(request) == 0 {
                        let Some((id, response)) = responses.next().await else {
                            return Err(Error::new(format!("request {request} was never sent")));
                        };
                        self.requests()?.complete(id, response);
                    }
                    continuation
                }
                Status::Yield { continuation } => continuation,
                Status::Output { continuation, .. } => {
                    self.engine.cancel(instance, continuation).await?;
                    return Err(Error::new(format!("operation {operation:#06x} must not offer output")));
                }
                Status::Done { .. } | Status::Error(_) => return Ok(status),
            };
            instance = (instance + 1) % self.engine.instances();
            status = self.engine.resume(instance, continuation).await?;
        }
    }
}
