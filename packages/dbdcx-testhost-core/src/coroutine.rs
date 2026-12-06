//! A single-threaded coroutine scheduler of morsels, for any engine and any HTTP transport.
//!
//! Steps run one at a time on the instances, round-robin, so morsels move between instances. A morsel that waits on
//! HTTP (-2) is parked with its continuation; its request runs concurrently as a future of the transport. When a
//! request completes, the morsels waiting on it are ready again and resume on whichever instance is next. Outputs are
//! taken at once (-1), yields go to the back of the queue (-3). When nothing is ready the scheduler awaits the next
//! response, which hands the thread back to the caller's executor: tokio natively, the event loop in a browser.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;

use futures::StreamExt;
use futures::stream::FuturesUnordered;

use crate::functions::{self, OP_FINISH_LOCAL, OP_WORK, StepKind};
use crate::{Engine, EngineExt, Error, HttpRequest, HttpResponse, HttpTable, Report, Result, Status};

/// Sends HTTP requests: a mock natively, `fetch` in a browser.
pub trait Transport {
    fn send(&self, request: HttpRequest) -> Pin<Box<dyn Future<Output = HttpResponse>>>;
}

#[derive(Clone, Debug)]
pub struct Options {
    /// Locals per work step: the morsels in flight.
    pub locals: usize,
}

/// What happened while running a call site.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Run {
    pub outputs: Vec<Vec<u8>>,
    pub reports: Vec<Report>,
    pub steps: usize,
    pub http_waits: usize,
    pub yields: usize,
    /// Resumptions on another instance than the one the morsel suspended on
    pub migrations: usize,
    /// The most morsels that waited on HTTP at the same time
    pub max_waiting: usize,
}

#[derive(Clone, Copy, Debug)]
enum Job {
    Work {
        local: u32,
    },
    Finish {
        local: u32,
    },
    Resume {
        local: u32,
        operation: u32,
        continuation: u32,
        suspended_on: usize,
    },
}

type Response = Pin<Box<dyn Future<Output = (u32, HttpResponse)>>>;

/// Runs a call site of work steps to completion and drops it.
pub async fn run_call_site(
    engine: &mut dyn Engine,
    http: &Mutex<HttpTable>,
    transport: &dyn Transport,
    metadata: &[u8],
    options: &Options,
) -> Result<Run> {
    let shared = functions::create_shared(engine, 0, metadata)?;
    let mut step = functions::start(engine, 0, shared)?;
    let mut run = Run::default();
    loop {
        if step.kind != StepKind::Work {
            return Err(Error::new(format!(
                "the coroutine scheduler runs work steps only, got {step:?}"
            )));
        }
        run_work_step(engine, http, transport, shared, step.id, metadata, options, &mut run).await?;
        match functions::finish_step(engine, 0, shared, step.id)? {
            Some(next) => step = next,
            None => break,
        }
    }
    functions::drop_shared(engine, 0, shared)?;
    Ok(run)
}

#[allow(clippy::too_many_arguments)]
async fn run_work_step(
    engine: &mut dyn Engine,
    http: &Mutex<HttpTable>,
    transport: &dyn Transport,
    shared: u32,
    step: u32,
    metadata: &[u8],
    options: &Options,
    run: &mut Run,
) -> Result<()> {
    let lock = || http.lock().map_err(|_| Error::new("the HTTP table is poisoned"));
    let mut ready = VecDeque::new();
    for _ in 0..options.locals.max(1) {
        ready.push_back(Job::Work {
            local: functions::create_local(engine, 0, shared, step, metadata)?,
        });
    }
    let mut active = ready.len();
    let mut waiting: HashMap<u32, Vec<Job>> = HashMap::new();
    let mut responses: FuturesUnordered<Response> = FuturesUnordered::new();
    let mut next_instance = 0;

    while active > 0 {
        let Some(job) = ready.pop_front() else {
            // Nothing to run: hand the thread back until the next response arrives
            let (request, response) = responses
                .next()
                .await
                .ok_or_else(|| Error::new("morsels wait, but no request is pending"))?;
            lock()?.complete(request, response);
            ready.extend(waiting.remove(&request).unwrap_or_default());
            continue;
        };
        let instance = next_instance;
        next_instance = (next_instance + 1) % engine.instances();
        run.steps += 1;
        let (local, operation, status) = match job {
            Job::Work { local } => (local, OP_WORK, engine.step_raw(instance, OP_WORK, local, 0, 0)?),
            Job::Finish { local } => (
                local,
                OP_FINISH_LOCAL,
                engine.step_raw(instance, OP_FINISH_LOCAL, local, 0, 0)?,
            ),
            Job::Resume {
                local,
                operation,
                continuation,
                suspended_on,
            } => {
                if suspended_on != instance {
                    run.migrations += 1;
                }
                (local, operation, engine.resume(instance, continuation)?)
            }
        };
        // Send the requests that the step started; they run while other morsels do
        for (id, request) in lock()?.take_started() {
            let response = transport.send(request);
            responses.push(Box::pin(async move { (id, response.await) }));
        }
        match status {
            Status::Error(message) => return Err(Error::new(format!("local {local}: {message}"))),
            Status::Done { report, .. } => {
                let done = report.as_ref().is_some_and(|report| report.done);
                run.reports.extend(report);
                if operation == OP_FINISH_LOCAL {
                    functions::drop_local(engine, instance, local)?;
                    active -= 1;
                } else if done {
                    ready.push_back(Job::Finish { local });
                } else {
                    ready.push_back(Job::Work { local });
                }
            }
            Status::Output { continuation, output } => {
                run.outputs.push(output);
                ready.push_back(Job::Resume {
                    local,
                    operation,
                    continuation,
                    suspended_on: instance,
                });
            }
            Status::Yield { continuation } => {
                run.yields += 1;
                ready.push_back(Job::Resume {
                    local,
                    operation,
                    continuation,
                    suspended_on: instance,
                });
            }
            Status::Http { continuation, request } => {
                run.http_waits += 1;
                let job = Job::Resume {
                    local,
                    operation,
                    continuation,
                    suspended_on: instance,
                };
                if lock()?.ready(request) == 1 {
                    ready.push_back(job);
                } else {
                    waiting.entry(request).or_default().push(job);
                    run.max_waiting = run.max_waiting.max(waiting.values().map(Vec::len).sum());
                }
            }
        }
    }
    Ok(())
}
