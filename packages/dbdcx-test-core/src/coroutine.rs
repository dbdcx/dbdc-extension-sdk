//! A scheduler of morsels as one coroutine, for any engine and any HTTP transport.
//!
//! The coroutine keeps every idle instance busy with a ready morsel: steps on different instances run at the same
//! time, each instance runs one step at a time. A morsel that waits on HTTP (-2) is parked with its continuation; its
//! request runs concurrently as a future of the transport. When a request completes, the morsels waiting on it are
//! ready again and resume on whichever instance is idle. Outputs are taken at once (-1), yields go to the back of the
//! queue (-3). Between events the coroutine hands the thread back to its executor: tokio natively, the event loop of
//! a Web Worker in browsers.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;

use futures::StreamExt;
use futures::future::{Either, select};
use futures::stream::FuturesUnordered;

use crate::functions::{self, Description, OP_CONSUME, OP_FINISH_LOCAL_STEP_STATE, OP_WORK, Step};
use crate::{Engine, EngineExt, Error, Host, HttpResponse, HttpTable, Report, Result, Status, Transport};

#[derive(Clone, Debug, Default)]
pub struct Options {
    /// Locals per step, within the step's `max_parallelism`: the morsels in flight.
    pub locals: usize,
    /// The batches of every table input, each an Arrow IPC stream
    pub inputs: Vec<Vec<Vec<u8>>>,
}

/// What happened while running a call site.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Run {
    /// What `describe-call` returned
    pub description: Description,
    pub outputs: Vec<Vec<u8>>,
    pub reports: Vec<Report>,
    pub steps: usize,
    pub http_waits: usize,
    pub yields: usize,
    /// Resumptions on another instance than the one the morsel suspended on
    pub migrations: usize,
    /// The most morsels that waited on HTTP at the same time
    pub max_waiting: usize,
    /// The most steps that ran at the same time, on different instances
    pub max_running: usize,
}

#[derive(Clone, Copy, Debug)]
enum Job {
    Work {
        local: u32,
    },
    /// Batch `batch` of the step's input
    Consume {
        local: u32,
        batch: usize,
    },
    /// finish-local-step-state, then destroy-local-step-state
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

impl Job {
    fn local(&self) -> u32 {
        match self {
            Job::Work { local } | Job::Consume { local, .. } | Job::Finish { local } | Job::Resume { local, .. } => {
                *local
            }
        }
    }

    fn operation(&self) -> u32 {
        match self {
            Job::Work { .. } => OP_WORK,
            Job::Consume { .. } => OP_CONSUME,
            Job::Finish { .. } => OP_FINISH_LOCAL_STEP_STATE,
            Job::Resume { operation, .. } => *operation,
        }
    }
}

/// A finished step: its instance, its job and its status.
type Finished = (usize, Job, Result<Status>);
type Running<'a> = Pin<Box<dyn Future<Output = Finished> + 'a>>;
type Response = Pin<Box<dyn Future<Output = (u32, HttpResponse)>>>;

enum Event {
    Step(Finished),
    Response(u32, HttpResponse),
}

/// Plans a call site and runs it to completion: `describe-call`, `prepare-query` with its plan data, the steps of the
/// breaking inputs with their tails, those of the pipelined inputs, the chain of work steps from `begin-work`, then
/// `destroy-query`. The inputs are consumed one after the other; a database may run breaking inputs in parallel.
pub async fn run_call_site(
    engine: &dyn Engine,
    http: &Mutex<HttpTable>,
    transport: &dyn Transport,
    metadata: &[u8],
    options: &Options,
) -> Result<Run> {
    let host = Host {
        engine,
        http,
        transport,
    };
    let metadata = functions::with_inputs(metadata, options.inputs.len())?;
    let description = functions::describe_call(host, &metadata).await?;
    if description.inputs.len() != options.inputs.len() {
        return Err(Error::new(format!(
            "the call has {} table inputs, its description {}",
            options.inputs.len(),
            description.inputs.len()
        )));
    }
    let metadata = functions::with_plan_data(&metadata, description.plan_data.as_deref())?;
    let query = functions::prepare_query(host, &metadata).await?;
    let mut run = Run {
        description,
        ..Run::default()
    };
    // Breaking inputs with their tails, then pipelined ones
    for breaking in [true, false] {
        for index in 0..options.inputs.len() {
            if run.description.inputs[index].breaking == breaking {
                let tail = execute_input_step(host, query, index, options, &mut run).await?;
                execute_steps(host, query, tail, options, &mut run).await?;
            }
        }
    }
    let first = functions::begin_work(host, query).await?;
    execute_steps(host, query, first, options, &mut run).await?;
    functions::destroy_query(engine, 0, query).await?;
    Ok(run)
}

/// One step of a job on an instance.
async fn run_job(engine: &dyn Engine, instance: usize, job: Job, batches: &[Vec<u8>]) -> Finished {
    let status = match job {
        Job::Work { local } => engine.step_raw(instance, OP_WORK, local, 0, 0).await,
        Job::Consume { local, batch } => functions::consume(engine, instance, local, &batches[batch]).await,
        Job::Finish { local } => match engine.step_raw(instance, OP_FINISH_LOCAL_STEP_STATE, local, 0, 0).await {
            Ok(Status::Done { value, payload, report }) => functions::destroy_local_step_state(engine, instance, local)
                .await
                .map(|()| Status::Done { value, payload, report }),
            other => other,
        },
        Job::Resume { continuation, .. } => engine.resume(instance, continuation).await,
    };
    (instance, job, status)
}

/// Where the morsels of a step come from.
enum Morsels {
    /// The extension claims them in `work`
    Claimed,
    /// The batches of an input from `next` on; whichever local is free takes the next one
    Batches { next: usize, count: usize },
}

impl Morsels {
    /// What a local does next.
    fn next(&mut self, local: u32) -> Job {
        match self {
            Morsels::Claimed => Job::Work { local },
            Morsels::Batches { next, count } if *next < *count => {
                *next += 1;
                Job::Consume {
                    local,
                    batch: *next - 1,
                }
            }
            Morsels::Batches { .. } => Job::Finish { local },
        }
    }
}

/// Executes a step and the work steps that follow it, until a step names none.
async fn execute_steps(
    host: Host<'_>,
    query: u32,
    mut next: Option<Step>,
    options: &Options,
    run: &mut Run,
) -> Result<()> {
    while let Some(step) = next {
        let locals = functions::locals(options.locals, step.max_parallelism);
        let prepared = functions::prepare_work_step(host, query, &step, locals).await?;
        next = execute_step(host, prepared, Morsels::Claimed, &[], step.emits, run).await?;
    }
    Ok(())
}

/// Executes the step of a table input; returns the first step of its tail. An empty input gets no locals.
async fn execute_input_step(
    host: Host<'_>,
    query: u32,
    index: usize,
    options: &Options,
    run: &mut Run,
) -> Result<Option<Step>> {
    let (input, batches) = (run.description.inputs[index], &options.inputs[index]);
    let locals = match batches.len() {
        0 => 0,
        _ => functions::locals(options.locals, input.max_parallelism),
    };
    let setup = functions::input_step_setup(index as u32, locals);
    let prepared = functions::prepare_step_with_locals(host, query, &setup, locals).await?;
    let morsels = Morsels::Batches {
        next: 0,
        count: batches.len(),
    };
    execute_step(host, prepared, morsels, batches, !input.breaking, run).await
}

/// Executes a prepared step to its barrier and destroys it; returns the next step of the chain.
async fn execute_step(
    host: Host<'_>,
    (handle, locals): (u32, Vec<u32>),
    mut morsels: Morsels,
    batches: &[Vec<u8>],
    emits: bool,
    run: &mut Run,
) -> Result<Option<Step>> {
    let (engine, transport) = (host.engine, host.transport);
    let lock = || host.requests();
    let mut ready: VecDeque<Job> = locals.into_iter().map(|local| morsels.next(local)).collect();
    let mut active = ready.len();
    let mut idle: VecDeque<usize> = (0..engine.instances()).collect();
    let mut waiting: HashMap<u32, Vec<Job>> = HashMap::new();
    let mut running: FuturesUnordered<Running> = FuturesUnordered::new();
    let mut responses: FuturesUnordered<Response> = FuturesUnordered::new();

    while active > 0 {
        // Keep every idle instance busy
        while !ready.is_empty() && !idle.is_empty() {
            let (Some(instance), Some(job)) = (idle.pop_front(), ready.pop_front()) else {
                break;
            };
            if let Job::Resume { suspended_on, .. } = job
                && suspended_on != instance
            {
                run.migrations += 1;
            }
            run.steps += 1;
            running.push(Box::pin(run_job(engine, instance, job, batches)));
        }
        run.max_running = run.max_running.max(running.len());

        // Wait for the next event: a step that finished or a response that arrived
        let event = match (running.is_empty(), responses.is_empty()) {
            (true, true) => return Err(Error::new("morsels wait, but no step runs and no request is pending")),
            (false, true) => running.next().await.map(Event::Step),
            (true, false) => responses
                .next()
                .await
                .map(|(id, response)| Event::Response(id, response)),
            (false, false) => match select(running.next(), responses.next()).await {
                Either::Left((step, _)) => step.map(Event::Step),
                Either::Right((response, _)) => response.map(|(id, response)| Event::Response(id, response)),
            },
        };
        let Some(event) = event else {
            continue;
        };
        let (instance, job, status) = match event {
            Event::Response(request, response) => {
                lock()?.complete(request, response);
                ready.extend(waiting.remove(&request).unwrap_or_default());
                continue;
            }
            Event::Step(finished) => finished,
        };
        idle.push_back(instance);
        // Send the requests that the step started; they run while other morsels do
        for (id, request) in lock()?.take_started() {
            let response = transport.send(request);
            responses.push(Box::pin(async move { (id, response.await) }));
        }
        let (local, operation) = (job.local(), job.operation());
        match status? {
            Status::Error(message) => return Err(Error::new(format!("local {local}: {message}"))),
            Status::Done { report, .. } => {
                let done = report.as_ref().is_some_and(|report| report.done);
                run.reports.extend(report);
                match operation {
                    OP_FINISH_LOCAL_STEP_STATE => active -= 1,
                    OP_WORK if done => ready.push_back(Job::Finish { local }),
                    _ => ready.push_back(morsels.next(local)),
                }
            }
            Status::Output { .. } if !emits => {
                return Err(Error::new(format!("local {local}: the step must not emit")));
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
    let next = functions::finish_step(host, handle).await?;
    functions::destroy_step(engine, 0, handle).await?;
    Ok(next)
}
