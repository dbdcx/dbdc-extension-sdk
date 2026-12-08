//! A scheduler of morsels as one coroutine, for any engine and any HTTP transport.
//!
//! The coroutine keeps every idle instance busy with a ready morsel: calls on different instances run at the same time,
//! each instance runs one call at a time. A morsel that waits on HTTP is put aside; its request runs concurrently as a
//! future of the transport. When a request completes, the morsels waiting on it are ready again, also if they wait on
//! others too, and resume on whichever instance is idle. Outputs are taken and external sources are read at once,
//! yields go to the back of the queue. Between events the coroutine hands the thread back: to tokio natively, to the
//! event loop of a Web Worker in browsers.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;

use futures::StreamExt;
use futures::future::{Either, select};
use futures::stream::FuturesUnordered;

use crate::functions::{self, Description, Kind, Morsel, Status, TakesBatches};
use crate::interfaces::functions::table_function::AnnouncedStep;
use crate::interfaces::functions::types::Report;
use crate::interfaces::functions::{scalar_function, table_function};
use crate::interfaces::runtime::types::Wait;
use crate::{Engine, EngineExt, Error, Host, HttpResponse, Resource, ResourceType, Result};

#[derive(Clone, Debug, Default)]
pub struct Options {
    /// The kind of the function; a table function by default
    pub kind: Kind,
    /// Locals per parallel step, a serial one has one: the morsels in flight.
    pub locals: usize,
    /// The batches of every table input, each an Arrow IPC stream
    pub inputs: Vec<Vec<Vec<u8>>>,
}

/// What happened while running a call site.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Run {
    /// What `describe` returned
    pub description: Description,
    pub outputs: Vec<Vec<u8>>,
    pub reports: Vec<Report>,
    /// Calls of the functions of locals, resumptions included
    pub calls: usize,
    pub http_waits: usize,
    /// Waits for external sources
    pub external_source_waits: usize,
    pub yields: usize,
    /// Resumptions on another instance than the one the morsel suspended on
    pub migrations: usize,
    /// The most morsels that waited on HTTP at the same time
    pub max_waiting: usize,
    /// The most calls that ran at the same time, on different instances
    pub max_running: usize,
}

/// What a local does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Task {
    Work,
    /// `consume` or `evaluate`, with this batch of the input
    Batch(usize),
    /// `finish`, then drop the local
    Finish,
}

struct Job<L> {
    local: Resource<L>,
    task: Task,
    /// The instance on which the task suspended; None if it did not start yet
    suspended_on: Option<usize>,
}

impl<L> Clone for Job<L> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<L> Copy for Job<L> {}

impl<L> Job<L> {
    fn new(local: Resource<L>, task: Task) -> Self {
        Self {
            local,
            task,
            suspended_on: None,
        }
    }
}

/// A finished call: its instance, its job and its status.
type Finished<L> = (usize, Job<L>, Result<Status<Morsel>>);
type Running<'a, L> = Pin<Box<dyn Future<Output = Finished<L>> + 'a>>;
type Response = Pin<Box<dyn Future<Output = (u32, HttpResponse)>>>;

enum Event<L> {
    Call(Finished<L>),
    Response(u32, HttpResponse),
}

/// Plans a call site and runs it to completion: [`plan_call_site`], then [`run_planned`].
pub async fn run_call_site(host: Host<'_>, metadata: &[u8], options: &Options) -> Result<Run> {
    let description = plan_call_site(host, metadata, options).await?;
    run_planned(host, description, metadata, options).await
}

/// Describes a call.
pub async fn plan_call_site(host: Host<'_>, metadata: &[u8], options: &Options) -> Result<Description> {
    let metadata = functions::with_inputs(metadata, options.kind, options.inputs.len())?;
    functions::describe_call(host, options.kind, &metadata).await
}

/// Runs a planned call site to completion, possibly long after it was planned: prepares the executor with the plan data,
/// and runs the step of a scalar function, or the steps of a table function. Those are the steps of the breaking inputs
/// with their tails, those of the pipelined inputs, and the chain of work steps from `begin-work`. The inputs are consumed
/// one after the other; a database may run breaking inputs in parallel.
pub async fn run_planned(host: Host<'_>, description: Description, metadata: &[u8], options: &Options) -> Result<Run> {
    if description.inputs.len() != options.inputs.len() {
        return Err(Error::new(format!(
            "the call has {} table inputs, its description {}",
            options.inputs.len(),
            description.inputs.len()
        )));
    }
    let metadata = functions::with_inputs(metadata, options.kind, options.inputs.len())?;
    let metadata = functions::with_plan_data(&metadata, description.plan_data.as_deref())?;
    let mut run = Run {
        description,
        ..Run::default()
    };
    match options.kind {
        Kind::Scalar => run_scalar(host, &metadata, options, &mut run).await?,
        Kind::Table => run_table(host, &metadata, options, &mut run).await?,
    }
    Ok(run)
}

async fn run_table(host: Host<'_>, metadata: &[u8], options: &Options, run: &mut Run) -> Result<()> {
    let prepare = table_function::executor::PREPARE;
    let executor = functions::prepare_executor(host, prepare, metadata).await?;
    // Breaking inputs with their tails, then pipelined ones
    for breaking in [true, false] {
        for index in 0..options.inputs.len() {
            if run.description.inputs[index].breaking == breaking {
                let tail = execute_input_step(host, executor, index, options, run).await?;
                execute_work_steps(host, tail, options, run).await?;
            }
        }
    }
    let begin_work = table_function::executor::BEGIN_WORK;
    let first = host.complete(begin_work, executor, &[]).await?;
    execute_work_steps(host, first, options, run).await?;
    host.engine.drop(0, executor).await
}

/// Evaluates a scalar function for the batches of its argument columns.
async fn run_scalar(host: Host<'_>, metadata: &[u8], options: &Options, run: &mut Run) -> Result<()> {
    let prepare = scalar_function::executor::PREPARE;
    let executor = functions::prepare_executor(host, prepare, metadata).await?;
    for (index, input) in options.inputs.iter().enumerate() {
        let (morsels, locals) = batches(run, index, options);
        let (step, locals) = functions::prepare_scalar_step(host, executor, locals).await?;
        run_locals(host, locals, morsels, input, false, run).await?;
        host.complete(scalar_function::step::FINISH, step, &[]).await?;
        host.engine.drop(0, step).await?;
    }
    host.engine.drop(0, executor).await
}

/// How the scheduler runs the tasks of a type of local: each starts, or continues if the job is suspended.
trait Local: ResourceType + Sized {
    /// `work`, `consume` or `evaluate`
    async fn morsel(
        engine: &dyn Engine,
        instance: usize,
        job: Job<Self>,
        batches: &[Vec<u8>],
    ) -> Result<Status<Morsel>>;
    async fn finish(engine: &dyn Engine, instance: usize, job: Job<Self>) -> Result<Status<Morsel>>;
}

macro_rules! start_or_resume {
    ($engine:ident, $instance:ident, $job:ident, $function:expr) => {
        match $job.suspended_on {
            Some(_) => $engine.resume($instance, $function, $job.local).await,
            None => $engine.start($instance, $function, $job.local, &[]).await,
        }
    };
}

async fn batch<L: TakesBatches>(
    engine: &dyn Engine,
    instance: usize,
    job: Job<L>,
    batches: &[Vec<u8>],
) -> Result<Status<Morsel>> {
    match (job.suspended_on, job.task) {
        (Some(_), _) => engine.resume(instance, L::FUNCTION, job.local).await,
        (None, Task::Batch(batch)) => functions::start_batch(engine, instance, job.local, &batches[batch]).await,
        (None, task) => Err(Error::new(format!("{:?} takes batches, but got {task:?}", job.local))),
    }
}

impl Local for scalar_function::StepLocal {
    async fn morsel(
        engine: &dyn Engine,
        instance: usize,
        job: Job<Self>,
        batches: &[Vec<u8>],
    ) -> Result<Status<Morsel>> {
        batch(engine, instance, job, batches).await
    }

    async fn finish(engine: &dyn Engine, instance: usize, job: Job<Self>) -> Result<Status<Morsel>> {
        start_or_resume!(engine, instance, job, scalar_function::step_local::FINISH)
    }
}

impl Local for table_function::InputStepLocal {
    async fn morsel(
        engine: &dyn Engine,
        instance: usize,
        job: Job<Self>,
        batches: &[Vec<u8>],
    ) -> Result<Status<Morsel>> {
        batch(engine, instance, job, batches).await
    }

    async fn finish(engine: &dyn Engine, instance: usize, job: Job<Self>) -> Result<Status<Morsel>> {
        start_or_resume!(engine, instance, job, table_function::input_step_local::FINISH)
    }
}

impl Local for table_function::WorkStepLocal {
    async fn morsel(engine: &dyn Engine, instance: usize, job: Job<Self>, _: &[Vec<u8>]) -> Result<Status<Morsel>> {
        start_or_resume!(engine, instance, job, table_function::work_step_local::WORK)
    }

    async fn finish(engine: &dyn Engine, instance: usize, job: Job<Self>) -> Result<Status<Morsel>> {
        start_or_resume!(engine, instance, job, table_function::work_step_local::FINISH)
    }
}

/// One call of a job on an instance.
async fn run_job<L: Local>(engine: &dyn Engine, instance: usize, job: Job<L>, batches: &[Vec<u8>]) -> Finished<L> {
    let status = match job.task {
        Task::Work | Task::Batch(_) => L::morsel(engine, instance, job, batches).await,
        Task::Finish => match L::finish(engine, instance, job).await {
            Ok(Status::Done(done)) => engine.drop(instance, job.local).await.map(|()| Status::Done(done)),
            status => status,
        },
    };
    (instance, job, status)
}

/// Where the morsels of the locals come from.
enum Morsels {
    /// The extension claims them in `work`
    Claimed,
    /// The batches of an input from `next` on; whichever local is free takes the next one
    Batches { next: usize, count: usize },
}

impl Morsels {
    /// What a local does next.
    fn next<L>(&mut self, local: Resource<L>) -> Job<L> {
        match self {
            Morsels::Claimed => Job::new(local, Task::Work),
            Morsels::Batches { next, count } if *next < *count => {
                *next += 1;
                Job::new(local, Task::Batch(*next - 1))
            }
            Morsels::Batches { .. } => Job::new(local, Task::Finish),
        }
    }
}

/// The batches of an input, and the locals that consume it. An empty input gets none.
fn batches(run: &Run, index: usize, options: &Options) -> (Morsels, u32) {
    let count = options.inputs[index].len();
    let locals = match count {
        0 => 0,
        _ => functions::locals(options.locals, run.description.inputs[index].serial),
    };
    (Morsels::Batches { next: 0, count }, locals)
}

/// Executes a work step and those that follow it, until a step names none.
async fn execute_work_steps(
    host: Host<'_>,
    mut next: Option<AnnouncedStep>,
    options: &Options,
    run: &mut Run,
) -> Result<()> {
    while let Some(AnnouncedStep {
        step, emits, serial, ..
    }) = next
    {
        let locals = functions::locals(options.locals, serial);
        let locals = functions::prepare_work_step(host, step, locals).await?;
        run_locals(host, locals, Morsels::Claimed, &[], emits, run).await?;
        next = host.complete(table_function::work_step::FINISH, step, &[]).await?;
        host.engine.drop(0, step).await?;
    }
    Ok(())
}

/// Executes the step of a table input; returns the first step of its tail.
async fn execute_input_step(
    host: Host<'_>,
    executor: Resource<table_function::Executor>,
    index: usize,
    options: &Options,
    run: &mut Run,
) -> Result<Option<AnnouncedStep>> {
    let (morsels, locals) = batches(run, index, options);
    let emits = !run.description.inputs[index].breaking;
    let (step, locals) = functions::prepare_input_step(host, executor, index as u32, locals).await?;
    run_locals(host, locals, morsels, &options.inputs[index], emits, run).await?;
    let next = host.complete(table_function::input_step::FINISH, step, &[]).await?;
    host.engine.drop(0, step).await?;
    Ok(next)
}

/// Runs the morsels of prepared locals, finishes and drops them.
async fn run_locals<L: Local>(
    host: Host<'_>,
    locals: Vec<Resource<L>>,
    mut morsels: Morsels,
    batches: &[Vec<u8>],
    emits: bool,
    run: &mut Run,
) -> Result<()> {
    let (engine, transport) = (host.engine, host.transport);
    let lock = || host.requests();
    let mut ready: VecDeque<Job<L>> = locals.into_iter().map(|local| morsels.next(local)).collect();
    let mut active = ready.len();
    let mut idle: VecDeque<usize> = (0..engine.instances()).collect();
    // Each with what it waits for, of which one is enough
    let mut waiting: Vec<(Vec<Wait>, Job<L>)> = Vec::new();
    let mut running: FuturesUnordered<Running<L>> = FuturesUnordered::new();
    let mut responses: FuturesUnordered<Response> = FuturesUnordered::new();

    while active > 0 {
        // Keep every idle instance busy
        while !ready.is_empty() && !idle.is_empty() {
            let (Some(instance), Some(job)) = (idle.pop_front(), ready.pop_front()) else {
                break;
            };
            if job.suspended_on.is_some_and(|suspended_on| suspended_on != instance) {
                run.migrations += 1;
            }
            run.calls += 1;
            running.push(Box::pin(run_job(engine, instance, job, batches)));
        }
        run.max_running = run.max_running.max(running.len());

        // Wait for the next event: a call that finished or a response that arrived
        let event = match (running.is_empty(), responses.is_empty()) {
            (true, true) => {
                return Err(Error::new("morsels wait, but no call runs and no request is pending"));
            }
            (false, true) => running.next().await.map(Event::Call),
            (true, false) => responses
                .next()
                .await
                .map(|(id, response)| Event::Response(id, response)),
            (false, false) => match select(running.next(), responses.next()).await {
                Either::Left((finished, _)) => finished.map(Event::Call),
                Either::Right((response, _)) => response.map(|(id, response)| Event::Response(id, response)),
            },
        };
        let Some(event) = event else {
            continue;
        };
        let (instance, job, status) = match event {
            Event::Response(request, response) => {
                lock()?.complete(request, response);
                let woken = waiting.extract_if(.., |(waits, _)| waits.contains(&Wait::Http(request)));
                ready.extend(woken.map(|(_, job)| job));
                continue;
            }
            Event::Call(finished) => finished,
        };
        idle.push_back(instance);
        // Send the requests that the call started; they run while other morsels do
        for (id, request) in lock()?.take_started() {
            let response = transport.send(request);
            responses.push(Box::pin(async move { (id, response.await) }));
        }
        let local = job.local;
        let suspended = Job {
            suspended_on: Some(instance),
            ..job
        };
        match status.map_err(|error| Error::new(format!("{local:?}: {error}")))? {
            Status::Done(done) => {
                run.outputs.extend(done.result);
                run.reports.push(done.report);
                match job.task {
                    Task::Finish => active -= 1,
                    Task::Work if done.exhausted => ready.push_back(Job::new(local, Task::Finish)),
                    _ => ready.push_back(morsels.next(local)),
                }
            }
            Status::Output(_) if !emits => {
                return Err(Error::new(format!("{local:?}: the step must not emit")));
            }
            Status::Output(output) => {
                run.outputs.push(output);
                ready.push_back(suspended);
            }
            Status::Waiting(waits) => {
                for wait in &waits {
                    match wait {
                        Wait::Turn => run.yields += 1,
                        Wait::ExternalSource(_) => run.external_source_waits += 1,
                        Wait::Http(_) => run.http_waits += 1,
                    }
                }
                if host.is_ready(&waits)? {
                    ready.push_back(suspended);
                } else {
                    waiting.push((waits, suspended));
                    run.max_waiting = run.max_waiting.max(waiting.len());
                }
            }
        }
    }
    Ok(())
}
