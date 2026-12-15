//! Runs a call as one coroutine, for any engine and any HTTP transport.
//!
//! The executor is on instance 0. It returns one task after the other. While a task has work that nobody took, every
//! instance that is idle starts another worker, also instance 0, because the executor does nothing meanwhile. There are at
//! most `parallelism` workers at a time. The morsel generator of a task starts first, on any instance, and keeps
//! `parallelism` morsels ahead of the workers that wait. Workers get morsels with `consume`, and give output when
//! they return. When the task is finished, the executor gets their results. Calls on different instances run at the same
//! time, each instance runs one call at a time.
//!
//! What waits holds no instance: other workers run meanwhile, or begin. So more workers than instances are useful if they
//! wait for HTTP. Their requests run concurrently as futures of the transport. A call is ready again when one of its
//! reasons is gone. The scheduler then does everything that it waits for and that can be done, and resumes it, or gives it
//! the next batch of its input. Between events the coroutine hands the thread back: to tokio natively, to the event
//! loop of a Web Worker in browsers.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;

use futures::StreamExt;
use futures::future::{Either, select};
use futures::stream::FuturesUnordered;

use crate::execution::{Caller, MAIN, NewWorker, Phase, Task};
use crate::functions::{self, Description, Input, Kind, Status};
use crate::interfaces::functions::types::Report;
use crate::interfaces::functions::{scalar_function, table_function};
use crate::interfaces::runtime::task_execution;
use crate::interfaces::runtime::types::{Buffer, Wait};
use crate::{Engine, EngineExt, Error, HttpRequest, HttpResponse, Imports, Resource, Result, Value};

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

#[derive(Clone, Debug, Default)]
pub struct Options {
    /// The kind of the function; a table function by default
    pub kind: Kind,
    /// The most workers at a time; at least 1
    pub parallelism: usize,
    /// How many morsels or batches a worker gets before it has to leave, so that another one joins; all by default
    pub work_per_worker: Option<usize>,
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
    pub tasks: usize,
    /// The workers of all tasks
    pub workers: usize,
    pub http_waits: usize,
    /// Waits for external sources
    pub external_source_waits: usize,
    pub yields: usize,
    /// The most calls that waited on HTTP at the same time
    pub max_waiting: usize,
    /// The most calls that ran at the same time, on different instances
    pub max_running: usize,
}

/// A resource and its only function.
#[derive(Clone, Copy, Debug)]
enum Called {
    ScalarPlanner(Resource<scalar_function::Planner>),
    ScalarExecutor(Resource<scalar_function::Executor>),
    TablePlanner(Resource<table_function::Planner>),
    TableExecutor(Resource<table_function::Executor>),
    Worker(Resource<task_execution::Worker>),
    MorselGenerator(Resource<task_execution::MorselGenerator>),
}

/// Evaluates an expression with the resource and the function of a [`Called`].
macro_rules! with_called {
    ($called:expr, |$resource:ident, $function:ident| $value:expr) => {
        match $called {
            Called::ScalarPlanner($resource) => {
                let $function = scalar_function::planner::DESCRIBE;
                $value
            }
            Called::ScalarExecutor($resource) => {
                let $function = scalar_function::executor::RUN;
                $value
            }
            Called::TablePlanner($resource) => {
                let $function = table_function::planner::DESCRIBE;
                $value
            }
            Called::TableExecutor($resource) => {
                let $function = table_function::executor::RUN;
                $value
            }
            Called::Worker($resource) => {
                let $function = task_execution::worker::RUN;
                $value
            }
            Called::MorselGenerator($resource) => {
                let $function = task_execution::morsel_generator::RUN;
                $value
            }
        }
    };
}

/// A call that began, on its instance.
struct Routine {
    caller: Caller,
    instance: usize,
    called: Called,
    /// The metadata or the state in the memory of the instance, freed at the end
    argument: u32,
    waits: Vec<Wait>,
}

/// What an instance does next.
enum Next {
    Describe(Vec<u8>),
    Run(Vec<u8>),
    Worker(NewWorker),
    MorselGenerator(NewWorker),
    Resume(Routine),
    /// The task of the executor is finished, with these results
    Advance(Routine, Vec<Vec<u8>>),
}

/// How a call returned.
enum Outcome {
    Waiting(Routine),
    /// The executor, until the task is finished
    Scheduled(Routine, Task),
    /// A worker, with its output and what it waits for then
    Output(Routine, Vec<u8>),
    /// The morsel generator, until the host wants another morsel
    Morsel(Routine, Vec<u8>),
    /// The resource was dropped; with its result if it has one
    Ended(Option<Vec<u8>>),
}

/// What an instance did.
struct Returned {
    instance: usize,
    caller: Caller,
    outcome: Outcome,
}

type Running<'a> = Pin<Box<dyn Future<Output = Result<Returned>> + 'a>>;
type Response = Pin<Box<dyn Future<Output = (u32, HttpResponse)>>>;

enum Event {
    Returned(Result<Returned>),
    Response(u32, HttpResponse),
}

impl Host<'_> {
    /// Copies bytes into the memory of an instance. The extension takes them over, so they have an address also if there
    /// are none.
    async fn give(&self, instance: usize, bytes: &[u8]) -> Result<Buffer> {
        Ok(Buffer {
            offset: self.engine.put(instance, bytes).await?,
            length: bytes.len() as u32,
        })
    }

    /// Runs the next call of an idle instance.
    async fn run_next(&self, options: &Options, instance: usize, next: Next) -> Result<Returned> {
        let kind = options.kind;
        let (mut routine, resume) = match next {
            Next::Describe(metadata) => (self.begin(kind, true, instance, &metadata).await?, false),
            Next::Run(metadata) => (self.begin(kind, false, instance, &metadata).await?, false),
            Next::Worker(worker) => (self.begin_worker(instance, &worker, false).await?, false),
            Next::MorselGenerator(generator) => (self.begin_worker(instance, &generator, true).await?, false),
            Next::Resume(routine) => {
                self.fulfill(&routine)?;
                (routine, true)
            }
            Next::Advance(routine, results) => {
                let mut buffers = Vec::with_capacity(results.len());
                for result in results {
                    buffers.push(self.give(instance, &result).await?);
                }
                self.imports.execution()?.deliver_results(buffers);
                (routine, true)
            }
        };
        let (caller, called) = (routine.caller, routine.called);
        // A worker that waits for a morsel gets it, if there is one
        let morsel = match called {
            Called::Worker(worker) if resume && routine.waits.contains(&Wait::Morsel) => {
                let morsel = self.imports.execution()?.next_morsel(caller, options.work_per_worker);
                match morsel {
                    Some(morsel) => Some((worker, morsel)),
                    // Nothing else is ready either: it was another worker's morsel
                    None if !self.is_ready(&routine, None)? => {
                        return Ok(Returned {
                            instance,
                            caller,
                            outcome: Outcome::Waiting(routine),
                        });
                    }
                    None => None,
                }
            }
            _ => None,
        };
        let morsel = match morsel {
            Some((worker, Some(bytes))) => Some((worker, Some(self.give(instance, &bytes).await?))),
            Some((worker, None)) => Some((worker, None)),
            None => None,
        };
        self.imports.enter(instance, caller)?;
        let status = match morsel {
            Some((worker, morsel)) => self.engine.consume(instance, worker, morsel).await,
            None => with_called!(called, |resource, function| match resume {
                true => self.engine.resume(instance, function, resource).await,
                false => self.engine.start(instance, function, resource).await,
            }),
        };
        let outcome = match status? {
            Status::Waiting(waits) => {
                self.imports.execution()?.returned(caller, &waits, None)?;
                routine.waits = waits;
                Outcome::Waiting(routine)
            }
            Status::Output(output, waits) => {
                self.imports.execution()?.returned(caller, &waits, Some(&output))?;
                routine.waits = waits;
                Outcome::Output(routine, output)
            }
            Status::Morsel(morsel) => {
                routine.waits = vec![];
                Outcome::Morsel(routine, morsel)
            }
            Status::Scheduled(task) => Outcome::Scheduled(routine, task),
            Status::Done(result) => {
                with_called!(called, |resource, _function| self.engine.drop(instance, resource).await)?;
                self.engine.free(instance, routine.argument).await?;
                Outcome::Ended(result)
            }
        };
        Ok(Returned {
            instance,
            caller,
            outcome,
        })
    }

    /// Creates a planner or an executor with its metadata.
    async fn begin(&self, kind: Kind, plans: bool, instance: usize, metadata: &[u8]) -> Result<Routine> {
        let Buffer { offset, length } = self.give(instance, metadata).await?;
        let (engine, arguments) = (self.engine, [offset.into(), length.into()]);
        let called = match (kind, plans) {
            (Kind::Scalar, true) => Called::ScalarPlanner(engine.construct(instance, &arguments).await?),
            (Kind::Scalar, false) => Called::ScalarExecutor(engine.construct(instance, &arguments).await?),
            (Kind::Table, true) => Called::TablePlanner(engine.construct(instance, &arguments).await?),
            (Kind::Table, false) => Called::TableExecutor(engine.construct(instance, &arguments).await?),
        };
        Ok(Routine {
            caller: MAIN,
            instance,
            called,
            argument: offset,
            waits: vec![],
        })
    }

    /// Creates a worker or a morsel generator with its state.
    async fn begin_worker(&self, instance: usize, worker: &NewWorker, generates: bool) -> Result<Routine> {
        let Buffer { offset, length } = self.give(instance, &worker.state).await?;
        let arguments: [Value; 3] = [worker.body.into(), offset.into(), length.into()];
        Ok(Routine {
            caller: worker.caller,
            instance,
            called: match generates {
                true => Called::MorselGenerator(self.engine.construct(instance, &arguments).await?),
                false => Called::Worker(self.engine.construct(instance, &arguments).await?),
            },
            argument: offset,
            waits: vec![],
        })
    }

    /// Whether one of the reasons of a call is gone, or goes when the host does something; with `most`, also a morsel. A
    /// call that waits for nothing goes on at once.
    fn is_ready(&self, routine: &Routine, most: Option<Option<usize>>) -> Result<bool> {
        let http = self.imports.http()?;
        let execution = self.imports.execution()?;
        Ok(routine.waits.is_empty()
            || routine.waits.iter().any(|wait| match wait {
                Wait::Http(request) => !http.is_pending(*request),
                Wait::Morsel => most.is_some_and(|most| execution.has_morsel(routine.caller, most)),
                Wait::Turn | Wait::ExternalSource(_) | Wait::Metrics => true,
            }))
    }

    /// Does what a call waits for, as far as it can be done. The instance runs no call.
    fn fulfill(&self, routine: &Routine) -> Result<()> {
        for wait in &routine.waits {
            match *wait {
                Wait::Turn | Wait::Http(_) | Wait::Morsel => {}
                Wait::ExternalSource(handle) => self.imports.external_sources()?.complete(handle),
                Wait::Metrics => self.imports.execution()?.take_report(routine.caller),
            }
        }
        Ok(())
    }
}

/// Plans a call site and runs it to completion: [`plan_call_site`], then [`run_planned`].
pub async fn run_call_site(host: Host<'_>, metadata: &[u8], options: &Options) -> Result<Run> {
    let description = plan_call_site(host, metadata, options).await?;
    run_planned(host, description, metadata, options).await
}

/// Describes a call.
pub async fn plan_call_site(host: Host<'_>, metadata: &[u8], options: &Options) -> Result<Description> {
    let metadata = functions::with_inputs(metadata, options.kind, options.inputs.len())?;
    host.imports.execution()?.begin(Phase::Planning);
    let mut run = Run::default();
    let description = execute(host, options, Next::Describe(metadata), &mut run).await?;
    let description = description.ok_or_else(|| Error::new("the call has no description"))?;
    let mut description = functions::parse_description(&description)?;
    if options.kind == Kind::Scalar && description.inputs.is_empty() {
        // The input of a scalar function is pipelined, and parallel unless it describes it as serial
        description.inputs.push(Input {
            breaking: false,
            serial: false,
        });
    }
    Ok(description)
}

/// Runs a planned call site to completion, possibly long after it was planned, with its plan data.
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
    let scalar = options.kind == Kind::Scalar;
    let inputs = description.inputs.iter().copied().zip(options.inputs.iter().cloned());
    host.imports.execution()?.begin(Phase::Running {
        scalar,
        inputs: inputs.collect(),
    });
    let mut run = Run {
        description,
        ..Run::default()
    };
    execute(host, options, Next::Run(metadata), &mut run).await?;
    host.imports.execution()?.end()?;
    if scalar {
        check_rows(&run.outputs, &options.inputs)?;
    }
    Ok(run)
}

/// The columns of a scalar function have the rows of its batches, in any order.
fn check_rows(outputs: &[Vec<u8>], inputs: &[Vec<Vec<u8>>]) -> Result<()> {
    let sorted = |streams: &mut dyn Iterator<Item = &Vec<u8>>| {
        let mut rows = streams
            .map(|stream| functions::rows(stream))
            .collect::<Result<Vec<_>>>()?;
        rows.sort_unstable();
        Ok::<_, Error>(rows)
    };
    let (outputs, inputs) = (sorted(&mut outputs.iter())?, sorted(&mut inputs.iter().flatten())?);
    match outputs == inputs {
        true => Ok(()),
        false => Err(Error::new(format!(
            "the columns have {outputs:?} rows, the batches {inputs:?}"
        ))),
    }
}

/// Runs the first call on instance 0, and all tasks that it returns; returns its result.
async fn execute(host: Host<'_>, options: &Options, first: Next, run: &mut Run) -> Result<Option<Vec<u8>>> {
    let instances = host.engine.instances();
    let most_workers = options.parallelism.max(1);
    let mut first = Some(first);
    // The executor while its task runs
    let mut paused: Option<Routine> = None;
    // The morsel generator until the host wants another morsel
    let mut generator: Option<Routine> = None;
    // The calls that can go on, by instance
    let mut ready: Vec<VecDeque<Routine>> = (0..instances).map(|_| VecDeque::new()).collect();
    let mut waiting: Vec<Routine> = Vec::new();
    let mut idle = vec![true; instances];
    let mut workers = 0;
    let mut running: FuturesUnordered<Running> = FuturesUnordered::new();
    let mut responses: FuturesUnordered<Response> = FuturesUnordered::new();

    loop {
        // Keep every idle instance busy; what began goes on before another worker joins
        for instance in 0..instances {
            if !idle[instance] {
                continue;
            }
            let next = if let Some(first) = first.take_if(|_| instance == 0) {
                Some(first)
            } else if let Some(routine) = ready[instance].pop_front() {
                Some(Next::Resume(routine))
            } else if let Some(new) = host.imports.execution()?.start_generator() {
                Some(Next::MorselGenerator(new))
            } else if workers < most_workers {
                host.imports.execution()?.join().map(|worker| {
                    (workers, run.workers) = (workers + 1, run.workers + 1);
                    Next::Worker(worker)
                })
            } else {
                None
            };
            if let Some(next) = next {
                idle[instance] = false;
                let host = &host;
                running.push(Box::pin(async move { host.run_next(options, instance, next).await }));
            }
        }
        run.max_running = run.max_running.max(running.len());

        // Wait for the next event: a call that returned or a response that arrived
        let event = match (running.is_empty(), responses.is_empty()) {
            (true, true) => {
                let waits: Vec<_> = waiting.iter().map(|routine| &routine.waits).collect();
                return Err(Error::new(format!("nothing can go on: {waits:?}")));
            }
            (false, true) => running.next().await.map(Event::Returned),
            (true, false) => responses
                .next()
                .await
                .map(|(id, response)| Event::Response(id, response)),
            (false, false) => match select(running.next(), responses.next()).await {
                Either::Left((returned, _)) => returned.map(Event::Returned),
                Either::Right((response, _)) => response.map(|(id, response)| Event::Response(id, response)),
            },
        };
        match event {
            None => continue,
            Some(Event::Response(request, response)) => host.imports.http()?.complete(request, response),
            Some(Event::Returned(returned)) => {
                let returned = returned?;
                idle[returned.instance] = true;
                // Send the requests that the call started; they run while other calls do
                for (id, request) in host.imports.http()?.take_started() {
                    let response = host.transport.send(request);
                    responses.push(Box::pin(async move { (id, response.await) }));
                }
                let mut execution = host.imports.execution()?;
                run.reports.extend(execution.take_reports());
                match returned.outcome {
                    Outcome::Waiting(routine) => {
                        for wait in &routine.waits {
                            match wait {
                                Wait::Turn => run.yields += 1,
                                Wait::ExternalSource(_) => run.external_source_waits += 1,
                                Wait::Http(_) => run.http_waits += 1,
                                _ => {}
                            }
                        }
                        waiting.push(routine);
                    }
                    Outcome::Output(routine, output) => {
                        run.outputs.push(output);
                        waiting.push(routine);
                    }
                    Outcome::Morsel(routine, morsel) => {
                        execution.generated(routine.caller, morsel)?;
                        generator = Some(routine);
                    }
                    Outcome::Scheduled(routine, task) => {
                        run.tasks += 1;
                        execution.schedule(task)?;
                        paused = Some(routine);
                    }
                    // Its tasks are finished, so nobody else is there
                    Outcome::Ended(result) if returned.caller == MAIN => return Ok(result),
                    Outcome::Ended(result) => {
                        // The generator is no worker
                        if !execution.is_generator(returned.caller) {
                            workers -= 1;
                        }
                        execution.leave(returned.caller, result)?;
                        if let Some(results) = execution.finish_task() {
                            first = paused.take().map(|executor| Next::Advance(executor, results));
                        }
                    }
                }
            }
        }
        // Ahead, so that the generator need not wait for its instance while workers run there
        if host.imports.execution()?.wants_morsel(most_workers)
            && let Some(routine) = generator.take()
        {
            ready[routine.instance].push_back(routine);
        }
        for routine in std::mem::take(&mut waiting) {
            match host.is_ready(&routine, Some(options.work_per_worker))? {
                true => ready[routine.instance].push_back(routine),
                false => waiting.push(routine),
            }
        }
        let on_http = waiting
            .iter()
            .filter(|routine| routine.waits.iter().any(|wait| matches!(wait, Wait::Http(_))));
        run.max_waiting = run.max_waiting.max(on_http.count());
    }
}
