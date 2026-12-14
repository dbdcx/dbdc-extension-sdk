//! Runs a call as one coroutine, for any engine and any HTTP transport.
//!
//! `run` runs on instance 0. Tasks run on the others, or on instance 0 if it is the only one, at most `parallelism` at a
//! time. Whichever instance is idle starts the next task; from then on the task stays there. Calls on different instances
//! run at the same time, each instance runs one call at a time.
//!
//! What waits holds no instance: other tasks run meanwhile. Its HTTP requests run concurrently as futures of the
//! transport. It is ready again when one of its reasons is gone. The scheduler then does everything that it waits for and
//! that can be done, e.g. copies the next batch of an input into its memory, and resumes it. Between events the coroutine
//! hands the thread back: to tokio natively, to the event loop of a Web Worker in browsers.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;

use futures::StreamExt;
use futures::future::{Either, select};
use futures::stream::FuturesUnordered;

use crate::execution::{Caller, MAIN, Phase, Spawned};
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
    /// The most tasks at a time, and what the host answers to `parallelism`; at least 1
    pub parallelism: usize,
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
    Task(Resource<task_execution::Task>),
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
            Called::Task($resource) => {
                let $function = task_execution::task::RUN;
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
    /// The metadata or the argument in the memory of the instance, freed at the end
    argument: u32,
    waits: Vec<Wait>,
}

/// What an instance does next.
enum Next {
    Describe(Vec<u8>),
    Run(Vec<u8>),
    Task(Spawned),
    Resume(Routine),
}

/// What an instance did.
struct Returned {
    instance: usize,
    /// None: the call ended, and its resource was dropped
    routine: Option<Routine>,
    caller: Caller,
    /// Its result if it ended
    result: Option<Vec<u8>>,
    outputs: Vec<Vec<u8>>,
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
    async fn run_next(&self, kind: Kind, instance: usize, next: Next) -> Result<Returned> {
        let mut outputs = Vec::new();
        let (mut routine, resume) = match next {
            Next::Describe(metadata) => (self.begin(kind, true, instance, &metadata).await?, false),
            Next::Run(metadata) => (self.begin(kind, false, instance, &metadata).await?, false),
            Next::Task(spawned) => (self.begin_task(instance, &spawned).await?, false),
            Next::Resume(routine) => {
                self.fulfill(&routine, &mut outputs).await?;
                (routine, true)
            }
        };
        let (caller, called) = (routine.caller, routine.called);
        self.imports.enter(instance, caller)?;
        let status = with_called!(called, |resource, function| match resume {
            true => self.engine.resume(instance, function, resource).await,
            false => self.engine.start(instance, function, resource).await,
        });
        let result = match status? {
            Status::Waiting(waits) => {
                routine.waits = waits;
                return Ok(Returned {
                    instance,
                    routine: Some(routine),
                    caller,
                    result: None,
                    outputs,
                });
            }
            Status::Done(result) => result,
        };
        with_called!(called, |resource, _function| self.engine.drop(instance, resource).await)?;
        self.engine.free(instance, routine.argument).await?;
        Ok(Returned {
            instance,
            routine: None,
            caller,
            result,
            outputs,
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

    async fn begin_task(&self, instance: usize, spawned: &Spawned) -> Result<Routine> {
        let Buffer { offset, length } = self.give(instance, &spawned.argument).await?;
        let arguments: [Value; 3] = [spawned.body.into(), offset.into(), length.into()];
        Ok(Routine {
            caller: spawned.task,
            instance,
            called: Called::Task(self.engine.construct(instance, &arguments).await?),
            argument: offset,
            waits: vec![],
        })
    }

    /// Whether one of the reasons of a call is gone, or goes when the host does something.
    fn is_ready(&self, routine: &Routine) -> Result<bool> {
        let (http, execution) = (self.imports.http()?, self.imports.execution()?);
        Ok(routine.waits.iter().any(|wait| match wait {
            Wait::Http(request) => !http.is_pending(*request),
            Wait::Task(task) => execution.is_finished(*task),
            Wait::AllTasks => execution.is_idle(routine.caller),
            Wait::Turn | Wait::ExternalSource(_) | Wait::Shared(_) | Wait::Input(_) | Wait::Output | Wait::Metrics => {
                true
            }
        }))
    }

    /// Does what a call waits for, as far as it can be done. The instance runs no call.
    async fn fulfill(&self, routine: &Routine, outputs: &mut Vec<Vec<u8>>) -> Result<()> {
        let &Routine { caller, instance, .. } = routine;
        for wait in &routine.waits {
            match *wait {
                Wait::Turn | Wait::Http(_) | Wait::AllTasks => {}
                Wait::ExternalSource(handle) => self.imports.external_sources()?.complete(handle),
                Wait::Shared(state) => {
                    let bytes = self.imports.execution()?.shared(instance, state);
                    if let Some(bytes) = bytes {
                        let bytes = self.give(instance, &bytes).await?;
                        self.imports.execution()?.deliver_shared(instance, state, bytes);
                    }
                }
                Wait::Metrics => self.imports.execution()?.take_report(caller),
                Wait::Input(input) => {
                    let batch = self.imports.execution()?.next_batch(caller, input);
                    if let Some(batch) = batch {
                        let buffer = match batch {
                            Some(batch) => Some(self.give(instance, &batch).await?),
                            None => None,
                        };
                        self.imports.execution()?.deliver_batch(caller, input, buffer);
                    }
                }
                Wait::Task(task) => {
                    let result = self.imports.execution()?.result(task);
                    if let Some(result) = result {
                        let buffer = match result {
                            Some(result) => Some(self.give(instance, &result).await?),
                            None => None,
                        };
                        self.imports.execution()?.deliver_result(task, buffer);
                    }
                }
                Wait::Output => {
                    let offered = self.imports.execution()?.offered(caller);
                    if let Some(Buffer { offset, length }) = offered {
                        outputs.push(self.engine.heap().read(offset, length)?);
                        self.imports.execution()?.take_output(caller);
                    }
                }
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
    let parallelism = match scalar && description.inputs.iter().any(|input| input.serial) {
        true => 1,
        false => u32::try_from(options.parallelism).unwrap_or(u32::MAX).max(1),
    };
    let inputs = description.inputs.iter().copied().zip(options.inputs.iter().cloned());
    host.imports.execution()?.begin(Phase::Running {
        scalar,
        parallelism,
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

/// Runs the first call on instance 0, and all tasks that it spawns; returns its result.
async fn execute(host: Host<'_>, options: &Options, first: Next, run: &mut Run) -> Result<Option<Vec<u8>>> {
    let instances = host.engine.instances();
    // `run` has the owner for itself if there are others for the tasks
    let runs_tasks = |instance: usize| instance > 0 || instances == 1;
    let most_tasks = options.parallelism.max(1);
    let mut first = Some(first);
    let mut result = None;
    let mut spawned: VecDeque<Spawned> = VecDeque::new();
    // The calls that can go on, by instance
    let mut ready: Vec<VecDeque<Routine>> = (0..instances).map(|_| VecDeque::new()).collect();
    let mut waiting: Vec<Routine> = Vec::new();
    let mut idle = vec![true; instances];
    // `run` and the tasks that began
    let (mut active, mut active_tasks) = (1, 0);
    let mut running: FuturesUnordered<Running> = FuturesUnordered::new();
    let mut responses: FuturesUnordered<Response> = FuturesUnordered::new();

    while active > 0 || !spawned.is_empty() {
        // Keep every idle instance busy; what began goes on before new tasks begin
        for instance in 0..instances {
            if !idle[instance] {
                continue;
            }
            let next = if let Some(first) = first.take_if(|_| instance == 0) {
                Some(first)
            } else if let Some(routine) = ready[instance].pop_front() {
                Some(Next::Resume(routine))
            } else if runs_tasks(instance) && active_tasks < most_tasks {
                spawned.pop_front().map(|task| {
                    (active, active_tasks, run.tasks) = (active + 1, active_tasks + 1, run.tasks + 1);
                    Next::Task(task)
                })
            } else {
                None
            };
            if let Some(next) = next {
                idle[instance] = false;
                let host = &host;
                running.push(Box::pin(
                    async move { host.run_next(options.kind, instance, next).await },
                ));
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
                run.outputs.extend(returned.outputs);
                // Send the requests that the call started; they run while other calls do
                for (id, request) in host.imports.http()?.take_started() {
                    let response = host.transport.send(request);
                    responses.push(Box::pin(async move { (id, response.await) }));
                }
                let mut execution = host.imports.execution()?;
                spawned.extend(execution.take_spawned());
                run.reports.extend(execution.take_reports());
                match returned.routine {
                    Some(routine) => {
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
                    None => {
                        active -= 1;
                        if returned.caller == MAIN {
                            result = returned.result;
                        } else {
                            active_tasks -= 1;
                            execution.finish(returned.caller, returned.result);
                        }
                    }
                }
            }
        }
        for routine in std::mem::take(&mut waiting) {
            match host.is_ready(&routine)? {
                true => ready[routine.instance].push_back(routine),
                false => waiting.push(routine),
            }
        }
        let on_http = waiting
            .iter()
            .filter(|routine| routine.waits.iter().any(|wait| matches!(wait, Wait::Http(_))));
        run.max_waiting = run.max_waiting.max(on_http.count());
    }
    Ok(result)
}
