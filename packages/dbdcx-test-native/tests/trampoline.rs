//! Extensions through their trampoline. Any number of threads, each with an instance of the module, run one call: the
//! executor and the morsel generators on the first, and workers on all of them. Each of these has a trampoline of its own
//! and stays on its instance. A generator produces its morsels as fast as it can, ahead of the workers.

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};

use dbdcx_test_core::execution::{Caller, MAIN, MorselGenerator, NewWorker, Phase, Task, Work};
use dbdcx_test_core::functions::{
    self, Input, Kind, batch, int64_output, metadata, string_output, table_metadata, text_output,
    with_external_sources, with_inputs,
};
use dbdcx_test_core::interfaces::runtime::types::Buffer as Given;
use dbdcx_test_core::{ExternalSourceFile, HttpResponse};
use dbdcx_test_native::trampoline::bindings::dbdcx::functions::types::{self, Described, RunResult};
use dbdcx_test_native::trampoline::bindings::dbdcx::runtime::types::{Buffer, Wait};
use dbdcx_test_native::trampoline::bindings::exports::dbdcx::runtime::task_execution::{
    MorselGeneratorResult, WorkerResult,
};
use dbdcx_test_native::trampoline::{Trampoline, TrampolineRuntime};
use dbdcx_test_native::{Instance, YieldFlag};
use wasmtime::component::ResourceAny;

fn load(extension: &str) -> TrampolineRuntime {
    let variable = format!("DBDCX_{}_WASM", extension.to_uppercase());
    let path = std::env::var_os(&variable).unwrap_or_else(|| panic!("{variable} is set by bazel test"));
    TrampolineRuntime::load(&std::fs::read(PathBuf::from(path)).unwrap()).unwrap()
}

/// Copies bytes into the memory of an instance.
fn put(instance: &mut Option<Instance>, bytes: &[u8]) -> Buffer {
    Buffer {
        offset: instance.as_mut().unwrap().put(bytes).unwrap(),
        length: bytes.len() as u32,
    }
}

#[derive(Clone, Copy, Debug)]
enum Role {
    Scalar,
    Table,
    Worker,
    MorselGenerator,
}

/// An executor, a worker or a morsel generator, in a trampoline of its own.
struct Coroutine {
    caller: Caller,
    role: Role,
    trampoline: Trampoline,
    resource: ResourceAny,
    started: bool,
    waits: Vec<Wait>,
}

enum Returned {
    Waiting(Vec<Wait>),
    Scheduled(types::Task),
    Done(Option<Buffer>),
    Output(Buffer, Vec<Wait>),
    Morsel(Buffer),
}

impl Coroutine {
    /// The executor of a function, with its metadata.
    fn executor(component: &TrampolineRuntime, instance: &mut Option<Instance>, kind: Kind, metadata: &[u8]) -> Self {
        let (mut trampoline, metadata) = (component.trampoline().unwrap(), put(instance, metadata));
        let (role, resource) = match kind {
            Kind::Scalar => (
                Role::Scalar,
                trampoline.on(instance, |trampoline, store| {
                    let executors = trampoline.dbdcx_functions_scalar_function().executor();
                    executors.call_constructor(store, metadata)
                }),
            ),
            Kind::Table => (
                Role::Table,
                trampoline.on(instance, |trampoline, store| {
                    let executors = trampoline.dbdcx_functions_table_function().executor();
                    executors.call_constructor(store, metadata)
                }),
            ),
        };
        Self {
            caller: MAIN,
            role,
            trampoline,
            resource: resource.unwrap(),
            started: false,
            waits: vec![],
        }
    }

    fn worker(component: &TrampolineRuntime, instance: &mut Option<Instance>, new: &NewWorker, role: Role) -> Self {
        let (mut trampoline, state) = (component.trampoline().unwrap(), put(instance, &new.state));
        let resource = trampoline.on(instance, |trampoline, store| {
            let execution = trampoline.dbdcx_runtime_task_execution();
            match role {
                Role::MorselGenerator => execution.morsel_generator().call_constructor(store, new.body, state),
                _ => execution.worker().call_constructor(store, new.body, state),
            }
        });
        Self {
            caller: new.caller,
            role,
            trampoline,
            resource: resource.unwrap(),
            started: false,
            waits: vec![],
        }
    }

    /// Calls it on its instance: begins to run it, or continues, with a morsel for a worker that waits for one.
    fn call(&mut self, instance: &mut Option<Instance>, morsel: Option<Option<Buffer>>) -> Returned {
        let (role, resource, resume) = (self.role, self.resource, std::mem::replace(&mut self.started, true));
        let returned = self.trampoline.on(instance, |trampoline, store| {
            let result = match role {
                Role::Scalar => {
                    let executors = trampoline.dbdcx_functions_scalar_function().executor();
                    match resume {
                        true => executors.call_run_resume(store, resource)?,
                        false => executors.call_run(store, resource)?,
                    }
                }
                Role::Table => {
                    let executors = trampoline.dbdcx_functions_table_function().executor();
                    match resume {
                        true => executors.call_run_resume(store, resource)?,
                        false => executors.call_run(store, resource)?,
                    }
                }
                Role::Worker => {
                    let workers = trampoline.dbdcx_runtime_task_execution().worker();
                    let result = match (morsel, resume) {
                        (Some(morsel), _) => workers.call_consume(store, resource, morsel)?,
                        (None, true) => workers.call_run_resume(store, resource)?,
                        (None, false) => workers.call_run(store, resource)?,
                    };
                    return Ok(match result {
                        WorkerResult::Output(output) => Returned::Output(output.batch, output.waiting),
                        WorkerResult::Done(result) => Returned::Done(result),
                        WorkerResult::Waiting(waits) => Returned::Waiting(waits),
                        WorkerResult::Failed(message) => panic!("{message}"),
                    });
                }
                Role::MorselGenerator => {
                    let generators = trampoline.dbdcx_runtime_task_execution().morsel_generator();
                    let result = match resume {
                        true => generators.call_run_resume(store, resource)?,
                        false => generators.call_run(store, resource)?,
                    };
                    return Ok(match result {
                        MorselGeneratorResult::Morsel(morsel) => Returned::Morsel(morsel),
                        MorselGeneratorResult::Done => Returned::Done(None),
                        MorselGeneratorResult::Waiting(waits) => Returned::Waiting(waits),
                        MorselGeneratorResult::Failed(message) => panic!("{message}"),
                    });
                }
            };
            Ok(match result {
                RunResult::Task(task) => Returned::Scheduled(task),
                RunResult::Done => Returned::Done(None),
                RunResult::Waiting(waits) => Returned::Waiting(waits),
                RunResult::Failed(message) => panic!("{message}"),
            })
        });
        returned.unwrap()
    }

    fn drop(mut self, instance: &mut Option<Instance>) {
        let resource = self.resource;
        let dropped = self.trampoline.on(instance, |_, store| resource.resource_drop(store));
        dropped.unwrap();
    }
}

/// Answers the requests that were started with `page <n>`.
fn answer_requests(component: &TrampolineRuntime) {
    let mut http = component.runtime().http().lock().unwrap();
    for (id, request) in http.take_started() {
        let page = request.url.rsplit('/').next().unwrap_or_default().to_owned();
        let response = HttpResponse {
            status: 200,
            headers: vec![],
            body: format!("page {page}").into_bytes(),
        };
        http.complete(id, response);
    }
}

/// Does what a coroutine waits for, besides morsels.
fn fulfill(component: &TrampolineRuntime, coroutine: &Coroutine) {
    let runtime = component.runtime();
    for wait in &coroutine.waits {
        match *wait {
            Wait::Turn | Wait::Morsel => {}
            Wait::Http(_) => answer_requests(component),
            Wait::ExternalSource(handle) => runtime.external_sources().lock().unwrap().complete(handle),
            Wait::Metrics => runtime.imports().execution().unwrap().take_report(coroutine.caller),
        }
    }
}

/// The waits of the trampoline as those of the host core.
fn waits(waits: &[Wait]) -> Vec<dbdcx_test_core::Wait> {
    let wait = |wait: &Wait| match *wait {
        Wait::Turn => dbdcx_test_core::Wait::Turn,
        Wait::Http(id) => dbdcx_test_core::Wait::Http(id),
        Wait::ExternalSource(handle) => dbdcx_test_core::Wait::ExternalSource(handle),
        Wait::Morsel => dbdcx_test_core::Wait::Morsel,
        Wait::Metrics => dbdcx_test_core::Wait::Metrics,
    };
    waits.iter().map(wait).collect()
}

/// The same as `put`, with the type of the host core.
fn give(instance: &mut Option<Instance>, bytes: &[u8]) -> Given {
    let Buffer { offset, length } = put(instance, bytes);
    Given { offset, length }
}

/// Copies a task out of the memory of the executor.
fn copy(component: &TrampolineRuntime, task: types::Task) -> Task {
    let read = |buffer: Buffer| component.runtime().heap().read(buffer.offset, buffer.length).unwrap();
    Task {
        body: task.body,
        state: read(task.state),
        work: match task.work {
            types::Work::Once => Work::Once,
            types::Work::Morsels(generator) => Work::Morsels(MorselGenerator {
                body: generator.body,
                state: read(generator.state),
            }),
            types::Work::Input(input) => Work::Input(input),
        },
        produces_output: task.produces_output,
        max_workers: task.max_workers,
    }
}

/// The owner and further instances of the module.
fn instances(component: &TrampolineRuntime, count: usize) -> Vec<Option<Instance>> {
    let runtime = component.runtime();
    let mut owner = runtime.owner().unwrap();
    let attached: Vec<_> = (1..count)
        .map(|index| {
            let thread = runtime.reserve(&mut owner, 256 * 1024).unwrap();
            let mut instance = runtime.attach(&thread).unwrap();
            instance.set_index(index);
            Some(instance)
        })
        .collect();
    std::iter::once(Some(owner)).chain(attached).collect()
}

#[derive(Default)]
struct Run {
    outputs: Vec<Vec<u8>>,
    /// The threads that ran something
    threads: HashSet<usize>,
}

/// Runs a call on threads with an instance each. They join its tasks as long as there is work. With `together`, the host
/// wants its threads back once so many calls ran at the same time.
fn run(
    component: &TrampolineRuntime,
    kind: Kind,
    metadata: &[u8],
    inputs: Vec<(Input, Vec<Vec<u8>>)>,
    threads: usize,
    together: Option<usize>,
) -> Run {
    let metadata = with_inputs(metadata, kind, inputs.len()).unwrap();
    let imports = component.runtime().imports();
    imports.execution().unwrap().begin(Phase::Running {
        scalar: kind == Kind::Scalar,
        inputs,
    });
    let mut instances = instances(component, threads);
    let flags: Vec<YieldFlag> = instances.iter().flatten().map(Instance::yield_flag).collect();
    let mut first = Some(Coroutine::executor(component, &mut instances[0], kind, &metadata));
    // Until the executor is done
    let state = Mutex::new((Run::default(), false));
    let (changed, running, ended) = (Condvar::new(), AtomicUsize::new(0), AtomicBool::new(false));

    let work = |thread: usize, mut instance: Option<Instance>, mut mine: Vec<Coroutine>| {
        // The executor while its task runs, on the first thread
        let mut paused: Option<Coroutine> = None;
        loop {
            // One of its own goes on if what it waits for is there, or the executor with the results of its task, or
            // another worker joins the task; otherwise it waits until something changed
            let (mut coroutine, morsel) = {
                let mut shared = state.lock().unwrap();
                loop {
                    let mut execution = imports.execution().unwrap();
                    let ready = mine.iter().position(|coroutine| {
                        let morsel = execution.has_morsel(coroutine.caller, None);
                        coroutine.waits.is_empty()
                            || coroutine
                                .waits
                                .iter()
                                .any(|wait| !matches!(wait, Wait::Morsel) || morsel)
                    });
                    if let Some(ready) = ready {
                        let coroutine = mine.remove(ready);
                        let morsel = match coroutine.role {
                            Role::Worker => execution.next_morsel(coroutine.caller, None),
                            _ => None,
                        };
                        drop(execution);
                        break (coroutine, morsel);
                    }
                    if paused.is_some()
                        && let Some(results) = execution.finish_task()
                    {
                        drop(execution);
                        let results = results.iter().map(|result| give(&mut instance, result)).collect();
                        imports.execution().unwrap().deliver_results(results);
                        break (paused.take().unwrap(), None);
                    }
                    if let Some(worker) = execution.join() {
                        drop(execution);
                        break (Coroutine::worker(component, &mut instance, &worker, Role::Worker), None);
                    }
                    drop(execution);
                    if shared.1 {
                        return;
                    }
                    shared = changed.wait(shared).unwrap();
                }
            };
            fulfill(component, &coroutine);
            let morsel = morsel.map(|morsel| morsel.map(|morsel| put(&mut instance, &morsel)));
            imports.enter(thread, coroutine.caller).unwrap();
            running.fetch_add(1, Ordering::SeqCst);
            let returned = coroutine.call(&mut instance, morsel);
            running.fetch_sub(1, Ordering::SeqCst);
            let mut shared = state.lock().unwrap();
            shared.0.threads.insert(thread);
            let (heap, caller) = (component.runtime().heap(), coroutine.caller);
            let read = |buffer: Buffer| heap.read(buffer.offset, buffer.length).unwrap();
            match returned {
                Returned::Waiting(waits) => {
                    imports
                        .execution()
                        .unwrap()
                        .returned(caller, &self::waits(&waits), None)
                        .unwrap();
                    coroutine.waits = waits;
                    mine.push(coroutine);
                }
                Returned::Output(output, waits) => {
                    let output = read(output);
                    let execution = imports.execution();
                    execution
                        .unwrap()
                        .returned(caller, &self::waits(&waits), Some(&output))
                        .unwrap();
                    shared.0.outputs.push(output);
                    coroutine.waits = waits;
                    mine.push(coroutine);
                }
                Returned::Morsel(morsel) => {
                    imports.execution().unwrap().generated(caller, read(morsel)).unwrap();
                    coroutine.waits = vec![];
                    mine.push(coroutine);
                }
                Returned::Scheduled(task) => {
                    let task = copy(component, task);
                    let mut execution = imports.execution().unwrap();
                    execution.schedule(task).unwrap();
                    let generator = execution.start_generator();
                    drop(execution);
                    if let Some(generator) = generator {
                        mine.push(Coroutine::worker(
                            component,
                            &mut instance,
                            &generator,
                            Role::MorselGenerator,
                        ));
                    }
                    coroutine.waits = vec![];
                    paused = Some(coroutine);
                }
                Returned::Done(result) => {
                    let result = result.map(read);
                    match caller {
                        MAIN => shared.1 = true,
                        caller => imports.execution().unwrap().leave(caller, result).unwrap(),
                    }
                    coroutine.drop(&mut instance);
                }
            }
            changed.notify_all();
        }
    };
    std::thread::scope(|scope| {
        if let Some(calls) = together {
            let (running, ended) = (&running, &ended);
            scope.spawn(move || {
                let mut reached = false;
                while !ended.load(Ordering::SeqCst) {
                    reached |= running.load(Ordering::SeqCst) >= calls;
                    flags.iter().for_each(|flag| flag.store(reached, Ordering::Relaxed));
                    std::thread::yield_now();
                }
            });
        }
        let threads: Vec<_> = instances
            .into_iter()
            .enumerate()
            .map(|(thread, instance)| {
                let (work, mine) = (&work, first.take().into_iter().collect());
                scope.spawn(move || work(thread, instance, mine))
            })
            .collect();
        let results: Vec<_> = threads.into_iter().map(|thread| thread.join()).collect();
        ended.store(true, Ordering::SeqCst);
        results.into_iter().for_each(|result| result.unwrap());
    });
    imports.execution().unwrap().end().unwrap();
    state.into_inner().unwrap().0
}

fn sorted(run: &Run) -> Vec<String> {
    let outputs = run.outputs.iter();
    let mut outputs: Vec<_> = outputs.map(|output| text_output(output).unwrap()).collect();
    outputs.sort();
    outputs
}

#[test]
fn a_call_runs_on_any_number_of_threads() {
    let mut expected: Vec<_> = (0..50).map(|page| format!("page {page}")).collect();
    expected.sort();
    for threads in [1, 2, 4] {
        let component = load("scheduler");
        let call = metadata("fetch_pages", &[("pages", 50), ("max_workers", 0)]).unwrap();
        let run = run(&component, Kind::Table, &call, vec![], threads, None);
        assert_eq!(sorted(&run), expected, "{threads} threads");
        assert_eq!(component.runtime().http().lock().unwrap().live(), 0);
    }
}

#[test]
fn threads_work_on_a_task_at_the_same_time() {
    // The workers spin until the host wants its threads back, and it does only when two of them run at once
    let component = load("scheduler");
    let call = metadata("wait_for_yield_request", &[("morsels", 2)]).unwrap();
    let run = run(&component, Kind::Table, &call, vec![], 2, Some(2));
    assert_eq!(sorted(&run), ["yielded", "yielded"]);
    assert_eq!(run.threads.len(), 2);
}

#[test]
fn a_task_works_on_what_the_one_before_found() {
    for threads in [1, 3] {
        let component = load("scheduler");
        let call = metadata("walk_tree", &[("depth", 5)]).unwrap();
        let run = run(&component, Kind::Table, &call, vec![], threads, None);
        let last = text_output(run.outputs.last().unwrap()).unwrap();
        assert_eq!((run.outputs.len(), last.as_str()), (64, "done"));
    }
}

#[test]
fn a_worker_waits_for_several_requests() {
    let component = load("scheduler");
    let call = metadata("prefetch_pages", &[("pages", 12), ("ahead", 4)]).unwrap();
    let run = run(&component, Kind::Table, &call, vec![], 1, None);
    assert_eq!(run.outputs.len(), 12);
    let http = component.runtime().http().lock().unwrap();
    assert_eq!((http.max_pending(), http.live()), (4, 0));
}

#[test]
fn a_worker_waits_for_an_external_source() {
    let component = load("external_sources");
    let files = [ExternalSourceFile::new("a", "0123456789")];
    let call = table_metadata("read_external_range", &["random", "2", "3"], &[], &[]).unwrap();
    let call = with_external_sources(&call, 0, 1, Some(&files)).unwrap();
    let sources = component.runtime().external_sources();
    sources.lock().unwrap().bind(1, Some(files.to_vec()));
    let run = run(&component, Kind::Table, &call, vec![], 1, None);
    assert_eq!(string_output(&run.outputs[0]).unwrap(), [Some("234".to_owned())]);
    assert_eq!(sources.lock().unwrap().live(), 0);
}

#[test]
fn inputs_are_read_by_workers() {
    let input = |breaking| Input {
        breaking,
        serial: false,
    };
    let batches = |values: &[&[i64]]| values.iter().map(|values| batch(values).unwrap()).collect();
    for threads in [1, 3] {
        let component = load("inputs");
        let call = metadata("enrich_rows", &[("probe_first", 0)]).unwrap();
        let inputs = vec![
            (input(false), batches(&[&[1, 2, 3], &[4, 5], &[6, 7, 8]])),
            (input(true), batches(&[&[2, 4], &[6, 9]])),
        ];
        let run = run(&component, Kind::Table, &call, inputs, threads, None);
        assert_eq!(sorted(&run), ["2", "4", "6"], "{threads} threads");
    }
}

#[test]
fn a_scalar_function_answers_batches() {
    let input = Input {
        breaking: false,
        serial: false,
    };
    for threads in [1, 2] {
        let component = load("simple");
        let call = metadata("double", &[("drop_rows", 0)]).unwrap();
        let batches = (0..10).map(|value| batch(&[value, value + 1]).unwrap()).collect();
        let run = run(&component, Kind::Scalar, &call, vec![(input, batches)], threads, None);
        let mut values: Vec<_> = run
            .outputs
            .iter()
            .map(|output| int64_output(output).unwrap().1)
            .collect();
        values.sort();
        let expected: Vec<_> = (0..10)
            .map(|value| vec![Some(2 * value), Some(2 * value + 2)])
            .collect();
        assert_eq!(values, expected);
    }
}

#[test]
fn a_planner_describes_a_call() {
    let component = load("inputs");
    let mut owner = instances(&component, 1).remove(0);
    component
        .runtime()
        .imports()
        .execution()
        .unwrap()
        .begin(Phase::Planning);
    let mut describe = |name: &str| {
        let (mut trampoline, document) = (
            component.trampoline().unwrap(),
            put(&mut owner, &metadata(name, &[]).unwrap()),
        );
        let described = trampoline.on(&mut owner, |trampoline, store| {
            let planners = trampoline.dbdcx_functions_table_function().planner();
            let planner = planners.call_constructor(&mut *store, document)?;
            planners.call_describe(&mut *store, planner)
        });
        described.unwrap()
    };
    let Described::Done(description) = describe("describe_inputs") else {
        panic!("expected a description");
    };
    let heap = component.runtime().heap();
    let description = heap.read(description.offset, description.length).unwrap();
    let inputs = functions::parse_description(&description).unwrap().inputs;
    assert_eq!(
        inputs.iter().map(|input| input.serial).collect::<Vec<_>>(),
        [true, true, false]
    );
    assert!(matches!(describe("nothing"), Described::Failed(m) if m.contains("no table function named")));
}

#[test]
fn wasmtime_keeps_the_resources() {
    let component = load("lifecycle");
    let mut owner = instances(&component, 1).remove(0);
    let begin = || {
        component
            .runtime()
            .imports()
            .execution()
            .unwrap()
            .begin(Phase::Running {
                scalar: false,
                inputs: vec![],
            });
    };
    let call = metadata("fetch_around_task", &[]).unwrap();

    // Dropping the resource cancels the call
    begin();
    let mut waiting = Coroutine::executor(&component, &mut owner, Kind::Table, &call);
    assert!(matches!(waiting.call(&mut owner, None), Returned::Waiting(waits) if matches!(waits[..], [Wait::Http(_)])));
    assert_eq!(component.runtime().http().lock().unwrap().live(), 1);
    waiting.drop(&mut owner);
    assert_eq!(component.runtime().http().lock().unwrap().live(), 0);

    // The host made a mistake: an executor is no worker. It cannot use this trampoline anymore, but the instance and others
    begin();
    let mut wrong = Coroutine::executor(&component, &mut owner, Kind::Table, &call);
    let resource = wrong.resource;
    for _ in 0..2 {
        let result = wrong.trampoline.on(&mut owner, |trampoline, store| {
            let workers = trampoline.dbdcx_runtime_task_execution().worker();
            workers.call_run(store, resource)
        });
        assert!(result.is_err());
    }
    let mut other = Coroutine::executor(&component, &mut owner, Kind::Table, &call);
    assert!(matches!(other.call(&mut owner, None), Returned::Waiting(_)));
    other.drop(&mut owner);
}
