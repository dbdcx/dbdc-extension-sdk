//! Extensions through their trampoline. Threads run in parallel on one shared heap, every
//! local has a trampoline of its own, and a local that waits continues on whichever thread is free.

use std::collections::{HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::{Condvar, Mutex};

use dbdcx_test_core::functions::{
    Kind, batch, int64_output, metadata, string_output, table_metadata, with_external_sources, with_inputs,
};
use dbdcx_test_core::{ExternalSourceFile, HttpResponse, functions};
use dbdcx_test_native::Instance;
use dbdcx_test_native::trampoline::bindings::dbdcx::functions::types::{Completion, Described};
use dbdcx_test_native::trampoline::bindings::dbdcx::runtime::types::{Buffer, Wait};
use dbdcx_test_native::trampoline::bindings::exports::dbdcx::functions::scalar_function::Evaluated;
use dbdcx_test_native::trampoline::bindings::exports::dbdcx::functions::table_function::{Emitted, NextStep, Worked};
use dbdcx_test_native::trampoline::{Trampoline, TrampolineRuntime};
use wasmtime::component::ResourceAny;

fn load(extension: &str) -> TrampolineRuntime {
    let variable = format!("DBDCX_{}_WASM", extension.to_uppercase());
    let path = std::env::var_os(&variable).unwrap_or_else(|| panic!("{variable} is set by bazel test"));
    TrampolineRuntime::load(&std::fs::read(PathBuf::from(path)).unwrap()).unwrap()
}

/// Writes a document into the heap.
fn put(instance: &mut Option<Instance>, document: &[u8]) -> Buffer {
    Buffer {
        offset: instance.as_mut().unwrap().put(document).unwrap(),
        length: document.len() as u32,
    }
}

/// A prepared executor of a table function in a trampoline of its own.
fn executor(component: &TrampolineRuntime, owner: &mut Option<Instance>, metadata: &[u8]) -> (Trampoline, ResourceAny) {
    let (mut trampoline, metadata) = (component.trampoline().unwrap(), put(owner, metadata));
    let executor = trampoline
        .on(owner, |trampoline, store| {
            let executors = trampoline.dbdcx_functions_table_function().executor();
            let executor = executors.call_constructor(&mut *store, metadata)?;
            let prepared = executors.call_prepare(&mut *store, executor)?;
            assert!(matches!(prepared, Completion::Done), "{prepared:?}");
            Ok(executor)
        })
        .unwrap();
    (trampoline, executor)
}

/// The first work step of an executor, prepared.
fn begin_work(
    trampoline: &mut Trampoline,
    owner: &mut Option<Instance>,
    executor: ResourceAny,
    locals: u32,
) -> ResourceAny {
    trampoline
        .on(owner, |trampoline, store| {
            let functions = trampoline.dbdcx_functions_table_function();
            let next = functions.executor().call_begin_work(&mut *store, executor)?;
            let NextStep::Done(Some(announced)) = next else {
                panic!("expected a work step, got {next:?}");
            };
            let prepared = functions
                .work_step()
                .call_prepare(&mut *store, announced.step, locals)?;
            assert!(matches!(prepared, Completion::Done), "{prepared:?}");
            Ok(announced.step)
        })
        .unwrap()
}

/// A local of a work step, prepared in a trampoline of its own.
fn work_local(
    component: &TrampolineRuntime,
    trampoline: &mut Trampoline,
    owner: &mut Option<Instance>,
    step: ResourceAny,
    index: u32,
) -> (Trampoline, ResourceAny) {
    let address = trampoline
        .on(owner, |trampoline, store| {
            let steps = trampoline.dbdcx_functions_table_function().work_step();
            let local = steps.call_create_local(&mut *store, step, index)?;
            trampoline
                .dbdcx_trampoline_transfer()
                .call_detach_work_step_local(&mut *store, local)
        })
        .unwrap();
    let mut own = component.trampoline().unwrap();
    let local = own
        .on(owner, |trampoline, store| {
            let local = trampoline
                .dbdcx_trampoline_transfer()
                .call_attach_work_step_local(&mut *store, address)?;
            let locals = trampoline.dbdcx_functions_table_function().work_step_local();
            let prepared = locals.call_prepare(&mut *store, local)?;
            assert!(matches!(prepared, Completion::Done), "{prepared:?}");
            Ok(local)
        })
        .unwrap();
    (own, local)
}

fn drop_resource(trampoline: &mut Trampoline, owner: &mut Option<Instance>, resource: ResourceAny) {
    trampoline
        .on(owner, |_, store| resource.resource_drop(&mut *store))
        .unwrap();
}

/// Answers a request with `page <n>`.
fn answer(component: &TrampolineRuntime, request: u32) {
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
    assert!(!http.is_pending(request));
}

/// A local between its calls. Its trampoline goes where it goes.
struct Local {
    trampoline: Trampoline,
    resource: ResourceAny,
    /// Whether its call waits, and on which thread it returned
    suspended_on: Option<usize>,
}

#[derive(Default)]
struct Run {
    outputs: Vec<Vec<u8>>,
    migrations: usize,
    threads: HashSet<usize>,
}

/// Runs the locals of a work step on threads, each with an instance of the module. Whichever thread is free takes the
/// next local, also one that waited on another thread.
fn run_locals(
    component: &TrampolineRuntime,
    instances: Vec<Option<Instance>>,
    locals: Vec<Local>,
) -> (Vec<Option<Instance>>, Run) {
    let (active, ready, run) = (locals.len(), VecDeque::from(locals), Mutex::new(Run::default()));
    let (queue, changed) = (Mutex::new((ready, active)), Condvar::new());
    let work = |thread: usize, mut instance: Option<Instance>| {
        loop {
            let mut local = {
                let mut state = queue.lock().unwrap();
                loop {
                    match state.0.pop_front() {
                        Some(local) => break local,
                        None if state.1 == 0 => return instance,
                        None => state = changed.wait(state).unwrap(),
                    }
                }
            };
            let resume = local.suspended_on.is_some();
            {
                let mut run = run.lock().unwrap();
                run.migrations += usize::from(local.suspended_on.is_some_and(|other| other != thread));
                run.threads.insert(thread);
            }
            let resource = local.resource;
            let worked = local.trampoline.on(&mut instance, |trampoline, store| {
                let locals = trampoline.dbdcx_functions_table_function().work_step_local();
                if resume {
                    locals.call_work_resume(&mut *store, resource)
                } else {
                    locals.call_work(&mut *store, resource)
                }
            });
            local.suspended_on = Some(thread);
            match worked.unwrap() {
                Worked::Output(output) => {
                    let bytes = component.runtime().heap().read(output.offset, output.length).unwrap();
                    run.lock().unwrap().outputs.push(bytes);
                }
                // One is enough
                Worked::Waiting(waits) => match waits[waits.len() - 1] {
                    Wait::Http(request) => answer(component, request),
                    Wait::Turn => {}
                    Wait::ExternalSource(handle) => {
                        component.runtime().external_sources().lock().unwrap().complete(handle)
                    }
                },
                Worked::More(_) => local.suspended_on = None,
                Worked::Failed(message) => panic!("{message}"),
                Worked::Done(_) => {
                    local
                        .trampoline
                        .on(&mut instance, |trampoline, store| {
                            let locals = trampoline.dbdcx_functions_table_function().work_step_local();
                            let finished = locals.call_finish(&mut *store, resource)?;
                            assert!(matches!(finished, Emitted::Done(_)), "{finished:?}");
                            resource.resource_drop(&mut *store)
                        })
                        .unwrap();
                    queue.lock().unwrap().1 -= 1;
                    changed.notify_all();
                    continue;
                }
            }
            queue.lock().unwrap().0.push_back(local);
            changed.notify_one();
        }
    };
    let instances = std::thread::scope(|scope| {
        let threads: Vec<_> = instances
            .into_iter()
            .enumerate()
            .map(|(thread, instance)| {
                let work = &work;
                scope.spawn(move || work(thread, instance))
            })
            .collect();
        threads.into_iter().map(|thread| thread.join().unwrap()).collect()
    });
    (instances, run.into_inner().unwrap())
}

/// The owner and further instances of the module.
fn instances(component: &TrampolineRuntime, count: usize) -> Vec<Option<Instance>> {
    let runtime = component.runtime();
    let mut owner = runtime.owner().unwrap();
    let attached: Vec<_> = (1..count)
        .map(|_| {
            let thread = runtime.reserve(&mut owner, 256 * 1024).unwrap();
            Some(runtime.attach(&thread).unwrap())
        })
        .collect();
    std::iter::once(Some(owner)).chain(attached).collect()
}

/// Runs the first work step of a table function without inputs.
fn run_table(component: &TrampolineRuntime, metadata: &[u8], threads: usize, locals: u32) -> Run {
    let mut instances = instances(component, threads);
    let owner = &mut instances[0];
    let (mut trampoline, executor) = executor(component, owner, metadata);
    let step = begin_work(&mut trampoline, owner, executor, locals);
    let locals = (0..locals)
        .map(|index| {
            let (trampoline, resource) = work_local(component, &mut trampoline, owner, step, index);
            Local {
                trampoline,
                resource,
                suspended_on: None,
            }
        })
        .collect();
    let (mut instances, run) = run_locals(component, instances, locals);
    trampoline
        .on(&mut instances[0], |trampoline, store| {
            let steps = trampoline.dbdcx_functions_table_function().work_step();
            let next = steps.call_finish(&mut *store, step)?;
            assert!(matches!(next, NextStep::Done(None)), "{next:?}");
            step.resource_drop(&mut *store)?;
            executor.resource_drop(&mut *store)
        })
        .unwrap();
    run
}

#[test]
fn threads_run_locals_in_parallel() {
    // Each morsel waits until the other arrived: they finish only if two threads are in the extension at once
    let component = load("scheduler");
    let call = metadata("rendezvous", &[("parties", 2)]).unwrap();
    let run = run_table(&component, &call, 2, 2);
    assert_eq!(run.outputs, [b"met", b"met"]);
    assert_eq!(run.threads.len(), 2);
}

#[test]
fn a_waiting_local_continues_on_another_thread() {
    let component = load("scheduler");
    let call = metadata("fetch_pages", &[("pages", 200)]).unwrap();
    let run = run_table(&component, &call, 3, 8);
    let mut outputs: Vec<_> = run
        .outputs
        .iter()
        .map(|o| String::from_utf8(o.clone()).unwrap())
        .collect();
    outputs.sort();
    let mut expected: Vec<_> = (0..200).map(|page| format!("page {page}")).collect();
    expected.sort();
    assert_eq!(outputs, expected);
    assert!(run.migrations > 0, "no local changed its thread");
    assert_eq!(component.runtime().http().lock().unwrap().live(), 0);
}

#[test]
fn a_local_waits_for_several_requests() {
    let component = load("scheduler");
    let call = metadata("prefetch_pages", &[("pages", 12), ("ahead", 4)]).unwrap();
    let mut outputs = run_table(&component, &call, 2, 1).outputs;
    outputs.sort();
    let mut expected: Vec<_> = (0..12).map(|page| format!("page {page}").into_bytes()).collect();
    expected.sort();
    assert_eq!(outputs, expected);
    let http = component.runtime().http().lock().unwrap();
    assert_eq!((http.max_pending(), http.live()), (4, 0));
}

#[test]
fn a_local_waits_for_an_external_source() {
    let component = load("external_sources");
    let files = [ExternalSourceFile::new("a", "0123456789")];
    let call = table_metadata("read_external_range", &["random", "2", "3"], &[], &[]).unwrap();
    let call = with_external_sources(&call, 0, 1, Some(&files)).unwrap();
    let sources = component.runtime().external_sources();
    sources.lock().unwrap().bind(1, Some(files.to_vec()));
    let run = run_table(&component, &call, 1, 1);
    assert_eq!(string_output(&run.outputs[0]).unwrap(), [Some("234".to_owned())]);
    assert_eq!(sources.lock().unwrap().live(), 0);
}

#[test]
fn a_planner_describes_a_call() {
    let component = load("inputs");
    let mut owner = instances(&component, 1).remove(0);
    let call = metadata("describe_inputs", &[]).unwrap();
    let (mut trampoline, document) = (component.trampoline().unwrap(), put(&mut owner, &call));
    let (planner, description) = trampoline
        .on(&mut owner, |trampoline, store| {
            let planners = trampoline.dbdcx_functions_table_function().planner();
            let planner = planners.call_constructor(&mut *store, document)?;
            Ok((planner, planners.call_describe(&mut *store, planner)?))
        })
        .unwrap();
    let Described::Done(description) = description else {
        panic!("expected a description, got {description:?}");
    };
    let heap = component.runtime().heap();
    let description = heap.read(description.offset, description.length).unwrap();
    let inputs = functions::parse_description(&description).unwrap().inputs;
    assert_eq!(
        inputs.iter().map(|input| input.serial).collect::<Vec<_>>(),
        [true, true, false]
    );
    drop_resource(&mut trampoline, &mut owner, planner);

    let (mut trampoline, document) = (
        component.trampoline().unwrap(),
        put(&mut owner, &metadata("nothing", &[]).unwrap()),
    );
    let described = trampoline.on(&mut owner, |trampoline, store| {
        let planners = trampoline.dbdcx_functions_table_function().planner();
        let planner = planners.call_constructor(&mut *store, document)?;
        planners.call_describe(&mut *store, planner)
    });
    assert!(matches!(described.unwrap(), Described::Failed(m) if m.contains("no table function named")));
}

#[test]
fn a_scalar_function_evaluates_batches_in_the_heap() {
    let component = load("simple");
    let mut owner = instances(&component, 1).remove(0);
    let call = with_inputs(&metadata("double", &[("drop_rows", 0)]).unwrap(), Kind::Scalar, 1).unwrap();
    let (mut trampoline, document) = (component.trampoline().unwrap(), put(&mut owner, &call));
    let heap = component.runtime().heap();
    let input = batch(&[1, 2, 3]).unwrap();
    let output = trampoline.on(&mut owner, |trampoline, store| {
        let functions = trampoline.dbdcx_functions_scalar_function();
        let executor = functions.executor().call_constructor(&mut *store, document)?;
        functions.executor().call_prepare(&mut *store, executor)?;
        let step = functions.executor().call_create_step(&mut *store, executor, 1)?;
        functions.step().call_prepare(&mut *store, step)?;
        let local = functions.step().call_create_local(&mut *store, step, 0)?;
        functions.step_local().call_prepare(&mut *store, local)?;
        let buffer = functions
            .step_local()
            .call_reserve(&mut *store, local, input.len() as u32)?;
        heap.write(buffer.offset, &input)?;
        let evaluated = functions.step_local().call_evaluate(&mut *store, local, buffer)?;
        let Evaluated::Done(column) = evaluated else {
            panic!("expected a column, got {evaluated:?}");
        };
        let output = heap.read(column.values.offset, column.values.length)?;
        for resource in [local, step, executor] {
            resource.resource_drop(&mut *store)?;
        }
        Ok(output)
    });
    let (_, values) = int64_output(&output.unwrap()).unwrap();
    assert_eq!(values, [Some(2), Some(4), Some(6)]);
}

#[test]
fn a_table_input_is_consumed_before_work_begins() {
    let component = load("inputs");
    let mut owner = instances(&component, 1).remove(0);
    let call = metadata("sum_rows", &[("serial", 0), ("emit_early", 0)]).unwrap();
    let (mut trampoline, executor) = executor(&component, &mut owner, &with_inputs(&call, Kind::Table, 1).unwrap());
    let heap = component.runtime().heap();
    let batches = [batch(&[1, 2]).unwrap(), batch(&[3, 4, 5]).unwrap()];
    trampoline
        .on(&mut owner, |trampoline, store| {
            let functions = trampoline.dbdcx_functions_table_function();
            let step = functions
                .executor()
                .call_create_input_step(&mut *store, executor, 0, 1, Some(5))?;
            functions.input_step().call_prepare(&mut *store, step)?;
            let local = functions.input_step().call_create_local(&mut *store, step, 0)?;
            let locals = functions.input_step_local();
            locals.call_prepare(&mut *store, local)?;
            for batch in &batches {
                let buffer = locals.call_reserve(&mut *store, local, batch.len() as u32)?;
                heap.write(buffer.offset, batch)?;
                let consumed = locals.call_consume(&mut *store, local, buffer)?;
                assert!(matches!(consumed, Emitted::Done(_)), "{consumed:?}");
            }
            locals.call_finish(&mut *store, local)?;
            local.resource_drop(&mut *store)?;
            let next = functions.input_step().call_finish(&mut *store, step)?;
            assert!(matches!(next, NextStep::Done(None)), "{next:?}");
            step.resource_drop(&mut *store)
        })
        .unwrap();
    let step = begin_work(&mut trampoline, &mut owner, executor, 1);
    let (own, resource) = work_local(&component, &mut trampoline, &mut owner, step, 0);
    let local = Local {
        trampoline: own,
        resource,
        suspended_on: None,
    };
    let (_, run) = run_locals(&component, vec![owner], vec![local]);
    assert_eq!(run.outputs, [b"sum 15, 5 rows, 2 batches, 1 locals"]);
}

#[test]
fn dropping_a_local_cancels_it() {
    let component = load("scheduler");
    let mut owner = instances(&component, 1).remove(0);

    let call = metadata("fetch_pages", &[("pages", 1)]).unwrap();
    let (mut trampoline, fetch) = executor(&component, &mut owner, &call);
    let step = begin_work(&mut trampoline, &mut owner, fetch, 1);
    let (mut own, local) = work_local(&component, &mut trampoline, &mut owner, step, 0);
    let worked = own.on(&mut owner, |trampoline, store| {
        let locals = trampoline.dbdcx_functions_table_function().work_step_local();
        locals.call_work(&mut *store, local)
    });
    assert!(matches!(worked.unwrap(), Worked::Waiting(waits) if matches!(waits[..], [Wait::Http(_)])));
    assert_eq!(component.runtime().http().lock().unwrap().live(), 1);
    drop_resource(&mut own, &mut owner, local);
    assert_eq!(component.runtime().http().lock().unwrap().live(), 0);
}

/// The state of a local is gone with it, and nothing was dropped when the locals changed their trampoline.
#[test]
fn dropping_a_local_tears_it_down() {
    let component = load("lifecycle");
    let mut owner = instances(&component, 1).remove(0);
    let (mut trampoline, count) = executor(&component, &mut owner, &metadata("live_states", &[]).unwrap());
    let step = begin_work(&mut trampoline, &mut owner, count, 2);
    let (mut first, dropped) = work_local(&component, &mut trampoline, &mut owner, step, 0);
    let (mut second, local) = work_local(&component, &mut trampoline, &mut owner, step, 1);
    let live = |trampoline: &mut Trampoline, owner: &mut Option<Instance>, local, resume: bool| {
        let worked = trampoline.on(owner, |trampoline, store| {
            let locals = trampoline.dbdcx_functions_table_function().work_step_local();
            match resume {
                true => locals.call_work_resume(&mut *store, local),
                false => locals.call_work(&mut *store, local),
            }
        });
        match worked.unwrap() {
            Worked::Output(output) => component.runtime().heap().read(output.offset, output.length).unwrap(),
            Worked::Done(_) => Vec::new(),
            other => panic!("expected output, got {other:?}"),
        }
    };
    assert_eq!(live(&mut second, &mut owner, local, false), b"1 steps, 2 locals");
    assert_eq!(live(&mut second, &mut owner, local, true), b"");
    drop_resource(&mut first, &mut owner, dropped);
    assert_eq!(live(&mut second, &mut owner, local, false), b"1 steps, 1 locals");
}

#[test]
fn wasmtime_checks_the_resources() {
    let component = load("lifecycle");
    let mut owner = instances(&component, 1).remove(0);
    let call = metadata("chain", &[("steps", 1)]).unwrap();

    let (mut trampoline, chain) = executor(&component, &mut owner, &call);
    let step = begin_work(&mut trampoline, &mut owner, chain, 1);
    let work = |trampoline: &mut Trampoline, owner: &mut Option<Instance>| {
        trampoline.on(owner, |trampoline, store| {
            let locals = trampoline.dbdcx_functions_table_function().work_step_local();
            locals.call_work(&mut *store, step)
        })
    };
    assert!(work(&mut trampoline, &mut owner).is_err(), "a step is no local");
    // The host made a mistake: it cannot use this trampoline anymore, but the instance and other trampolines
    let finish = |trampoline: &mut Trampoline, owner: &mut Option<Instance>, step: ResourceAny| {
        trampoline.on(owner, |trampoline, store| {
            let steps = trampoline.dbdcx_functions_table_function().work_step();
            steps.call_finish(&mut *store, step)
        })
    };
    assert!(
        finish(&mut trampoline, &mut owner, step).is_err(),
        "the trampoline cannot be used"
    );

    let (mut trampoline, chain) = executor(&component, &mut owner, &call);
    let step = begin_work(&mut trampoline, &mut owner, chain, 1);
    drop_resource(&mut trampoline, &mut owner, step);
    assert!(
        finish(&mut trampoline, &mut owner, step).is_err(),
        "the step was dropped"
    );
}
