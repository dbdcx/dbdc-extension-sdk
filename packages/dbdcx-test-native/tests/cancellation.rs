//! Cancellation (runtime contract, Resources): dropping a resource cancels its call, wherever it waits, and releases
//! the output and the requests of the call. The other resources stay as they are.

mod common;

use dbdcx_test_core::functions::Outcome;
use dbdcx_test_core::{Function, HttpResponse, Resource, ResourceType, Value};
use dbdcx_test_native::functions::{
    Kind, Operator, WorkStep, metadata, operator, planned_call, work_step, work_step_local,
};
use dbdcx_test_native::{Instance, Runtime, RuntimeOptions, Status, Wait};

use common::{YieldSetter, suspend_runtime};

fn live_requests(runtime: &Runtime) -> usize {
    runtime.http().lock().unwrap().live()
}

fn answer(runtime: &Runtime, request: u32, body: &[u8]) {
    let response = HttpResponse {
        status: 200,
        headers: vec![],
        body: body.to_vec(),
    };
    runtime.http().lock().unwrap().complete(request, response);
}

#[test]
fn a_morsel_is_canceled_wherever_it_waits() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    let work = work_step_local::WORK;

    // For a request that never gets an answer
    let pages = metadata("fetch_pages", Kind::Table, &[("pages", 1)]);
    let site = owner.call_site(&pages).unwrap();
    let status = owner.start(work, site.local, &[]).unwrap();
    assert!(matches!(status, Status::Waiting(Wait::Http(_))), "{status:?}");
    assert_eq!(live_requests(&runtime), 1);
    owner.drop_call_site(site).unwrap();
    assert_eq!(live_requests(&runtime), 0, "canceling dropped the request");

    // For the host to take its output
    let site = owner.call_site(&pages).unwrap();
    let Status::Waiting(Wait::Http(request)) = owner.start(work, site.local, &[]).unwrap() else {
        panic!("expected an HTTP wait");
    };
    answer(&runtime, request, b"page 0");
    let output = owner.resume(work, site.local).unwrap();
    assert_eq!(output, Status::Output(b"page 0".to_vec()));
    owner.drop_call_site(site).unwrap();

    // For its turn; the morsel spins until the setter asks for it
    let wait = metadata("wait_for_yield_request", Kind::Table, &[]);
    let site = owner.call_site(&wait).unwrap();
    let setter = YieldSetter::start(runtime.heap(), vec![owner.yield_flag()]);
    let status = owner.start(work, site.local, &[]).unwrap();
    assert_eq!(status, Status::Waiting(Wait::Turn));
    drop(setter);
    owner.drop_call_site(site).unwrap();
}

/// Calls a function of fetch_in_lifecycle, which waits on HTTP; returns the request.
fn start<R: ResourceType, T: Outcome>(
    owner: &mut Instance,
    function: Function<R, T>,
    resource: Resource<R>,
    arguments: &[Value],
) -> u32 {
    match owner.start(function, resource, arguments).unwrap() {
        Status::Waiting(Wait::Http(request)) => request,
        _ => panic!("expected {} to wait on HTTP", function.name),
    }
}

/// Calls a function and runs it to its end.
fn complete<R: ResourceType, T: Outcome>(
    runtime: &Runtime,
    owner: &mut Instance,
    function: Function<R, T>,
    resource: Resource<R>,
    arguments: &[Value],
) -> T::Done {
    let request = start(owner, function, resource, arguments);
    answer(runtime, request, b"page");
    match owner.resume(function, resource).unwrap() {
        Status::Done(done) => done,
        _ => panic!("expected the end of {}", function.name),
    }
}

/// Calls a function and drops its resource while it waits.
fn cancel<R: ResourceType, T: Outcome>(
    runtime: &Runtime,
    owner: &mut Instance,
    function: Function<R, T>,
    resource: Resource<R>,
    arguments: &[Value],
) {
    start(owner, function, resource, arguments);
    owner.drop(resource).unwrap();
    let name = function.name;
    assert_eq!(live_requests(runtime), 0, "canceling {name} dropped the request");
    assert!(owner.resume(function, resource).is_err(), "{name} is gone");
}

/// A prepared operator of fetch_in_lifecycle and its first work step.
fn begin(runtime: &Runtime, owner: &mut Instance, metadata: &[Value]) -> (Resource<Operator>, Resource<WorkStep>) {
    let operator = owner.construct(metadata).unwrap();
    complete(runtime, owner, operator::PREPARE, operator, &[]);
    let first = complete(runtime, owner, operator::BEGIN_WORK, operator, &[]);
    (operator, first.expect("a work step").step)
}

#[test]
fn calls_around_the_morsels_are_canceled_with_their_resource() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();

    let infer = metadata("infer_schema", Kind::Table, &[]);
    let arguments = [owner.put(&infer).unwrap().into(), (infer.len() as u32).into()];
    let call = owner.construct(&arguments).unwrap();
    cancel(&runtime, &mut owner, planned_call::DESCRIBE, call, &[]);

    let fetch = metadata("fetch_in_lifecycle", Kind::Table, &[]);
    let arguments = [owner.put(&fetch).unwrap().into(), (fetch.len() as u32).into()];
    let canceled = owner.construct(&arguments).unwrap();
    cancel(&runtime, &mut owner, operator::PREPARE, canceled, &[]);
    let canceled = owner.construct(&arguments).unwrap();
    complete(&runtime, &mut owner, operator::PREPARE, canceled, &[]);
    cancel(&runtime, &mut owner, operator::BEGIN_WORK, canceled, &[]);

    let (operator, canceled) = begin(&runtime, &mut owner, &arguments);
    cancel(&runtime, &mut owner, work_step::PREPARE, canceled, &[1.into()]);
    owner.drop(operator).unwrap();

    let (operator, step) = begin(&runtime, &mut owner, &arguments);
    complete(&runtime, &mut owner, work_step::PREPARE, step, &[1.into()]);
    let canceled = owner.create(work_step::CREATE_LOCAL, step, &[0.into()]).unwrap();
    cancel(&runtime, &mut owner, work_step_local::PREPARE, canceled, &[]);
    // A canceled local leaves the step as it is
    let local = owner.create(work_step::CREATE_LOCAL, step, &[0.into()]).unwrap();
    complete(&runtime, &mut owner, work_step_local::PREPARE, local, &[]);
    owner.drop(local).unwrap();
    cancel(&runtime, &mut owner, work_step::FINISH, step, &[]);
    owner.drop(operator).unwrap();
    assert_eq!(runtime.resources().lock().unwrap().live(), 0);
}

#[test]
fn dropping_a_local_tears_down_its_state() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let mut owner = runtime.owner().unwrap();
    let call = metadata("live_states", Kind::Table, &[]);
    let (work, finish) = (work_step_local::WORK, work_step_local::FINISH);
    let live = |steps: u32, locals: u32| Status::Output(format!("{steps} steps, {locals} locals").into_bytes());

    // Every time, the states before are gone
    for end in ["finished", "only prepared", "while its output is offered"] {
        let site = owner.call_site(&call).unwrap();
        let ended = owner.prepare_work_local(site.step, 1).unwrap();
        match end {
            "finished" => {
                owner.complete(finish, ended, &[]).unwrap();
            }
            "while its output is offered" => {
                assert_eq!(owner.start(work, ended, &[]).unwrap(), live(1, 2), "{end}");
            }
            _ => {}
        }
        owner.drop(ended).unwrap();
        assert_eq!(owner.start(work, site.local, &[]).unwrap(), live(1, 1), "{end}");
        owner.drop_call_site(site).unwrap();
    }
    assert_eq!(runtime.resources().lock().unwrap().live(), 0);
}
