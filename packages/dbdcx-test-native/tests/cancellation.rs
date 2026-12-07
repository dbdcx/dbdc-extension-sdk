//! Cancellation (worker contract, Status): canceling at -1, -2 and -3 releases the suspended morsel with its output and
//! requests, and gives its local back. Canceling a suspended `describe-call` or prepare operation leaves nothing to
//! destroy.

mod common;

use dbdcx_test_core::HttpResponse;
use dbdcx_test_native::functions::{
    Kind, OP_BEGIN_WORK, OP_DESCRIBE_CALL, OP_DESTROY_QUERY, OP_DESTROY_STEP, OP_FINISH_STEP,
    OP_PREPARE_LOCAL_STEP_STATE, OP_PREPARE_QUERY, OP_PREPARE_STEP, OP_WORK, local_step_setup, metadata, parse_step,
    work_step_setup,
};
use dbdcx_test_native::{Instance, Status, Worker, WorkerOptions};

use common::{YieldSetter, suspend_worker};

#[test]
fn cancellation_releases_every_kind_of_suspension() {
    let worker = suspend_worker(WorkerOptions::default());
    let mut owner = worker.owner().unwrap();

    // -2: a request that never gets an answer
    let pages = metadata("fetch_pages", Kind::Table, &[("pages", 1)]);
    let site = owner.call_site(&pages).unwrap();
    let Status::Http { continuation, .. } = owner.step_raw(OP_WORK, site.local, 0, 0).unwrap() else {
        panic!("expected an HTTP wait");
    };
    assert!(matches!(owner.cancel(continuation).unwrap(), Status::Done { .. }));
    assert_eq!(worker.http().lock().unwrap().live(), 0, "canceling dropped the request");
    owner.destroy_call_site(site).unwrap();

    // -1: offered output
    let site = owner.call_site(&pages).unwrap();
    let Status::Http { continuation, request } = owner.step_raw(OP_WORK, site.local, 0, 0).unwrap() else {
        panic!("expected an HTTP wait");
    };
    let response = HttpResponse {
        status: 200,
        headers: vec![],
        body: b"page 0".to_vec(),
    };
    worker.http().lock().unwrap().complete(request, response);
    let Status::Output { continuation, output } = owner.resume(continuation).unwrap() else {
        panic!("expected output");
    };
    assert_eq!(output, b"page 0");
    assert!(matches!(owner.cancel(continuation).unwrap(), Status::Done { .. }));
    owner.destroy_call_site(site).unwrap();

    // -3: a yield; the morsel spins until the setter asks for it
    let wait = metadata("wait_for_yield_request", Kind::Table, &[]);
    let site = owner.call_site(&wait).unwrap();
    let setter = YieldSetter::start(worker.heap(), vec![owner.yield_flag()]);
    let Status::Yield { continuation } = owner.step_raw(OP_WORK, site.local, 0, 0).unwrap() else {
        panic!("expected a yield");
    };
    drop(setter);
    assert!(matches!(owner.cancel(continuation).unwrap(), Status::Done { .. }));
    owner.destroy_call_site(site).unwrap();
}

/// Starts an operation that waits on HTTP and cancels it. While it waits, `parent` (a destroy
/// operation and its handle) must be refused.
fn cancel_while_waiting(
    worker: &Worker,
    owner: &mut Instance,
    (operation, handle, input): (u32, u32, &[u8]),
    parent: Option<(u32, u32)>,
) {
    let (pointer, length) = owner.put_input(input).unwrap();
    let Status::Http { continuation, .. } = owner.step_raw(operation, handle, pointer, length).unwrap() else {
        panic!("expected operation {operation:#06x} to wait on HTTP");
    };
    if let Some((destroy, parent)) = parent {
        let status = owner.step(destroy, parent, &[]).unwrap();
        assert!(
            matches!(status, Status::Error(_)),
            "{destroy:#06x} during {operation:#06x}: {status:?}"
        );
    }
    assert!(matches!(owner.cancel(continuation).unwrap(), Status::Done { .. }));
    if pointer != 0 {
        owner.call::<u32, ()>("dbdcx_worker_free", pointer).unwrap();
    }
    assert_eq!(worker.http().lock().unwrap().live(), 0, "canceling dropped the request");
}

/// Runs an operation of fetch_in_lifecycle to its end: one HTTP wait, then the handle or the payload.
fn complete(worker: &Worker, owner: &mut Instance, (operation, handle, input): (u32, u32, &[u8])) -> (u32, Vec<u8>) {
    let (pointer, length) = owner.put_input(input).unwrap();
    let Status::Http { continuation, request } = owner.step_raw(operation, handle, pointer, length).unwrap() else {
        panic!("expected operation {operation:#06x} to wait on HTTP");
    };
    let response = HttpResponse {
        status: 200,
        headers: vec![],
        body: b"page".to_vec(),
    };
    worker.http().lock().unwrap().complete(request, response);
    let Status::Done { value, payload, .. } = owner.resume(continuation).unwrap() else {
        panic!("expected the end of operation {operation:#06x}");
    };
    if pointer != 0 {
        owner.call::<u32, ()>("dbdcx_worker_free", pointer).unwrap();
    }
    (value, payload)
}

#[test]
fn cancellation_releases_suspended_operations_around_the_morsels() {
    let worker = suspend_worker(WorkerOptions::default());
    let mut owner = worker.owner().unwrap();

    let infer = metadata("infer_schema", Kind::Table, &[]);
    cancel_while_waiting(&worker, &mut owner, (OP_DESCRIBE_CALL, 0, infer.as_slice()), None);

    let metadata = metadata("fetch_in_lifecycle", Kind::Table, &[]);
    let prepare_query = (OP_PREPARE_QUERY, 0, metadata.as_slice());
    cancel_while_waiting(&worker, &mut owner, prepare_query, None);
    let (query, _) = complete(&worker, &mut owner, prepare_query);

    let begin_work: (u32, u32, &[u8]) = (OP_BEGIN_WORK, query, &[]);
    cancel_while_waiting(&worker, &mut owner, begin_work, Some((OP_DESTROY_QUERY, query)));
    // begin-work consumes the query, so after it was canceled the host only destroys
    let again = owner.step(OP_BEGIN_WORK, query, &[]).unwrap();
    assert!(matches!(again, Status::Error(_)), "{again:?}");
    owner.destroy_query(query).unwrap();

    let (query, _) = complete(&worker, &mut owner, prepare_query);
    let begin_work: (u32, u32, &[u8]) = (OP_BEGIN_WORK, query, &[]);
    let (_, payload) = complete(&worker, &mut owner, begin_work);
    let first = parse_step(&payload).unwrap();
    let setup = work_step_setup(&first, 1);
    let prepare_step = (OP_PREPARE_STEP, query, setup.as_slice());
    cancel_while_waiting(&worker, &mut owner, prepare_step, Some((OP_DESTROY_QUERY, query)));
    let (step, _) = complete(&worker, &mut owner, prepare_step);

    let setup = local_step_setup(0);
    let prepare_local = (OP_PREPARE_LOCAL_STEP_STATE, step, setup.as_slice());
    cancel_while_waiting(&worker, &mut owner, prepare_local, Some((OP_DESTROY_STEP, step)));
    let (local, _) = complete(&worker, &mut owner, prepare_local);
    owner.destroy_local_step_state(local).unwrap();

    let finish_step: (u32, u32, &[u8]) = (OP_FINISH_STEP, step, &[]);
    cancel_while_waiting(&worker, &mut owner, finish_step, Some((OP_DESTROY_STEP, step)));

    // Nothing that was canceled keeps a parent alive
    owner.destroy_step(step).unwrap();
    owner.destroy_query(query).unwrap();
}
