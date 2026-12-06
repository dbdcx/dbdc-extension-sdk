//! Cancellation (worker contract, Status): canceling at -1, -2 and -3 releases the suspended morsel with its output
//! and requests, and gives its local back.

mod common;

use dbdcx_test_core::HttpResponse;
use dbdcx_test_native::functions::{Kind, OP_WORK, metadata};
use dbdcx_test_native::{Status, WorkerOptions};

use common::{YieldSetter, suspend_worker};

#[test]
fn cancellation_releases_every_kind_of_suspension() {
    let worker = suspend_worker(WorkerOptions::default());
    let mut owner = worker.owner().unwrap();

    // -2: a request that never gets an answer
    let pages = metadata("fetch_pages", Kind::Table, &[("pages", 1)]);
    let shared = owner.create_shared(&pages).unwrap();
    let step = owner.start(shared).unwrap();
    let local = owner.create_local(shared, step.id, &pages).unwrap();
    let Status::Http { continuation, .. } = owner.step_raw(OP_WORK, local, 0, 0).unwrap() else {
        panic!("expected an HTTP wait");
    };
    assert!(matches!(owner.cancel(continuation).unwrap(), Status::Done { .. }));
    assert_eq!(worker.http().lock().unwrap().live(), 0, "canceling dropped the request");
    owner.drop_local(local).unwrap();
    owner.drop_shared(shared).unwrap();

    // -1: offered output
    let shared = owner.create_shared(&pages).unwrap();
    let local = owner.create_local(shared, step.id, &pages).unwrap();
    let Status::Http { continuation, request } = owner.step_raw(OP_WORK, local, 0, 0).unwrap() else {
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
    owner.drop_local(local).unwrap();
    owner.drop_shared(shared).unwrap();

    // -3: a yield; the morsel spins until the setter asks for it
    let wait = metadata("wait_for_yield_request", Kind::Table, &[]);
    let shared = owner.create_shared(&wait).unwrap();
    let step = owner.start(shared).unwrap();
    let local = owner.create_local(shared, step.id, &wait).unwrap();
    let setter = YieldSetter::start(worker.heap(), vec![owner.yield_flag()]);
    let Status::Yield { continuation } = owner.step_raw(OP_WORK, local, 0, 0).unwrap() else {
        panic!("expected a yield");
    };
    drop(setter);
    assert!(matches!(owner.cancel(continuation).unwrap(), Status::Done { .. }));
    owner.drop_local(local).unwrap();
    owner.drop_shared(shared).unwrap();
}
