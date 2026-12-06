//! The host core's scheduler natively: instances run steps in parallel on their own threads, morsels suspend on HTTP
//! and yield, and continuations resume on any instance. The browser tests run the same scheduler with Web Workers.

mod common;

use dbdcx_test_core::{EngineExt, Host, HttpResponse, Status, functions};
use dbdcx_test_native::WorkerOptions;
use dbdcx_test_native::functions::{Kind, OP_WORK, metadata};
use dbdcx_test_native::pool::Pool;

use common::{GatedPages, YieldSetter, run, suspend_worker};

#[test]
fn every_instance_runs_and_waiting_morsels_hold_none() {
    const PAGES: usize = 24;
    const LOCALS: usize = 8;
    let worker = suspend_worker(WorkerOptions::default());
    let pool = Pool::new(&worker, 2).unwrap();
    let pages = GatedPages::new(LOCALS);
    let run = run(
        &worker,
        &pool,
        &pages,
        &metadata("fetch_pages", Kind::Table, &[("pages", PAGES as i64)]),
        LOCALS,
    );

    let mut outputs: Vec<String> = run
        .outputs
        .iter()
        .map(|o| String::from_utf8(o.clone()).unwrap())
        .collect();
    outputs.sort();
    let mut expected: Vec<String> = (0..PAGES).map(|page| format!("page {page}")).collect();
    expected.sort();
    assert_eq!(outputs, expected);
    assert_eq!(run.reports.iter().map(|r| r.progress).sum::<u64>(), PAGES as u64);
    // Once the gate is open, a request can be answered before its morsel asks again, so not every page waits
    assert!(run.http_waits >= LOCALS - 2, "{run:?}");
    assert!(
        pages.opened(),
        "all {LOCALS} requests were in flight at once, from 3 instances: {run:?}"
    );
    // When the gate opened, every morsel had sent its request; at most the 2 steps still running on the other
    // instances had not reported their wait yet. So at least 6 morsels waited at once, more than there are instances.
    assert!(run.max_waiting >= LOCALS - 2, "{run:?}");
    assert_eq!(run.max_running, 3, "a step was started on every instance: {run:?}");
    assert_eq!(
        worker.http().lock().unwrap().live(),
        0,
        "every request was dropped by the guest"
    );
    pool.release().unwrap();
}

#[test]
fn morsels_on_different_instances_run_at_the_same_time() {
    // Each morsel waits until the other arrived: they finish only if two instances run them in parallel
    let worker = suspend_worker(WorkerOptions::default());
    let pool = Pool::new(&worker, 1).unwrap();
    let run = run(
        &worker,
        &pool,
        &GatedPages::new(0),
        &metadata("rendezvous", Kind::Table, &[("parties", 2)]),
        2,
    );
    assert_eq!(run.outputs, vec![b"met".to_vec(), b"met".to_vec()]);
    pool.release().unwrap();
}

#[test]
fn a_continuation_resumes_on_another_instance() {
    let worker = suspend_worker(WorkerOptions::default());
    let pool = Pool::new(&worker, 1).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let pages = GatedPages::new(0);
    let host = Host {
        engine: &pool,
        http: worker.http(),
        transport: &pages,
    };
    runtime.block_on(async {
        let metadata = metadata("fetch_pages", Kind::Table, &[("pages", 1)]);
        let query = functions::prepare_query(host, &metadata).await.unwrap();
        let first = functions::first_work_step(&pool, 0, query)
            .await
            .unwrap()
            .expect("a work step");
        let (step, locals) = functions::prepare_work_step(host, query, &first, 1).await.unwrap();
        let local = locals[0];

        // Suspends on instance 0 ...
        let Status::Http { continuation, request } = pool.step_raw(0, OP_WORK, local, 0, 0).await.unwrap() else {
            panic!("expected an HTTP wait");
        };
        let response = HttpResponse {
            status: 200,
            headers: vec![],
            body: b"page 0".to_vec(),
        };
        worker.http().lock().unwrap().complete(request, response);
        // ... and continues on instance 1, which reads the response that instance 0 asked for
        let Status::Output { continuation, output } = pool.resume(1, continuation).await.unwrap() else {
            panic!("expected output");
        };
        assert_eq!(output, b"page 0");
        let Status::Done {
            report: Some(report), ..
        } = pool.resume(1, continuation).await.unwrap()
        else {
            panic!("expected the end of the morsel");
        };
        assert_eq!(report.progress, 1);
        functions::destroy_local_step_state(&pool, 0, local).await.unwrap();
        functions::destroy_step(&pool, 0, step).await.unwrap();
        functions::destroy_query(&pool, 0, query).await.unwrap();
    });
    pool.release().unwrap();
}

#[test]
fn the_yield_flag_hands_the_instance_back() {
    let worker = suspend_worker(WorkerOptions::default());
    let pool = Pool::new(&worker, 1).unwrap();
    let setter = YieldSetter::start(worker.heap(), pool.yield_flags());
    let run = run(
        &worker,
        &pool,
        &GatedPages::new(0),
        &metadata("wait_for_yield_request", Kind::Table, &[]),
        1,
    );
    drop(setter);

    assert_eq!(run.outputs, vec![b"yielded".to_vec()]);
    assert_eq!(run.yields, 1, "{run:?}");
    let reported: u64 = run
        .reports
        .iter()
        .flat_map(|r| &r.metrics)
        .filter(|(id, _)| *id == 1)
        .map(|(_, v)| v)
        .sum();
    assert_eq!(reported, 1, "the yields metric counts the yield");
    pool.release().unwrap();
}
