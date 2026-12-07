//! The host core's scheduler natively: instances run calls in parallel on their own threads, morsels wait on HTTP and
//! yield, and resume on any instance. The browser tests run the same scheduler with Web Workers.

mod common;

use dbdcx_test_core::{EngineExt, Host, HttpResponse, Status, Wait, functions};
use dbdcx_test_native::RuntimeOptions;
use dbdcx_test_native::functions::metadata;
use dbdcx_test_native::functions::table_function::{executor, work_step_local};
use dbdcx_test_native::pool::Pool;

use common::{GatedPages, YieldSetter, run, suspend_runtime};

#[test]
fn every_instance_runs_and_waiting_morsels_hold_none() {
    const PAGES: usize = 24;
    const LOCALS: usize = 8;
    let runtime = suspend_runtime(RuntimeOptions::default());
    let pool = Pool::new(&runtime, 2).unwrap();
    let pages = GatedPages::new(LOCALS);
    let run = run(
        &pool,
        &pages,
        &metadata("fetch_pages", &[("pages", PAGES as i64)]),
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
    // When the gate opened, every morsel had sent its request; at most the 2 calls still running on the other
    // instances had not reported their wait yet. So at least 6 morsels waited at once, more than there are instances.
    assert!(run.max_waiting >= LOCALS - 2, "{run:?}");
    assert_eq!(run.max_running, 3, "a call was started on every instance: {run:?}");
    assert_eq!(
        runtime.http().lock().unwrap().live(),
        0,
        "every request was dropped by the guest"
    );
    assert_eq!(
        runtime.resources().lock().unwrap().live(),
        0,
        "every resource was dropped by the host"
    );
    pool.release().unwrap();
}

#[test]
fn morsels_on_different_instances_run_at_the_same_time() {
    // Each morsel waits until the other arrived: they finish only if two instances run them in parallel
    let runtime = suspend_runtime(RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let run = run(
        &pool,
        &GatedPages::new(0),
        &metadata("rendezvous", &[("parties", 2)]),
        2,
    );
    assert_eq!(run.outputs, vec![b"met".to_vec(), b"met".to_vec()]);
    pool.release().unwrap();
}

#[test]
fn a_call_resumes_on_another_instance() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let tokio = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let pages = GatedPages::new(0);
    let host = Host {
        engine: &pool,
        http: runtime.http(),
        transport: &pages,
        external_sources: runtime.external_sources(),
    };
    tokio.block_on(async {
        let metadata = metadata("fetch_pages", &[("pages", 1)]);
        let executor = functions::prepare_executor(host, executor::PREPARE, &metadata)
            .await
            .unwrap();
        let first = host.complete(executor::BEGIN_WORK, executor, &[]).await.unwrap();
        let step = first.expect("a work step").step;
        let local = functions::prepare_work_step(host, step, 1).await.unwrap()[0];

        // Waits on instance 0 ...
        let work = work_step_local::WORK;
        let Status::Waiting(Wait::Http(request)) = pool.start(0, work, local, &[]).await.unwrap() else {
            panic!("expected an HTTP wait");
        };
        let response = HttpResponse {
            status: 200,
            headers: vec![],
            body: b"page 0".to_vec(),
        };
        runtime.http().lock().unwrap().complete(request, response);
        // ... and continues on instance 1, which reads the response that instance 0 asked for
        let output = pool.resume(1, work, local).await.unwrap();
        assert_eq!(output, Status::Output(b"page 0".to_vec()));
        let Status::Done(morsel) = pool.resume(1, work, local).await.unwrap() else {
            panic!("expected the end of the morsel");
        };
        assert_eq!(morsel.report.progress, 1);
        pool.drop(0, local).await.unwrap();
        pool.drop(0, step).await.unwrap();
        pool.drop(0, executor).await.unwrap();
    });
    pool.release().unwrap();
}

#[test]
fn the_yield_flag_hands_the_instance_back() {
    let runtime = suspend_runtime(RuntimeOptions::default());
    let pool = Pool::new(&runtime, 1).unwrap();
    let setter = YieldSetter::start(runtime.heap(), pool.yield_flags());
    let run = run(&pool, &GatedPages::new(0), &metadata("wait_for_yield_request", &[]), 1);
    drop(setter);

    assert_eq!(run.outputs, vec![b"yielded".to_vec()]);
    assert_eq!(run.yields, 1, "{run:?}");
    let reported: u64 = run
        .reports
        .iter()
        .flat_map(|r| &r.metrics)
        .filter(|metric| metric.id == 1)
        .map(|metric| metric.value)
        .sum();
    assert_eq!(reported, 1, "the yields metric counts the yield");
    pool.release().unwrap();
}
