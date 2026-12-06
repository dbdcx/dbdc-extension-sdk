//! Cooperative suspension (worker contract, Step ABI and Scheduling): HTTP waits (-2), output (-1) and yields (-3)
//! return from the step, so instances are free while morsels wait, and morsels resume on any instance.

mod common;

use std::time::Duration;

use dbdcx_testhost_native::functions::{Kind, OP_WORK, metadata};
use dbdcx_testhost_native::scheduler::{Pool, RunOptions, run_call_site};
use dbdcx_testhost_native::{Status, WorkerOptions};

use common::{runtime, serve_pages, suspend_worker};

#[test]
fn http_waits_free_instances_and_morsels_resume_anywhere() {
    const PAGES: usize = 24;
    let runtime = runtime(2);
    let worker = suspend_worker(WorkerOptions::default());
    serve_pages(&worker, &runtime, Duration::from_millis(20));
    let mut pool = Pool::new(&worker, 2).unwrap();

    let metadata = metadata("fetch_pages", Kind::Table, &[("pages", PAGES as i64)]);
    let options = RunOptions {
        locals: 12,
        yield_interval: None,
    };
    let run = run_call_site(&mut pool, &metadata, &runtime, &options).unwrap();

    let mut pages: Vec<String> = run
        .outputs
        .iter()
        .map(|o| String::from_utf8(o.clone()).unwrap())
        .collect();
    pages.sort();
    let mut expected: Vec<String> = (0..PAGES).map(|page| format!("page {page}")).collect();
    expected.sort();
    assert_eq!(pages, expected);
    assert_eq!(run.reports.iter().map(|r| r.progress).sum::<u64>(), PAGES as u64);
    assert!(run.http_waits >= PAGES, "every page waits on HTTP: {run:?}");
    // 3 instances, but up to 12 morsels waited on HTTP at once: waiting morsels hold no instance
    assert!(
        worker.http().max_in_flight() > 3,
        "in flight: {}",
        worker.http().max_in_flight()
    );
    assert!(run.migrations > 0, "no morsel resumed on another instance: {run:?}");
    assert_eq!(worker.http().live(), 0, "every request was dropped by the guest");
    pool.release().unwrap();
}

#[test]
fn the_yield_flag_hands_the_instance_back() {
    let runtime = runtime(1);
    let worker = suspend_worker(WorkerOptions::default());
    let mut pool = Pool::new(&worker, 1).unwrap();

    let metadata = metadata("cooperative_spin", Kind::Table, &[("iterations", 20_000_000)]);
    let options = RunOptions {
        locals: 1,
        yield_interval: Some(Duration::from_millis(1)),
    };
    let run = run_call_site(&mut pool, &metadata, &runtime, &options).unwrap();

    assert_eq!(run.outputs.len(), 1);
    assert!(run.yields > 0, "the morsel never yielded: {run:?}");
    let reported: u64 = run
        .reports
        .iter()
        .flat_map(|r| &r.metrics)
        .filter(|(id, _)| *id == 1)
        .map(|(_, v)| v)
        .sum();
    assert_eq!(reported, run.yields as u64, "the yields metric counts every yield");
    pool.release().unwrap();
}

#[test]
fn cancellation_releases_every_kind_of_suspension() {
    let runtime = runtime(1);
    let worker = suspend_worker(WorkerOptions::default());
    let mut owner = worker.owner().unwrap();

    // -2: a request that never answers in time
    serve_pages(&worker, &runtime, Duration::from_secs(60));
    let pages = metadata("fetch_pages", Kind::Table, &[("pages", 1)]);
    let shared = owner.create_shared(&pages).unwrap();
    let step = owner.start(shared).unwrap();
    let local = owner.create_local(shared, step.id, &pages).unwrap();
    let Status::Http { continuation, .. } = owner.step_raw(OP_WORK, local, 0, 0).unwrap() else {
        panic!("expected an HTTP wait");
    };
    assert!(matches!(owner.cancel(continuation).unwrap(), Status::Done { .. }));
    assert_eq!(worker.http().live(), 0, "canceling dropped the request");
    owner.drop_local(local).unwrap();
    owner.drop_shared(shared).unwrap();

    // -1: offered output
    serve_pages(&worker, &runtime, Duration::ZERO);
    let shared = owner.create_shared(&pages).unwrap();
    let local = owner.create_local(shared, step.id, &pages).unwrap();
    let Status::Http { continuation, request } = owner.step_raw(OP_WORK, local, 0, 0).unwrap() else {
        panic!("expected an HTTP wait");
    };
    runtime.block_on(worker.http().ready(request));
    let Status::Output { continuation, output } = owner.resume(continuation).unwrap() else {
        panic!("expected output");
    };
    assert_eq!(output, b"page 0");
    assert!(matches!(owner.cancel(continuation).unwrap(), Status::Done { .. }));
    owner.drop_local(local).unwrap();
    owner.drop_shared(shared).unwrap();

    // -3: a yield, requested while the morsel spins
    let spin = metadata("cooperative_spin", Kind::Table, &[("iterations", 200_000_000)]);
    let shared = owner.create_shared(&spin).unwrap();
    let step = owner.start(shared).unwrap();
    let local = owner.create_local(shared, step.id, &spin).unwrap();
    let (heap, flag) = (worker.heap().clone(), owner.yield_flag());
    let setter = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(20));
        heap.write_u32(flag, 1).unwrap();
    });
    let Status::Yield { continuation } = owner.step_raw(OP_WORK, local, 0, 0).unwrap() else {
        panic!("expected a yield");
    };
    setter.join().unwrap();
    assert!(matches!(owner.cancel(continuation).unwrap(), Status::Done { .. }));
    owner.drop_local(local).unwrap();
    owner.drop_shared(shared).unwrap();
}
