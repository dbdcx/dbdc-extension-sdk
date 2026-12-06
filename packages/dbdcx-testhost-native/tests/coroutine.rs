//! The host core's coroutine scheduler natively: one host thread runs every step, the worker suspends on HTTP, and
//! requests run concurrently as futures on tokio. The browser tests run the same scheduler in the browser host module.

mod common;

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use dbdcx_testhost_core::coroutine::{Options, Transport, run_call_site};
use dbdcx_testhost_core::{HttpRequest, HttpResponse};
use dbdcx_testhost_native::WorkerOptions;
use dbdcx_testhost_native::functions::{Kind, metadata};
use dbdcx_testhost_native::scheduler::Pool;

use common::suspend_worker;

/// Answers `GET http://mock/pages/<n>` with `page <n>` after a delay that differs per page, so responses arrive out of
/// order.
struct Pages;

impl Transport for Pages {
    fn send(&self, request: HttpRequest) -> Pin<Box<dyn Future<Output = HttpResponse>>> {
        Box::pin(async move {
            let page: u64 = request.url.rsplit('/').next().and_then(|n| n.parse().ok()).unwrap_or(0);
            tokio::time::sleep(Duration::from_millis(5 + (page * 7) % 23)).await;
            HttpResponse {
                status: 200,
                headers: vec![],
                body: format!("page {page}").into_bytes(),
            }
        })
    }
}

#[test]
fn a_host_coroutine_drives_suspending_morsels_across_instances() {
    const PAGES: usize = 24;
    let worker = suspend_worker(WorkerOptions::default());
    let mut pool = Pool::new(&worker, 2).unwrap();
    let metadata = metadata("fetch_pages", Kind::Table, &[("pages", PAGES as i64)]);

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let table = worker.http().table().clone();
    let run = runtime
        .block_on(run_call_site(
            &mut pool,
            &table,
            &Pages,
            &metadata,
            &Options { locals: 8 },
        ))
        .unwrap();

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
    assert_eq!(run.http_waits, PAGES);
    assert!(
        run.max_waiting > 3,
        "more morsels waited than there are instances: {run:?}"
    );
    assert!(run.migrations > 0, "morsels resumed on other instances: {run:?}");
    assert_eq!(worker.http().live(), 0, "every request was dropped by the guest");
    pool.release().unwrap();
}
