//! Shared by the tests: the test workers and a mock HTTP service.

#![allow(dead_code)]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use dbdcx_testhost_native::http::{Handler, HttpResponse};
use dbdcx_testhost_native::{Worker, WorkerOptions};

/// The suspend worker (workers/suspend), set by the BUILD file.
pub fn suspend_worker(options: WorkerOptions) -> Worker {
    let path = PathBuf::from(std::env::var_os("DBDCX_SUSPEND_WASM").expect("DBDCX_SUSPEND_WASM is set by bazel test"));
    let bytes = std::fs::read(&path).unwrap_or_else(|e| panic!("reading {}: {e}", path.display()));
    Worker::load_with(&bytes, options).unwrap()
}

/// Answers `GET http://mock/pages/<n>` with `page <n>` after a delay.
pub fn serve_pages(worker: &Worker, runtime: &tokio::runtime::Runtime, delay: Duration) {
    let handler: Handler = Arc::new(move |request| {
        Box::pin(async move {
            tokio::time::sleep(delay).await;
            let page = request.url.rsplit('/').next().unwrap_or_default().to_owned();
            HttpResponse {
                status: 200,
                headers: vec![],
                body: format!("page {page}").into_bytes(),
            }
        })
    });
    worker.http().serve(runtime.handle().clone(), handler);
}

pub fn runtime(threads: usize) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_time()
        .build()
        .unwrap()
}
