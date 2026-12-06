//! Shared by the tests: the test extension, a gated mock HTTP transport, the host core's scheduler on wasmtime and a
//! thread that keeps setting yield flags.
//!
//! Nothing here depends on timing: the gate opens when enough requests were sent, the yield setter keeps setting until
//! it is stopped. A host that never meets a condition makes a test hang or, for the gate, fail with a message.

#![allow(dead_code)]

use std::cell::Cell;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use dbdcx_test_core::coroutine::{Options, Run, run_call_site};
use dbdcx_test_core::functions::batch;
use dbdcx_test_core::{HttpRequest, HttpResponse, Transport};
use dbdcx_test_native::pool::Pool;
use dbdcx_test_native::{Heap, Worker, WorkerOptions};
use tokio::sync::watch;

/// The suspend extension (packages/dbdcx-test-extensions/suspend): the same module that the browser tests load.
pub fn suspend_worker(options: WorkerOptions) -> Worker {
    let path = PathBuf::from(std::env::var_os("DBDCX_SUSPEND_WASM").expect("DBDCX_SUSPEND_WASM is set by bazel test"));
    let bytes = std::fs::read(&path).unwrap_or_else(|e| panic!("reading {}: {e}", path.display()));
    Worker::load_with(&bytes, options).unwrap()
}

/// Answers `GET http://mock/pages/<n>` with `page <n>`, but holds every response until `needed` requests were sent.
/// The scheduler sends a request right after the step that started it returned, so when the gate opens, `needed`
/// morsels are waiting on HTTP at the same time. If it never opens, responses are released after a minute and
/// `opened` stays false.
pub struct GatedPages {
    needed: usize,
    sent: Cell<usize>,
    gate: watch::Sender<bool>,
}

impl GatedPages {
    pub fn new(needed: usize) -> Self {
        Self {
            needed,
            sent: Cell::new(0),
            gate: watch::Sender::new(false),
        }
    }

    /// Whether the gate opened because enough requests were sent.
    pub fn opened(&self) -> bool {
        *self.gate.borrow()
    }
}

impl Transport for GatedPages {
    fn send(&self, request: HttpRequest) -> Pin<Box<dyn Future<Output = HttpResponse>>> {
        self.sent.set(self.sent.get() + 1);
        if self.sent.get() >= self.needed {
            self.gate.send_replace(true);
        }
        let mut gate = self.gate.subscribe();
        Box::pin(async move {
            tokio::select! {
                _ = gate.wait_for(|open| *open) => {}
                _ = tokio::time::sleep(Duration::from_secs(60)) => {}
            }
            let page = request.url.rsplit('/').next().unwrap_or_default().to_owned();
            HttpResponse {
                status: 200,
                headers: vec![],
                body: format!("page {page}").into_bytes(),
            }
        })
    }
}

/// Runs a call site without table input with the host core's scheduler: each instance on its own blocking thread.
pub fn run(worker: &Worker, pool: &Pool, transport: &dyn Transport, metadata: &[u8], locals: usize) -> Run {
    try_run(worker, pool, transport, metadata, locals, &[]).unwrap()
}

/// Like `run`, with the batches of every table input, each a list of values; returns errors.
pub fn try_run(
    worker: &Worker,
    pool: &Pool,
    transport: &dyn Transport,
    metadata: &[u8],
    locals: usize,
    inputs: &[Vec<Vec<i64>>],
) -> dbdcx_test_core::Result<Run> {
    let inputs = inputs
        .iter()
        .map(|batches| batches.iter().map(|values| batch(values)).collect())
        .collect::<dbdcx_test_core::Result<_>>()?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .unwrap();
    let table = worker.http().clone();
    let options = Options { locals, inputs };
    runtime.block_on(run_call_site(pool, &table, transport, metadata, &options))
}

/// A thread that sets yield flags until it is dropped: whenever a step starts (and resets its flag), the flag is set
/// again soon after.
pub struct YieldSetter(Arc<AtomicBool>, Option<std::thread::JoinHandle<()>>);

impl YieldSetter {
    pub fn start(heap: &Heap, flags: Vec<u32>) -> Self {
        let (stop, heap) = (Arc::new(AtomicBool::new(false)), heap.clone());
        let stopped = stop.clone();
        let thread = std::thread::spawn(move || {
            while !stopped.load(Ordering::Relaxed) {
                for flag in &flags {
                    heap.write_u32(*flag, 1).unwrap();
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        });
        Self(stop, Some(thread))
    }
}

impl Drop for YieldSetter {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
        if let Some(thread) = self.1.take() {
            let _ = thread.join();
        }
    }
}
