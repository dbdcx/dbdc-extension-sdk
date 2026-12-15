//! Shared by the tests: the test extensions, a gated mock HTTP transport, the host core's scheduler on wasmtime and a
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
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use dbdcx_test_core::functions::{Kind, batch, text_output};
use dbdcx_test_core::scheduler::{Options, Run};
use dbdcx_test_core::{HttpRequest, HttpResponse, Transport};
use dbdcx_test_native::pool::Pool;
use dbdcx_test_native::{Runtime, RuntimeOptions, YieldFlag};
use tokio::sync::watch;

/// A runtime of a test extension (packages/dbdcx-test-extensions), the same module that the browser tests load. The test
/// names its extensions in BUILD.bazel.
pub fn load(extension: &str, options: RuntimeOptions) -> Runtime {
    let variable = format!("DBDCX_{}_WASM", extension.to_uppercase());
    let path = std::env::var_os(&variable).unwrap_or_else(|| panic!("{variable} is set by bazel test"));
    let path = PathBuf::from(path);
    let bytes = std::fs::read(&path).unwrap_or_else(|e| panic!("reading {}: {e}", path.display()));
    Runtime::load_with(&bytes, options).unwrap()
}

/// Answers `GET http://mock/pages/<n>` with `page <n>`, but holds every response until `needed` requests were sent.
/// The scheduler sends a request right after the call that started it returned, so when the gate opens, `needed`
/// requests are waited for at the same time. If it never opens, responses are released after a minute and `opened` stays
/// false.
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
pub fn run(pool: &Pool, transport: &dyn Transport, metadata: &[u8], parallelism: usize) -> Run {
    try_run(pool, transport, metadata, parallelism, &[]).unwrap()
}

/// Like `run`, with the batches of every table input, each a list of values; returns errors.
pub fn try_run(
    pool: &Pool,
    transport: &dyn Transport,
    metadata: &[u8],
    parallelism: usize,
    inputs: &[Vec<Vec<i64>>],
) -> dbdcx_test_core::Result<Run> {
    run_kind(Kind::Table, pool, transport, metadata, parallelism, inputs)
}

/// Like `try_run` for a scalar function, whose only input has the batches of its argument.
pub fn try_run_scalar(
    pool: &Pool,
    transport: &dyn Transport,
    metadata: &[u8],
    parallelism: usize,
    inputs: &[Vec<Vec<i64>>],
) -> dbdcx_test_core::Result<Run> {
    run_kind(Kind::Scalar, pool, transport, metadata, parallelism, inputs)
}

fn run_kind(
    kind: Kind,
    pool: &Pool,
    transport: &dyn Transport,
    metadata: &[u8],
    parallelism: usize,
    inputs: &[Vec<Vec<i64>>],
) -> dbdcx_test_core::Result<Run> {
    let inputs = inputs
        .iter()
        .map(|batches| batches.iter().map(|values| batch(values)).collect())
        .collect::<dbdcx_test_core::Result<_>>()?;
    pool.run(
        transport,
        metadata,
        &Options {
            kind,
            parallelism,
            inputs,
            ..Options::default()
        },
    )
}

/// The outputs as text, in the order of the host.
pub fn texts(run: &Run) -> Vec<String> {
    run.outputs.iter().map(|output| text_output(output).unwrap()).collect()
}

/// The same sorted: workers emit in any order.
pub fn sorted(run: &Run) -> Vec<String> {
    let mut outputs = texts(run);
    outputs.sort();
    outputs
}

/// A thread that sets yield flags until it is dropped: whenever a call starts (and resets its flag), the flag is
/// set again soon after.
pub struct YieldSetter(Arc<AtomicBool>, Option<std::thread::JoinHandle<()>>);

impl YieldSetter {
    pub fn start(flags: Vec<YieldFlag>) -> Self {
        Self::start_when(flags, || true)
    }

    /// Sets the flags only after this many calls ran at the same time. Calls that spin until then prove it: without a host
    /// that runs them in parallel, they spin forever.
    pub fn start_when_running(pool: &Pool, calls: usize) -> Self {
        let running: Arc<AtomicUsize> = pool.running();
        let mut reached = false;
        Self::start_when(pool.yield_flags(), move || {
            reached |= running.load(Ordering::SeqCst) >= calls;
            reached
        })
    }

    fn start_when(flags: Vec<YieldFlag>, mut condition: impl FnMut() -> bool + Send + 'static) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let thread = std::thread::spawn(move || {
            while !stopped.load(Ordering::Relaxed) {
                if !condition() {
                    std::thread::sleep(Duration::from_millis(1));
                    continue;
                }
                for flag in &flags {
                    flag.store(true, Ordering::Relaxed);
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
