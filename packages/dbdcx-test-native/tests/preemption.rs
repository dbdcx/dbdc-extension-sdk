//! Preemption (runtime contract, Scheduling): epoch interruption parks a call that never yields and frees the thread, and
//! a deadline traps it.
//!
//! Every outcome follows from a signal, not from a duration: the spinning call ends only when its yield flag is set, and
//! the tests decide who sets it and when.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use dbdcx_test_core::Resource;
use dbdcx_test_core::execution::Phase;
use dbdcx_test_native::functions::metadata;
use dbdcx_test_native::functions::table_function::{Executor, executor};
use dbdcx_test_native::{Instance, Runtime, RuntimeOptions, Wait};
use wasmtime::UpdateDeadline;

use common::{YieldSetter, load};

const EPOCHS: RuntimeOptions = RuntimeOptions {
    epoch_interruption: true,
    address_handles: false,
};

/// Increments the engine's epoch until dropped. Ticks only decide when preemption may happen, never whether.
struct Ticker(Arc<AtomicBool>, Option<std::thread::JoinHandle<()>>);

impl Ticker {
    fn start(runtime: &Runtime) -> Self {
        let (stop, engine) = (Arc::new(AtomicBool::new(false)), runtime.engine().clone());
        let stopped = stop.clone();
        let thread = std::thread::spawn(move || {
            while !stopped.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(1));
                engine.increment_epoch();
            }
        });
        Self(stop, Some(thread))
    }
}

impl Drop for Ticker {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
        if let Some(thread) = self.1.take() {
            let _ = thread.join();
        }
    }
}

/// A call that spins until its yield flag is set, before it starts.
fn spinning(runtime: &Runtime, owner: &mut Instance) -> Resource<Executor> {
    runtime.imports().execution().unwrap().begin(Phase::Running {
        scalar: false,
        parallelism: 1,
        inputs: vec![],
    });
    owner.with_metadata(&metadata("spin_until_flag", &[])).unwrap()
}

#[test]
fn without_preemption_a_spinning_call_keeps_the_thread() {
    let runtime = load("preemption", EPOCHS);
    let mut owner = runtime.owner().unwrap();
    let call = spinning(&runtime, &mut owner);
    let tokio = tokio::runtime::Builder::new_current_thread().build().unwrap();

    // Another thread releases the call; a task on the call's thread counts its turns
    let _setter = YieldSetter::start(vec![owner.yield_flag()]);
    let turns = Arc::new(AtomicUsize::new(0));
    let (status, seen) = tokio.block_on(async {
        let counter = turns.clone();
        let task = tokio::spawn(async move {
            loop {
                counter.fetch_add(1, Ordering::Relaxed);
                tokio::task::yield_now().await;
            }
        });
        let status = owner.start_async(executor::RUN, call).await.unwrap();
        task.abort();
        (status, turns.load(Ordering::Relaxed))
    });
    assert_eq!(status.wait(), Some(Wait::Output));
    assert_eq!(seen, 0, "the task ran although nothing preempted the call");
}

#[test]
fn epoch_preemption_parks_a_spinning_call_and_frees_the_thread() {
    let runtime = load("preemption", EPOCHS);
    let _ticker = Ticker::start(&runtime);
    let mut owner = runtime.owner().unwrap();
    let call = spinning(&runtime, &mut owner);
    owner
        .store_mut()
        .epoch_deadline_callback(|_| Ok(UpdateDeadline::Yield(1)));
    owner.store_mut().set_epoch_deadline(1);
    let tokio = tokio::runtime::Builder::new_current_thread().build().unwrap();

    // Only a task on the call's own thread releases the call: it can run only if the call is parked
    let flag = owner.yield_flag();
    let status = tokio.block_on(async {
        let release = tokio::spawn(async move {
            loop {
                flag.store(true, Ordering::Relaxed);
                tokio::task::yield_now().await;
            }
        });
        let status = owner.start_async(executor::RUN, call).await.unwrap();
        release.abort();
        status
    });
    assert_eq!(status.wait(), Some(Wait::Output));
}

#[test]
fn a_deadline_traps_the_call() {
    let runtime = load("preemption", EPOCHS);
    let _ticker = Ticker::start(&runtime);
    let mut owner = runtime.owner().unwrap();
    // Nobody sets the flag: the call never ends by itself
    let call = spinning(&runtime, &mut owner);

    let mut ticks = 0;
    owner.store_mut().epoch_deadline_callback(move |_| {
        ticks += 1;
        Ok(if ticks < 5 {
            UpdateDeadline::Yield(1)
        } else {
            UpdateDeadline::Interrupt
        })
    });
    owner.store_mut().set_epoch_deadline(1);
    let tokio = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let error = tokio.block_on(owner.start_async(executor::RUN, call)).unwrap_err();
    // The shared heap may now be inconsistent: a host discards the whole runtime
    assert!(format!("{error:?}").contains("interrupt"), "{error:?}");
}
