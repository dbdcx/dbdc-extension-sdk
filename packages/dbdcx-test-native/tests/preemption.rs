//! Preemption (runtime contract, Scheduling): epoch interruption parks a call that never yields and frees the thread,
//! a deadline traps it, and a parked lock holder is resumed while another instance waits for its lock.
//!
//! Every outcome follows from a signal, not from a duration: the spinning call ends only when its yield flag is set,
//! and the tests decide who sets it and when.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use dbdcx_test_core::Resource;
use dbdcx_test_native::functions::metadata;
use dbdcx_test_native::functions::table_function::{WorkStepLocal, work_step_local};
use dbdcx_test_native::{Instance, Runtime, RuntimeOptions, Status};
use wasmtime::UpdateDeadline;

use common::{YieldSetter, load};

const EPOCHS: RuntimeOptions = RuntimeOptions {
    epoch_interruption: true,
    address_handles: false,
};
/// Epoch ticks beyond the current one that make a deadline unreachable in a test
const NO_DEADLINE: u64 = 1 << 40;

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

/// Creates a call site and one local of its first step.
fn local(instance: &mut Instance, name: &str) -> Resource<WorkStepLocal> {
    instance.call_site(&metadata(name, &[])).unwrap().local
}

#[test]
fn without_preemption_a_spinning_call_keeps_the_thread() {
    let runtime = load("preemption", EPOCHS);
    let mut owner = runtime.owner().unwrap();
    let local = local(&mut owner, "spin_until_flag");
    let tokio = tokio::runtime::Builder::new_current_thread().build().unwrap();

    // Another thread releases the call; a task on the call's thread counts its turns
    let _setter = YieldSetter::start(runtime.heap(), vec![owner.yield_flag()]);
    let turns = Arc::new(AtomicUsize::new(0));
    let (status, seen) = tokio.block_on(async {
        let counter = turns.clone();
        let task = tokio::spawn(async move {
            loop {
                counter.fetch_add(1, Ordering::Relaxed);
                tokio::task::yield_now().await;
            }
        });
        let status = owner.start_async(work_step_local::WORK, local, &[]).await.unwrap();
        task.abort();
        (status, turns.load(Ordering::Relaxed))
    });
    assert!(matches!(status, Status::Output(_)), "{status:?}");
    assert_eq!(seen, 0, "the task ran although nothing preempted the call");
}

#[test]
fn epoch_preemption_parks_a_spinning_call_and_frees_the_thread() {
    let runtime = load("preemption", EPOCHS);
    let _ticker = Ticker::start(&runtime);
    let mut owner = runtime.owner().unwrap();
    let local = local(&mut owner, "spin_until_flag");
    owner
        .store_mut()
        .epoch_deadline_callback(|_| Ok(UpdateDeadline::Yield(1)));
    owner.store_mut().set_epoch_deadline(1);
    let tokio = tokio::runtime::Builder::new_current_thread().build().unwrap();

    // Only a task on the call's own thread releases the call: it can run only if the call is parked
    let (heap, flag) = (runtime.heap().clone(), owner.yield_flag());
    let status = tokio.block_on(async {
        let release = tokio::spawn(async move {
            loop {
                heap.write_u32(flag, 1).unwrap();
                tokio::task::yield_now().await;
            }
        });
        let status = owner.start_async(work_step_local::WORK, local, &[]).await.unwrap();
        release.abort();
        status
    });
    assert!(matches!(status, Status::Output(_)), "{status:?}");
}

#[test]
fn a_deadline_traps_the_call() {
    let runtime = load("preemption", EPOCHS);
    let _ticker = Ticker::start(&runtime);
    let mut owner = runtime.owner().unwrap();
    // Nobody sets the flag: the call never ends by itself
    let local = local(&mut owner, "spin_until_flag");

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
    let error = tokio
        .block_on(owner.start_async(work_step_local::WORK, local, &[]))
        .unwrap_err();
    // The shared heap may now be inconsistent: a host discards the whole runtime
    assert!(format!("{error:?}").contains("interrupt"), "{error:?}");
}

#[test]
fn a_parked_lock_holder_is_resumed_while_another_instance_waits() {
    let runtime = load("preemption", EPOCHS);
    let _ticker = Ticker::start(&runtime);
    let mut owner = runtime.owner().unwrap();
    let thread = runtime.reserve(&mut owner, 256 * 1024).unwrap();
    let mut waiter = runtime.attach(&thread).unwrap();
    let holder_local = local(&mut owner, "lock_hold");
    let waiter_local = local(&mut owner, "lock_touch");

    // The holder first tells where it signals that it holds the lock
    let Status::Output(output) = owner.start(work_step_local::WORK, holder_local, &[]).unwrap() else {
        panic!("expected the address of the holder's signal");
    };
    let held = u32::from_le_bytes(output.try_into().unwrap());

    // Then it takes the lock and keeps it, parked at every epoch tick, on a runtime with a thread to spare
    owner
        .store_mut()
        .epoch_deadline_callback(|_| Ok(UpdateDeadline::Yield(1)));
    owner.store_mut().set_epoch_deadline(1);
    let tokio = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .unwrap();
    let holder_flag = owner.yield_flag();
    let holder = tokio.spawn(async move {
        let status = owner.resume_async(work_step_local::WORK, holder_local).await.unwrap();
        (owner, status)
    });
    while runtime.heap().read_u32(held).unwrap() == 0 {
        std::thread::sleep(Duration::from_millis(1));
    }

    // The holder has the lock: the waiter blocks in memory.atomic.wait on its own thread until the holder releases it,
    // which the holder does only after the host set its flag. Resuming the parked holder needs a free thread.
    let waiting = std::thread::spawn(move || {
        let status = waiter.start(work_step_local::WORK, waiter_local, &[]).unwrap();
        (waiter, status)
    });
    let _release = YieldSetter::start(runtime.heap(), vec![holder_flag]);
    let (waiter, touched) = waiting.join().unwrap();
    let (mut owner, held_value) = tokio.block_on(holder).unwrap();

    let (Status::Output(held_value), Status::Output(touched)) = (held_value, touched) else {
        panic!("both morsels emit");
    };
    assert_eq!(
        held_value, touched,
        "the waiter read the lock after the holder released it"
    );
    // Synchronous calls must not meet the yielding policy
    owner.store_mut().set_epoch_deadline(NO_DEADLINE);
    runtime.release(&mut owner, waiter, thread).unwrap();
}
