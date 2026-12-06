//! Preemption (worker contract, Scheduling): epoch interruption parks a step that never yields and frees the thread,
//! a deadline traps it, and a parked lock holder is resumed while another instance waits for the lock.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use dbdcx_testhost_native::functions::{Kind, OP_WORK, metadata};
use dbdcx_testhost_native::{Instance, Status, Worker, WorkerOptions};
use wasmtime::UpdateDeadline;

use common::suspend_worker;

const EPOCHS: WorkerOptions = WorkerOptions {
    epoch_interruption: true,
};

/// Increments the engine's epoch every millisecond until dropped.
struct Ticker(Arc<AtomicBool>, Option<std::thread::JoinHandle<()>>);

impl Ticker {
    fn start(worker: &Worker) -> Self {
        let (stop, engine) = (Arc::new(AtomicBool::new(false)), worker.engine().clone());
        let flag = stop.clone();
        let thread = std::thread::spawn(move || {
            while !flag.load(Ordering::Relaxed) {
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
fn local(instance: &mut Instance, name: &str, settings: &[(&str, i64)]) -> u32 {
    let metadata = metadata(name, Kind::Table, settings);
    let shared = instance.create_shared(&metadata).unwrap();
    let step = instance.start(shared).unwrap();
    instance.create_local(shared, step.id, &metadata).unwrap()
}

/// Runs a spinning morsel next to a task that counts how often it got the thread; returns the count.
fn spin_beside_a_task(owner: &mut Instance, local: u32) -> (Status, usize) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let turns = Arc::new(AtomicUsize::new(0));
        let counter = turns.clone();
        let other = tokio::spawn(async move {
            loop {
                counter.fetch_add(1, Ordering::Relaxed);
                tokio::task::yield_now().await;
            }
        });
        let status = owner.step_async(OP_WORK, local, 0, 0).await.unwrap();
        let seen = turns.load(Ordering::Relaxed);
        other.abort();
        (status, seen)
    })
}

#[test]
fn epoch_preemption_parks_a_spinning_step_and_frees_the_thread() {
    let worker = suspend_worker(EPOCHS);
    let _ticker = Ticker::start(&worker);
    let mut owner = worker.owner().unwrap();

    // Control: without a yielding policy the step keeps the only thread until it is done
    let control = local(&mut owner, "spin", &[("iterations", 20_000_000)]);
    let (status, turns) = spin_beside_a_task(&mut owner, control);
    assert!(matches!(status, Status::Output { .. }), "{status:?}");
    assert_eq!(turns, 0, "the other task ran although nothing preempted the step");

    // Preempted: every epoch tick parks the step and the other task gets the thread
    let preempted = local(&mut owner, "spin", &[("iterations", 20_000_000)]);
    owner
        .store_mut()
        .epoch_deadline_callback(|_| Ok(UpdateDeadline::Yield(1)));
    owner.store_mut().set_epoch_deadline(1);
    let (status, turns) = spin_beside_a_task(&mut owner, preempted);
    assert!(matches!(status, Status::Output { .. }), "{status:?}");
    assert!(turns > 0, "the other task never ran while the step was preempted");
}

#[test]
fn a_deadline_traps_the_step() {
    let worker = suspend_worker(EPOCHS);
    let _ticker = Ticker::start(&worker);
    let mut owner = worker.owner().unwrap();
    let local = local(&mut owner, "spin", &[("iterations", 10_000_000_000)]);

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
    let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let error = runtime.block_on(owner.step_async(OP_WORK, local, 0, 0)).unwrap_err();
    // The shared heap may now be inconsistent: a host discards the whole worker
    assert!(format!("{error:?}").contains("interrupt"), "{error:?}");
}

#[test]
fn a_parked_lock_holder_is_resumed_while_another_instance_waits() {
    let worker = suspend_worker(EPOCHS);
    let _ticker = Ticker::start(&worker);
    let mut owner = worker.owner().unwrap();
    let thread = worker.reserve(&mut owner, 256 * 1024).unwrap();
    let mut waiter = worker.attach(&thread).unwrap();
    let holder_local = local(&mut owner, "lock_spin", &[("iterations", 30_000_000)]);
    let waiter_local = local(&mut owner, "lock_touch", &[]);

    // The holder runs async and is parked at every tick; the waiter runs synchronously on its own thread and
    // blocks in memory.atomic.wait while the holder has the lock. The runtime has a thread left to resume the holder.
    owner
        .store_mut()
        .epoch_deadline_callback(|_| Ok(UpdateDeadline::Yield(1)));
    owner.store_mut().set_epoch_deadline(1);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .unwrap();
    let holder = runtime.spawn(async move {
        let status = owner.step_async(OP_WORK, holder_local, 0, 0).await.unwrap();
        (owner, status)
    });
    std::thread::sleep(Duration::from_millis(20));
    let (sender, receiver) = std::sync::mpsc::channel();
    let waiting = std::thread::spawn(move || {
        let status = waiter.step_raw(OP_WORK, waiter_local, 0, 0).unwrap();
        sender.send(()).unwrap();
        (waiter, status)
    });
    receiver
        .recv_timeout(Duration::from_secs(120))
        .expect("the waiter never got the lock: deadlock");
    let (waiter, waiter_status) = waiting.join().unwrap();
    let (mut owner, holder_status) = runtime.block_on(holder).unwrap();

    let (Status::Output { output: held, .. }, Status::Output { output: touched, .. }) = (holder_status, waiter_status)
    else {
        panic!("both morsels emit");
    };
    assert_eq!(held, touched, "the waiter read the lock after the holder released it");
    // Synchronous calls must not meet the yielding policy
    owner.store_mut().set_epoch_deadline(1 << 40);
    worker.release(&mut owner, waiter, thread).unwrap();
}
