//! The thread handshake of the worker contract, on the probe worker: an owner and attached instances share one heap
//! with distinct stacks and TLS, shared state survives attaching, allocation is safe across instances, and reserved
//! threads exit and join.

use std::path::PathBuf;

use dbdcx_test_native::{Instance, Worker};

const STACK_BYTES: u32 = 256 * 1024;

fn probe() -> Worker {
    // Set by the BUILD file to the runfile of //packages/dbdcx-test-extensions/probe
    let path = PathBuf::from(std::env::var_os("DBDCX_PROBE_WASM").expect("DBDCX_PROBE_WASM is set by bazel test"));
    let bytes = std::fs::read(&path).unwrap_or_else(|e| panic!("reading {}: {e}", path.display()));
    Worker::load(&bytes).unwrap()
}

fn stack(instance: &mut Instance) -> u32 {
    instance.call("probe_stack_address", ()).unwrap()
}

fn tls(instance: &mut Instance) -> u32 {
    instance.call("probe_tls_address", ()).unwrap()
}

#[test]
fn attached_instances_have_their_own_stack_and_tls() {
    let worker = probe();
    let mut owner = worker.owner().unwrap();
    let thread_a = worker.reserve(&mut owner, STACK_BYTES).unwrap();
    let thread_b = worker.reserve(&mut owner, STACK_BYTES).unwrap();
    assert_ne!(thread_a.thread_id, thread_b.thread_id);
    let mut a = worker.attach(&thread_a).unwrap();
    let mut b = worker.attach(&thread_b).unwrap();

    let stacks = [stack(&mut owner), stack(&mut a), stack(&mut b)];
    let tls = [tls(&mut owner), tls(&mut a), tls(&mut b)];
    assert!(
        stacks[0] != stacks[1] && stacks[1] != stacks[2] && stacks[0] != stacks[2],
        "stacks {stacks:x?}"
    );
    assert!(tls[0] != tls[1] && tls[1] != tls[2] && tls[0] != tls[2], "tls {tls:x?}");

    assert_eq!(a.call::<(), u32>("probe_tls_increment", ()).unwrap(), 1);
    assert_eq!(a.call::<(), u32>("probe_tls_increment", ()).unwrap(), 2);
    assert_eq!(b.call::<(), u32>("probe_tls_increment", ()).unwrap(), 1);
    assert_eq!(owner.call::<(), u32>("probe_tls_increment", ()).unwrap(), 1);

    worker.release(&mut owner, a, thread_a).unwrap();
    worker.release(&mut owner, b, thread_b).unwrap();
}

#[test]
fn attaching_does_not_reinitialize_shared_state() {
    let worker = probe();
    let mut owner = worker.owner().unwrap();
    assert_eq!(owner.call::<(), u32>("probe_shared_increment", ()).unwrap(), 1);
    assert_eq!(owner.call::<(), u32>("probe_shared_increment", ()).unwrap(), 2);

    let thread = worker.reserve(&mut owner, STACK_BYTES).unwrap();
    let mut attached = worker.attach(&thread).unwrap();
    assert_eq!(attached.call::<(), u32>("probe_shared_increment", ()).unwrap(), 3);
    assert_eq!(owner.call::<(), u32>("probe_shared_increment", ()).unwrap(), 4);
    worker.release(&mut owner, attached, thread).unwrap();
}

#[test]
fn thread_spawn_outside_a_reservation_fails() {
    let worker = probe();
    let mut owner = worker.owner().unwrap();
    // Calling the export directly opens no reservation, so the host rejects thread-spawn
    assert_eq!(owner.call::<u32, u32>("dbdcx_thread_create", STACK_BYTES).unwrap(), 0);
}

#[test]
fn concurrent_allocation_across_instances() {
    const ROUNDS: u32 = 2_000;
    let worker = probe();
    let mut owner = worker.owner().unwrap();
    let threads: Vec<_> = (0..3)
        .map(|_| worker.reserve(&mut owner, STACK_BYTES).unwrap())
        .collect();
    let attached: Vec<_> = threads.iter().map(|t| worker.attach(t).unwrap()).collect();

    let attached = std::thread::scope(|scope| {
        let runs: Vec<_> = attached
            .into_iter()
            .enumerate()
            .map(|(index, mut instance)| {
                let heap = worker.heap().clone();
                scope.spawn(move || {
                    let pattern = [index as u8 + 1; 64];
                    for round in 0..ROUNDS {
                        let size = 16 + (round % 7) * 24;
                        let pointer: u32 = instance.call("dbdcx_worker_alloc", size).unwrap();
                        assert_ne!(pointer, 0);
                        assert_eq!(pointer % 16, 0, "alignment");
                        heap.write(pointer, &pattern[..size.min(64) as usize]).unwrap();
                        std::thread::yield_now();
                        assert_eq!(
                            heap.read(pointer, size.min(64)).unwrap(),
                            pattern[..size.min(64) as usize]
                        );
                        instance.call::<u32, ()>("dbdcx_worker_free", pointer).unwrap();
                    }
                    instance
                })
            })
            .collect();
        runs.into_iter().map(|run| run.join().unwrap()).collect::<Vec<_>>()
    });

    owner.call::<u32, ()>("dbdcx_worker_free", 0).unwrap();
    for (instance, thread) in attached.into_iter().zip(threads) {
        worker.release(&mut owner, instance, thread).unwrap();
    }
}

#[test]
fn wrong_addresses_of_the_host_are_errors() {
    const DESCRIBE_CALL: u32 = 0x0100;
    // In the static data of the module, not in an allocation
    const STATIC: u32 = 1024;
    let worker = probe();
    let heap = worker.heap();
    let mut owner = worker.owner().unwrap();
    let mut step = |input: u32, length: u32, result: u32| -> i32 {
        let arguments = (DESCRIBE_CALL, 0u32, input, length, result);
        owner.call("dbdcx_worker_step", arguments).unwrap()
    };
    let before = heap.read(STATIC, 16).unwrap();
    assert!(step(0, 0, STATIC) > 0, "no result record");
    assert!(step(0, 0, 0) > 0, "no result record");
    assert_eq!(heap.read(STATIC, 16).unwrap(), before);

    let result: u32 = owner.call("dbdcx_worker_alloc", 16u32).unwrap();
    let wrong_input = (DESCRIBE_CALL, 0u32, STATIC, 64u32, result);
    let message = |owner: &mut dbdcx_test_native::Instance| {
        assert!(owner.call::<_, i32>("dbdcx_worker_step", wrong_input).unwrap() > 0);
        let (pointer, length) = (heap.read_u32(result).unwrap(), heap.read_u32(result + 4).unwrap());
        (pointer, String::from_utf8(heap.read(pointer, length).unwrap()).unwrap())
    };
    let (pointer, text) = message(&mut owner);
    assert!(text.contains("not in an allocation"), "{text}");

    // Freeing twice, or what was never allocated, changes nothing
    for address in [pointer, pointer, result + 4, STATIC, u32::MAX] {
        owner.call::<u32, ()>("dbdcx_worker_free", address).unwrap();
    }
    assert_eq!(message(&mut owner).1, text);
}
