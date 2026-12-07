//! The thread handshake of the runtime contract, on the probe extension: an owner and attached instances share one heap
//! with distinct stacks and TLS, shared state survives attaching, allocation is safe across instances, and reserved
//! threads exit and join.

use std::path::PathBuf;

use dbdcx_test_core::Resource;
use dbdcx_test_core::interfaces::runtime::heap::{ALLOC, FREE};
use dbdcx_test_native::functions::metadata;
use dbdcx_test_native::functions::table_function::{Planner, planner};
use dbdcx_test_native::{Instance, Runtime};

const STACK_BYTES: u32 = 256 * 1024;

fn probe() -> Runtime {
    // Set by the BUILD file to the runfile of //packages/dbdcx-test-extensions/probe
    let path = PathBuf::from(std::env::var_os("DBDCX_PROBE_WASM").expect("DBDCX_PROBE_WASM is set by bazel test"));
    let bytes = std::fs::read(&path).unwrap_or_else(|e| panic!("reading {}: {e}", path.display()));
    Runtime::load(&bytes).unwrap()
}

fn stack(instance: &mut Instance) -> u32 {
    instance.call("probe_stack_address", ()).unwrap()
}

fn tls(instance: &mut Instance) -> u32 {
    instance.call("probe_tls_address", ()).unwrap()
}

#[test]
fn attached_instances_have_their_own_stack_and_tls() {
    let runtime = probe();
    let mut owner = runtime.owner().unwrap();
    let thread_a = runtime.reserve(&mut owner, STACK_BYTES).unwrap();
    let thread_b = runtime.reserve(&mut owner, STACK_BYTES).unwrap();
    assert_ne!(thread_a.thread_id, thread_b.thread_id);
    let mut a = runtime.attach(&thread_a).unwrap();
    let mut b = runtime.attach(&thread_b).unwrap();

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

    runtime.release(&mut owner, a, thread_a).unwrap();
    runtime.release(&mut owner, b, thread_b).unwrap();
}

#[test]
fn attaching_does_not_reinitialize_shared_state() {
    let runtime = probe();
    let mut owner = runtime.owner().unwrap();
    assert_eq!(owner.call::<(), u32>("probe_shared_increment", ()).unwrap(), 1);
    assert_eq!(owner.call::<(), u32>("probe_shared_increment", ()).unwrap(), 2);

    let thread = runtime.reserve(&mut owner, STACK_BYTES).unwrap();
    let mut attached = runtime.attach(&thread).unwrap();
    assert_eq!(attached.call::<(), u32>("probe_shared_increment", ()).unwrap(), 3);
    assert_eq!(owner.call::<(), u32>("probe_shared_increment", ()).unwrap(), 4);
    runtime.release(&mut owner, attached, thread).unwrap();
}

#[test]
fn thread_spawn_outside_a_reservation_fails() {
    let runtime = probe();
    let mut owner = runtime.owner().unwrap();
    // Calling the export directly opens no reservation, so the host rejects thread-spawn
    assert_eq!(owner.call::<u32, u32>("dbdcx_thread_create", STACK_BYTES).unwrap(), 0);
}

#[test]
fn concurrent_allocation_across_instances() {
    const ROUNDS: u32 = 2_000;
    let runtime = probe();
    let mut owner = runtime.owner().unwrap();
    let threads: Vec<_> = (0..3)
        .map(|_| runtime.reserve(&mut owner, STACK_BYTES).unwrap())
        .collect();
    let attached: Vec<_> = threads.iter().map(|t| runtime.attach(t).unwrap()).collect();

    let attached = std::thread::scope(|scope| {
        let runs: Vec<_> = attached
            .into_iter()
            .enumerate()
            .map(|(index, mut instance)| {
                let heap = runtime.heap().clone();
                scope.spawn(move || {
                    let pattern = [index as u8 + 1; 64];
                    for round in 0..ROUNDS {
                        let size = 16 + (round % 7) * 24;
                        let pointer: u32 = instance.call(ALLOC, size).unwrap();
                        assert_ne!(pointer, 0);
                        assert_eq!(pointer % 16, 0, "alignment");
                        heap.write(pointer, &pattern[..size.min(64) as usize]).unwrap();
                        std::thread::yield_now();
                        assert_eq!(
                            heap.read(pointer, size.min(64)).unwrap(),
                            pattern[..size.min(64) as usize]
                        );
                        instance.call::<u32, ()>(FREE, pointer).unwrap();
                    }
                    instance
                })
            })
            .collect();
        runs.into_iter().map(|run| run.join().unwrap()).collect::<Vec<_>>()
    });

    owner.call::<u32, ()>(FREE, 0).unwrap();
    for (instance, thread) in attached.into_iter().zip(threads) {
        runtime.release(&mut owner, instance, thread).unwrap();
    }
}

/// Instances return records through an area of their own, although they share the heap: wit-bindgen has one static area
/// for all of them, which //spec/bindgen changes.
#[test]
fn instances_return_records_at_the_same_time() {
    const CALLS: u32 = 5_000;
    let runtime = probe();
    let mut owner = runtime.owner().unwrap();
    let threads: Vec<_> = (0..3)
        .map(|_| runtime.reserve(&mut owner, STACK_BYTES).unwrap())
        .collect();
    let attached: Vec<_> = threads.iter().map(|t| runtime.attach(t).unwrap()).collect();

    let attached = std::thread::scope(|scope| {
        let runs: Vec<_> = attached
            .into_iter()
            .enumerate()
            .map(|(index, mut instance)| {
                scope.spawn(move || {
                    // Every instance gets messages of its own, with the name of the function that it asks for
                    for call in 0..CALLS {
                        let name = format!("instance_{index}_call_{}", call % 10);
                        let metadata = metadata(&name, &[]);
                        let address = instance.put(&metadata).unwrap();
                        let arguments = [address.into(), (metadata.len() as u32).into()];
                        let call: Resource<Planner> = instance.construct(&arguments).unwrap();
                        let error = instance.start(planner::DESCRIBE, call, &[]).unwrap_err();
                        assert_eq!(error.to_string(), format!("no table function named {name:?}"));
                        instance.drop(call).unwrap();
                        instance.free(address).unwrap();
                    }
                    instance
                })
            })
            .collect();
        runs.into_iter().map(|run| run.join().unwrap()).collect::<Vec<_>>()
    });
    for (instance, thread) in attached.into_iter().zip(threads) {
        runtime.release(&mut owner, instance, thread).unwrap();
    }
}

#[test]
fn wrong_addresses_of_the_host_are_errors() {
    // In the static data of the module, not in an allocation
    const STATIC: u32 = 1024;
    let runtime = probe();
    let heap = runtime.heap();
    let mut owner = runtime.owner().unwrap();
    let before = heap.read(STATIC, 16).unwrap();
    let allocation = owner.put(&[0; 16]).unwrap();
    for (address, length) in [
        (0, 0),
        (STATIC, 64),
        (allocation, 17),
        (allocation, u32::MAX),
        (u32::MAX, 8),
    ] {
        let call: Resource<Planner> = owner.construct(&[address.into(), length.into()]).unwrap();
        let error = owner.start(planner::DESCRIBE, call, &[]).unwrap_err().to_string();
        assert!(error.contains("not in an allocation"), "{address}+{length}: {error}");
        owner.drop(call).unwrap();
    }
    // Freeing twice, or what was never allocated, changes nothing
    for address in [allocation, allocation, allocation + 4, STATIC, u32::MAX, 0] {
        owner.free(address).unwrap();
    }
    assert_eq!(heap.read(STATIC, 16).unwrap(), before);
}
