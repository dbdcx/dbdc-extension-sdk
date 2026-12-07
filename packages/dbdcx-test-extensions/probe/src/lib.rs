//! Probes for the runtime contract: which stack and TLS an instance runs on, and whether shared state is shared.

use std::cell::Cell;
use std::sync::atomic::{AtomicU32, Ordering};

pub use dbdcx;

static SHARED_COUNTER: AtomicU32 = AtomicU32::new(0);

thread_local! {
    static LOCAL_COUNTER: Cell<u32> = const { Cell::new(0) };
}

/// Address of a local variable: tells which stack the instance runs on.
#[unsafe(no_mangle)]
pub extern "C" fn probe_stack_address() -> u32 {
    let marker = 0u8;
    std::hint::black_box(&marker) as *const u8 as u32
}

/// Address of a thread-local: tells which TLS block the instance uses.
#[unsafe(no_mangle)]
pub extern "C" fn probe_tls_address() -> u32 {
    LOCAL_COUNTER.with(|c| c as *const Cell<u32> as u32)
}

/// Increments the thread-local counter and returns it.
#[unsafe(no_mangle)]
pub extern "C" fn probe_tls_increment() -> u32 {
    LOCAL_COUNTER.with(|c| {
        c.set(c.get() + 1);
        c.get()
    })
}

/// Increments the shared counter and returns it.
#[unsafe(no_mangle)]
pub extern "C" fn probe_shared_increment() -> u32 {
    SHARED_COUNTER.fetch_add(1, Ordering::SeqCst) + 1
}

// Registers no functions; the probe only exercises the runtime exports
dbdcx::export! {}
