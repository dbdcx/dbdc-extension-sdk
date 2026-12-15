//! A probe for the runtime contract: whether the instances of an extension share its statics.

use std::sync::atomic::{AtomicU32, Ordering};

pub use dbdcx;

static COUNTER: AtomicU32 = AtomicU32::new(0);

/// Increments a static counter and returns it.
#[unsafe(no_mangle)]
pub extern "C" fn probe_increment() -> u32 {
    COUNTER.fetch_add(1, Ordering::Relaxed) + 1
}

// Registers no functions; the probe only exercises the runtime exports
dbdcx::export! {}
