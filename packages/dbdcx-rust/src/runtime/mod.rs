//! The guest side of the runtime contract: the shared heap, threads, calls that wait, HTTP, secrets and external
//! sources.
//!
//! All state lives in the shared heap (statics are in linear memory), so every attached instance sees it. Only the
//! yield flag, the reason of the current wait and the area for returned records are per instance (TLS).

mod error;
pub mod external_sources;
mod heap;
pub mod http;
pub(crate) mod memory;
pub(crate) mod secrets;
pub(crate) mod task;
#[allow(unsafe_code, reason = "exports have fixed names")]
mod threads;

pub use error::Error;
pub use task::{should_yield, yield_now};
