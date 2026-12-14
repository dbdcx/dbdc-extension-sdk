//! The guest side of the runtime contract: the heap, threads, calls that wait, HTTP, secrets and external sources.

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
