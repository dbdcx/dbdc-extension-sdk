//! The worker side of the worker contract: the exports, the step ABI and the executor.
//!
//! All state lives in the shared heap (statics are in linear memory), so every attached instance sees it. Only the
//! yield flag and the suspension reason of the current poll are per instance (TLS).

pub mod abi;
#[allow(unsafe_code, reason = "exports have fixed names")]
mod exports;
pub mod http;
pub(crate) mod memory;
pub(crate) mod registry;
pub(crate) mod secrets;
pub mod task;

pub use abi::Error;
#[doc(hidden)]
pub use exports::step;
pub use task::{should_yield, yield_now};
