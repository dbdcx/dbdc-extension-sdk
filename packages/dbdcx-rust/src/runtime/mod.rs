//! The guest side of the runtime contract: calls that wait, HTTP, secrets and external sources.

mod error;
pub mod external_sources;
pub mod http;
pub(crate) mod secrets;
pub(crate) mod task;

pub use error::Error;
pub use task::{should_yield, yield_now};
