//! The guest side of the runtime contract: calls that wait, HTTP, secrets, external sources and logging.

mod error;
pub mod external_sources;
pub mod http;
pub mod logging;
pub(crate) mod secrets;
pub(crate) mod task;

pub use error::Error;
pub use task::{should_yield, yield_now};
