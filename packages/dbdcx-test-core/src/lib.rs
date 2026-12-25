//! The host core of dbdcx: what every host needs, whatever engine runs the extension, which is a component.
//!
//! - [`Engine`]: the instances of a runtime, each with a memory of its own and running one call at a time, all of them in
//!   parallel; calls are asynchronous. Engines convert the types of their bindings into those of [`types`].
//! - [`ExecutionTable`]: the host side of `dbdcx:runtime/work` and `dbdcx:functions/execution`: the work that runs, its
//!   morsels, and what the executor, the workers and the morsel generator returned.
//! - [`HttpTable`]: the host side of `dbdcx:runtime/http`, independent of how requests are sent.
//! - [`ExternalSourceTable`]: the host side of `dbdcx:runtime/external-sources`, on files in memory.
//! - [`Imports`]: these tables, what the extension logged, and who runs on each instance. `dbdcx:runtime/scheduler` is
//!   up to the engine, which knows its instances.
//! - [`binding`]: calls bound to the signatures of the manifest, as hosts bind them.
//! - [`scheduler`]: runs a call as one coroutine: one work of the executor after the other, with workers on every
//!   instance. It runs HTTP requests concurrently as futures, and resumes what waited on its instance.
//!
//! Native hosts run it on wasmtime and tokio; the browser host module compiles it to wasm32-unknown-unknown and runs
//! it on the JavaScript event loop.

pub mod binding;
mod engine;
mod error;
pub mod execution;
mod external_sources;
pub mod federation;
pub mod functions;
mod http;
mod imports;
pub mod scheduler;
pub mod types;

pub use engine::{Call, Create, Engine, Handle};
pub use error::{Error, Result};
pub use execution::ExecutionTable;
pub use external_sources::{ExternalSourceFile, ExternalSourceTable};
pub use functions::Status;
pub use http::{HttpRequest, HttpResponse, HttpTable};
pub use imports::Imports;
pub use scheduler::{Host, Transport};
pub use types::{Report, Wait};
