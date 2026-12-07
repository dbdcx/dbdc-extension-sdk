//! dbdcx: the SDK for WebAssembly extensions.
//!
//! The contracts in `docs/contract/` are normative. `runtime` implements the guest side of the runtime contract
//! (heap, threads, calls that wait, HTTP), `functions` the functions capability. The interfaces are in `spec/*/*.wit`.

// Allowed only where the extension meets the host: the generated bindings and the names of exports
#![deny(unsafe_code)]

#[allow(unsafe_code, clippy::all, missing_docs, reason = "generated")]
#[doc(hidden)]
pub mod bindings;
pub mod functions;
pub mod runtime;

// The Arrow crates of the API: extensions must use the same ones, also in other repositories
pub use {arrow_array, arrow_buffer, arrow_ipc, arrow_schema};

pub use dbdcx_schemas as schemas;
pub use runtime::Error;
