//! dbdcx: the SDK for WebAssembly extensions.
//!
//! The contracts in `docs/contract/` are normative. `worker` implements the worker side of the worker contract
//! (exports, step ABI, executor, HTTP), `functions` the functions capability.

// Allowed only where the worker meets the host: the names of exports, and imports that get addresses
#![deny(unsafe_code)]

pub mod functions;
pub mod worker;

// The Arrow crates of the API: extensions must use the same ones, also in other repositories
pub use {arrow_array, arrow_buffer, arrow_ipc, arrow_schema};

pub use dbdcx_schemas as schemas;
pub use worker::Error;
