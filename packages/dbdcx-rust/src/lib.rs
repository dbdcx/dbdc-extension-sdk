//! dbdcx: the SDK for WebAssembly extensions.
//!
//! The contracts in `docs/contract/` are normative. `worker` implements the worker side of the worker contract
//! (exports, step ABI, executor, HTTP), `functions` the functions capability.

pub mod functions;
pub mod worker;

pub use dbdcx_schemas as schemas;
pub use worker::Error;
