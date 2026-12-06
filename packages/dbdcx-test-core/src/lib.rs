//! The host core of dbdcx: what every host needs, whatever engine runs the worker.
//!
//! - [`Heap`]: the shared memory of a worker, as the host sees it.
//! - [`Engine`]: the instances of a worker, each running one call at a time, all of them in parallel; calls are
//!   asynchronous. [`EngineExt::step`] decodes the step ABI.
//! - [`HttpTable`]: the host side of `dbdcx:worker/http`, independent of how requests are sent.
//! - [`SecretTable`]: the host side of `dbdcx:worker/secrets`.
//! - [`Host`]: runs an operation outside the morsels to its end, through HTTP waits and yields.
//! - [`coroutine`]: a scheduler of morsels as one coroutine: it keeps every instance busy with a step, runs HTTP
//!   requests concurrently as futures, and resumes a morsel that waited on whichever instance is idle.
//!
//! Native hosts run it on wasmtime and tokio; the browser host module compiles it to wasm32-unknown-unknown and runs
//! it on the JavaScript event loop.

pub mod abi;
pub mod coroutine;
mod engine;
mod error;
pub mod functions;
mod heap;
mod host;
pub mod http;
mod secrets;

pub use abi::{Report, Status};
pub use engine::{Call, Engine, EngineExt};
pub use error::{Error, Result};
pub use heap::Heap;
pub use host::{Host, Transport};
pub use http::{HttpRequest, HttpResponse, HttpTable};
pub use secrets::SecretTable;

/// The memory limits a worker module declares for its shared `env.memory`: (minimum, maximum) pages.
pub fn memory_limits(module: &[u8]) -> Result<(u32, u32)> {
    for payload in wasmparser::Parser::new(0).parse_all(module) {
        if let wasmparser::Payload::ImportSection(imports) = payload.map_err(Error::other)? {
            for import in imports {
                let import = import.map_err(Error::other)?;
                if let wasmparser::TypeRef::Memory(memory) = import.ty {
                    if import.module != "env" || import.name != "memory" || !memory.shared || memory.memory64 {
                        return Err(Error::new("the worker must import one shared wasm32 env.memory"));
                    }
                    let maximum = memory.maximum.ok_or_else(|| Error::new("env.memory has no maximum"))?;
                    return Ok((memory.initial as u32, maximum as u32));
                }
            }
        }
    }
    Err(Error::new("the worker imports no memory"))
}
