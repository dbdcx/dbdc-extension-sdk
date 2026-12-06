//! The host core of dbdcx: what every host needs, whatever engine runs the worker.
//!
//! - [`Heap`]: the shared memory of a worker, as the host sees it.
//! - [`Engine`]: the instances of a worker and their exports; [`EngineExt::step`] decodes the step ABI.
//! - [`HttpTable`]: the host side of `dbdcx:worker/http`, independent of how requests are sent.
//! - [`coroutine`]: a single-threaded scheduler of morsels: steps run one at a time, HTTP requests run concurrently
//!   as futures, a morsel waiting on HTTP holds no instance and resumes on whichever instance is next.
//!
//! Native hosts run it on wasmtime and tokio; the browser host module compiles it to wasm32-unknown-unknown and runs
//! it on the JavaScript event loop.

pub mod abi;
pub mod coroutine;
mod engine;
mod error;
pub mod functions;
mod heap;
pub mod http;

pub use abi::{Report, Status};
pub use engine::{Engine, EngineExt};
pub use error::{Error, Result};
pub use heap::Heap;
pub use http::{HttpRequest, HttpResponse, HttpTable};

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
