//! The host core of dbdcx: what every host needs, whatever engine runs the extension.
//!
//! - [`Heap`]: the shared memory of a runtime, as the host sees it.
//! - [`Engine`]: the instances of a runtime, each running one call at a time, all of them in parallel; calls are
//!   asynchronous. [`EngineExt`] calls the functions of the interfaces and reads their results.
//! - [`canonical`]: how the types of the interfaces lie in the heap.
//! - [`ResourceTable`]: the operators, steps and locals of a runtime, by typed handles.
//! - [`HttpTable`]: the host side of `dbdcx:runtime/http`, independent of how requests are sent.
//! - [`SecretTable`]: the host side of `dbdcx:runtime/secrets`.
//! - [`Host`]: runs a call outside the morsels to its end, through HTTP waits and yields.
//! - [`coroutine`]: a scheduler of morsels as one coroutine: it keeps every instance busy with a call, runs HTTP
//!   requests concurrently as futures, and resumes a morsel that waited on whichever instance is idle.
//!
//! Native hosts run it on wasmtime and tokio; the browser host module compiles it to wasm32-unknown-unknown and runs
//! it on the JavaScript event loop.

pub mod canonical;
pub mod coroutine;
mod engine;
mod error;
pub mod functions;
mod heap;
mod host;
pub mod http;
mod resources;
mod secrets;

pub use engine::{ALLOC, Call, Create, Engine, EngineExt, FREE, Function, Value, YIELD_FLAG, with_self};
pub use error::{Error, Result};
pub use functions::{Report, Status, Wait};
pub use heap::Heap;
pub use host::{Host, Transport};
pub use http::{HttpRequest, HttpResponse, HttpTable};
pub use resources::{Resource, ResourceTable, ResourceType};
pub use secrets::SecretTable;

/// The memory limits an extension module declares for its shared `env.memory`: (minimum, maximum) pages.
pub fn memory_limits(module: &[u8]) -> Result<(u32, u32)> {
    for payload in wasmparser::Parser::new(0).parse_all(module) {
        if let wasmparser::Payload::ImportSection(imports) = payload.map_err(Error::other)? {
            for import in imports {
                let import = import.map_err(Error::other)?;
                if let wasmparser::TypeRef::Memory(memory) = import.ty {
                    if import.module != "env" || import.name != "memory" || !memory.shared || memory.memory64 {
                        return Err(Error::new("the extension must import one shared wasm32 env.memory"));
                    }
                    let maximum = memory.maximum.ok_or_else(|| Error::new("env.memory has no maximum"))?;
                    return Ok((memory.initial as u32, maximum as u32));
                }
            }
        }
    }
    Err(Error::new("the extension imports no memory"))
}
