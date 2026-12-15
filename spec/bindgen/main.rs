//! Generates the code of the interfaces: `bindgen <side> <output> <wit file>…`, a package before those that use it.
//!
//! - `guest`: the bindings for extensions in Rust
//! - `guest-c`: the bindings for extensions in C++, `<output>.c` and `<output>.h`
//! - `host`: what a host needs to call an extension without its trampoline
//! - `trampoline-bindings` and `trampoline`: the bindings and the implementation of the trampoline
//! - `trampoline-host`: the imports of the trampoline, for a host on wasmtime

mod guest;
mod guest_c;
mod host;
mod names;
mod trampoline;
mod trampoline_host;
mod types;

use std::path::Path;

use anyhow::{Context, Result, bail, ensure};
use wit_bindgen_core::wit_parser::Resolve;

const EXTENSION: &str = "dbdcx:functions/extension";
const TRAMPOLINE: &str = "dbdcx:trampoline/trampoline";

fn main() -> Result<()> {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let [side, output, interfaces @ ..] = arguments.as_slice() else {
        bail!("usage: bindgen <side> <output> <wit file>...");
    };
    let mut resolve = Resolve::default();
    let mut packages = Vec::new();
    for path in interfaces {
        let (package, _) = resolve.push_path(Path::new(path)).with_context(|| path.clone())?;
        packages.push(package);
    }
    for (_, interface) in &resolve.interfaces {
        for (name, function) in &interface.functions {
            let interface = interface.name.as_deref().unwrap_or_default();
            ensure!(function.docs.contents.is_some(), "{interface}: {name} has no comment");
        }
    }
    let name = if side.starts_with("trampoline") {
        TRAMPOLINE
    } else {
        EXTENSION
    };
    let world = resolve.select_world(&packages, Some(name))?;
    if side == "guest-c" {
        return guest_c::generate(&mut resolve, world, Path::new(output));
    }
    let code = match side.as_str() {
        "guest" => guest::generate(&mut resolve, world)?,
        "host" => host::generate(&resolve, world)?,
        "trampoline-bindings" => guest::generate_unshared(&mut resolve, world)?,
        "trampoline" => trampoline::generate(&resolve, world)?,
        "trampoline-host" => trampoline_host::generate(&resolve, world)?,
        side => bail!("unknown side {side}"),
    };
    std::fs::write(output, code).with_context(|| output.clone())
}
