//! Makes the file of an extension: `pack <module> <adapter> <output> <wit file>…`, the WIT files in the order of their
//! dependencies.
//!
//! The file is a component (runtime contract, Artifact). wit-component makes it of the core module of the extension,
//! whose functions of WASI preview 1 the adapter of Wasmtime implements with WASI 0.2. The world of the extension comes
//! from the WIT files, also for modules whose bindings do not carry it (C).

use std::path::Path;

use anyhow::{Context, Result, bail};
use wit_component::{ComponentEncoder, StringEncoding, embed_component_metadata};
use wit_parser::Resolve;

/// The world that every extension has.
const WORLD: &str = "dbdcx:functions/extension";

/// The name under which the module imports WASI preview 1.
const PREVIEW1: &str = "wasi_snapshot_preview1";

/// The component of a module of an extension.
fn pack(mut module: Vec<u8>, adapter: &[u8], interfaces: &[&Path]) -> Result<Vec<u8>> {
    let mut resolve = Resolve::default();
    let mut packages = Vec::new();
    for path in interfaces {
        let (package, _) = resolve.push_path(path).with_context(|| path.display().to_string())?;
        packages.push(package);
    }
    let world = resolve.select_world(&packages, Some(WORLD))?;
    embed_component_metadata(&mut module, &resolve, world, StringEncoding::UTF8, false)?;
    ComponentEncoder::default()
        .module(&module)?
        .adapter(PREVIEW1, adapter)?
        .validate(true)
        .encode()
        .context("making a component of the extension")
}

fn main() -> Result<()> {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let [module, adapter, output, interfaces @ ..] = arguments.as_slice() else {
        bail!("usage: pack <module> <adapter> <output> <wit file>...");
    };
    let read = |path: &String| std::fs::read(path).with_context(|| path.clone());
    let interfaces: Vec<&Path> = interfaces.iter().map(Path::new).collect();
    let component = pack(read(module)?, &read(adapter)?, &interfaces)?;
    std::fs::write(output, component).with_context(|| output.clone())
}
