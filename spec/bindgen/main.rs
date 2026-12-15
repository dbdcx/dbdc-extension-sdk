//! Generates the C bindings of extensions in C++: `bindgen <output> <wit file>…`, a package before those that use it;
//! it writes `<output>.c` and `<output>.h`. Rust code uses the macro of wit-bindgen, hosts that of their engine.
//!
//! It also checks that every function of the interfaces has a comment.

mod guest_c;

use std::path::Path;

use anyhow::{Context, Result, bail, ensure};
use wit_bindgen_core::wit_parser::Resolve;

const EXTENSION: &str = "dbdcx:functions/extension";

fn main() -> Result<()> {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let [output, interfaces @ ..] = arguments.as_slice() else {
        bail!("usage: bindgen <output> <wit file>...");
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
    let world = resolve.select_world(&packages, Some(EXTENSION))?;
    guest_c::generate(&mut resolve, world, Path::new(output))
}
