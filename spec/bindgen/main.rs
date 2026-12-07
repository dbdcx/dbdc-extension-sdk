//! Generates the Rust code of the interfaces: `bindgen guest|host <output> <wit file>…`, a package before those that use
//! it. `guest` is for extensions, `host` for what calls them.

mod guest;
mod host;

use std::path::Path;

use anyhow::{Context, Result, bail, ensure};
use wit_bindgen_core::wit_parser::Resolve;

const WORLD: &str = "dbdcx:functions/extension";

fn main() -> Result<()> {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let [side, output, interfaces @ ..] = arguments.as_slice() else {
        bail!("usage: bindgen guest|host <output> <wit file>...");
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
    let world = resolve.select_world(&packages, Some(WORLD))?;
    let code = match side.as_str() {
        "guest" => guest::generate(&mut resolve, world)?,
        "host" => host::generate(&resolve, world)?,
        side => bail!("unknown side {side}"),
    };
    std::fs::write(output, code).with_context(|| output.clone())
}
