//! Generates the Rust bindings of the interfaces for extensions: `bindgen <output> <wit file>…`, a package before those
//! that use it.
//!
//! The generator is wit-bindgen. It returns records of exports through a static area, but the instances of an extension
//! share their statics and return records at the same time. So the area becomes thread-local: every instance has its
//! own.

use std::path::Path;

use anyhow::{Context, Result, bail, ensure};
use wit_bindgen_core::wit_parser::Resolve;
use wit_bindgen_core::{Files, WorldGenerator};

const WORLD: &str = "dbdcx:functions/extension";

/// Replaces what must be in the code at least once.
fn replace(code: &str, from: &str, to: &str) -> Result<String> {
    ensure!(
        code.contains(from),
        "wit-bindgen generates other code for returned records: {from:?} is missing"
    );
    Ok(code.replace(from, to))
}

/// Makes the static areas for returned records thread-local.
fn thread_local_return_areas(code: &str) -> Result<String> {
    let code = replace(
        code,
        "static mut _RET_AREA: _RetArea = ",
        "::std::thread_local!(static _RET_AREA: ::core::cell::UnsafeCell<_RetArea> = const { \
         ::core::cell::UnsafeCell::new(",
    )?;
    let code = replace(&code, "(&raw mut _RET_AREA.0)", "_RET_AREA.with(|area| area.get())")?;
    // Close what was opened at the end of each static
    let mut lines = Vec::new();
    let mut open = false;
    for line in code.lines() {
        open |= line.contains("::std::thread_local!(static _RET_AREA");
        match line.strip_suffix(';') {
            Some(statement) if open => {
                lines.push(format!("{statement}) }});"));
                open = false;
            }
            _ => lines.push(line.to_owned()),
        }
    }
    ensure!(!open, "a static area has no end");
    let code = lines.join("\n") + "\n";
    ensure!(!code.contains("static mut _RET_AREA"), "a static area is left");
    Ok(code)
}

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
    let world = resolve.select_world(&packages, Some(WORLD))?;
    let options = wit_bindgen_rust::Opts {
        generate_all: true,
        pub_export_macro: true,
        export_macro_name: Some("export_interfaces".into()),
        default_bindings_module: Some("dbdcx::bindings".into()),
        // `_initialize` runs the constructors, once for all instances
        disable_run_ctors_once_workaround: true,
        ..Default::default()
    };
    let mut files = Files::default();
    options.build().generate(&mut resolve, world, &mut files)?;
    let mut generated = files.iter();
    let (Some((_, code)), None) = (generated.next(), generated.next()) else {
        bail!("wit-bindgen generated more than one file, or none");
    };
    let code = thread_local_return_areas(std::str::from_utf8(code)?)?;
    std::fs::write(output, code).with_context(|| output.clone())
}
