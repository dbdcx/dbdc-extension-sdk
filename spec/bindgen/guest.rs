//! The bindings for extensions, by wit-bindgen.
//!
//! It returns records of exports through a static area, but the instances of an extension share their statics and return
//! records at the same time. So the area becomes thread-local: every instance has its own.

use anyhow::{Result, bail, ensure};
use wit_bindgen_core::wit_parser::{Resolve, WorldId};
use wit_bindgen_core::{Files, WorldGenerator};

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

/// The bindings for extensions, whose instances share a memory.
pub fn generate(resolve: &mut Resolve, world: WorldId) -> Result<String> {
    let options = wit_bindgen_rust::Opts {
        generate_all: true,
        pub_export_macro: true,
        export_macro_name: Some("export_interfaces".into()),
        default_bindings_module: Some("dbdcx::bindings".into()),
        // `_initialize` runs the constructors, once for all instances
        disable_run_ctors_once_workaround: true,
        ..Default::default()
    };
    thread_local_return_areas(&generate_with(options, resolve, world)?)
}

/// The bindings for the trampoline, which has a memory of its own.
pub fn generate_unshared(resolve: &mut Resolve, world: WorldId) -> Result<String> {
    let options = wit_bindgen_rust::Opts {
        generate_all: true,
        ..Default::default()
    };
    generate_with(options, resolve, world)
}

fn generate_with(options: wit_bindgen_rust::Opts, resolve: &mut Resolve, world: WorldId) -> Result<String> {
    let mut files = Files::default();
    options.build().generate(resolve, world, &mut files)?;
    let mut generated = files.iter();
    let (Some((_, code)), None) = (generated.next(), generated.next()) else {
        bail!("wit-bindgen generated more than one file, or none");
    };
    Ok(std::str::from_utf8(code)?.to_owned())
}
