//! Makes the file of an extension: `pack <trampoline module> <extension module> <output>`.
//!
//! The file is the module of the extension, so every engine can compile it, also while it streams. wit-component makes
//! a component of the trampoline, which follows in a custom section. Engines ignore it; hosts that use the trampoline
//! read it there.

use std::borrow::Cow;

use anyhow::{Context, Result, bail, ensure};
use wasm_encoder::{CustomSection, Section};
use wit_component::ComponentEncoder;

/// The custom section with the trampoline (runtime contract, Artifact).
const SECTION: &str = "dbdcx-trampoline";

/// The magic number and the version of core modules and of components.
const MODULE: [u8; 8] = *b"\0asm\x01\0\0\0";
const COMPONENT: [u8; 8] = *b"\0asm\x0d\0\x01\0";

/// Adds the component of the trampoline to the module of the extension.
fn carry(mut module: Vec<u8>, trampoline: &[u8]) -> Result<Vec<u8>> {
    ensure!(module.starts_with(&MODULE), "the extension is no core module");
    ensure!(trampoline.starts_with(&COMPONENT), "the trampoline is no component");
    let section = CustomSection {
        name: SECTION.into(),
        data: Cow::Borrowed(trampoline),
    };
    section.append_to(&mut module);
    Ok(module)
}

fn main() -> Result<()> {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let [trampoline, extension, output] = arguments.as_slice() else {
        bail!("usage: pack <trampoline module> <extension module> <output>");
    };
    let read = |path: &String| std::fs::read(path).with_context(|| path.clone());
    let trampoline = ComponentEncoder::default()
        .module(&read(trampoline)?)?
        .validate(true)
        .encode()
        .context("making a component of the trampoline")?;
    std::fs::write(output, carry(read(extension)?, &trampoline)?).with_context(|| output.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_file_is_the_module_with_the_trampoline_at_its_end() {
        let file = carry(MODULE.to_vec(), &COMPONENT).unwrap();
        assert!(file.starts_with(&MODULE));
        assert!(file.ends_with(&[SECTION.as_bytes(), &COMPONENT].concat()));
    }

    #[test]
    fn other_files_are_refused() {
        assert!(
            carry(COMPONENT.to_vec(), &COMPONENT).is_err(),
            "the extension is no module"
        );
        assert!(
            carry(MODULE.to_vec(), &MODULE).is_err(),
            "the trampoline is no component"
        );
    }
}
