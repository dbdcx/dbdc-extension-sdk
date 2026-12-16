//! The manifest of an extension:
//!
//! - `manifest embed <dbdcx.toml> <component> <output>` writes the manifest into the component, after checking it and
//!   that its functions are those that the extension registers. `dbdcx_rust` and `dbdcx_cc` run it.
//! - `manifest print <extension>` prints the manifest of an extension as JSON, with the version of its contract.

use anyhow::{Context, Result, bail};
use dbdcx_manifest::{Manifest, embed, read};
use serde::Serialize;

/// The manifest of an extension, as `manifest print` prints it.
#[derive(Serialize)]
struct Printed {
    #[serde(flatten)]
    manifest: Manifest,
    /// The version of the contract
    contract: String,
}

fn main() -> Result<()> {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let read_file = |path: &String| std::fs::read(path).with_context(|| path.clone());
    match arguments.as_slice() {
        [command, manifest, component, output] if command == "embed" => {
            let toml = std::fs::read_to_string(manifest).with_context(|| manifest.clone())?;
            let parsed = Manifest::parse(&toml).with_context(|| manifest.clone())?;
            let embedded =
                embed(&parsed, &read_file(component)?).with_context(|| format!("{component} with {manifest}"))?;
            std::fs::write(output, embedded).with_context(|| output.clone())
        }
        [command, extension] if command == "print" => {
            let (manifest, contract) = read(&read_file(extension)?).with_context(|| extension.clone())?;
            println!("{}", serde_json::to_string_pretty(&Printed { manifest, contract })?);
            Ok(())
        }
        _ => bail!("usage: manifest embed <dbdcx.toml> <component> <output> | manifest print <extension>"),
    }
}
