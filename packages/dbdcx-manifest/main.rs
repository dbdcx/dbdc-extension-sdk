//! The manifest of an extension:
//!
//! - `manifest embed <dbdcx.yaml> <component> <output>` writes the manifest into the component, with the files of its
//!   logo next to `dbdcx.yaml`, after checking it and that its functions are those that the extension registers.
//!   `dbdcx_rust` and `dbdcx_cc` run it.
//! - `manifest print <extension>` prints the manifest of an extension as JSON, with the version of its contract and
//!   the images of its logo as data URLs.
//! - `manifest package <directory> [--tag <tag>] <target>=<file>…` writes the files of a release of an extension into
//!   the directory, `<name>-<target>.wasm`, after checking that the variants have the
//!   same manifest and the memory of their target, and that the tag is `v<version>` of the manifest. The workflow of
//!   extensions runs it (.github/workflows/extension.yml).

use std::path::Path;

use anyhow::{Context, Result, bail};
use dbdcx_manifest::{Manifest, embed, package, read, unknown_fields};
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
            let yaml = std::fs::read_to_string(manifest).with_context(|| manifest.clone())?;
            let directory = Path::new(manifest).parent().unwrap_or(Path::new(""));
            let parsed = Manifest::parse(&yaml, |file| {
                let path = directory.join(file);
                std::fs::read(&path).with_context(|| {
                    format!(
                        "{}: with Bazel, the file must be one of the logos of the rule",
                        path.display()
                    )
                })
            })
            .with_context(|| manifest.clone())?;
            parsed.check_unique_names().with_context(|| manifest.clone())?;
            for field in unknown_fields(&yaml)? {
                eprintln!("warning: {manifest}: ignores the unknown field {field}, a typo or one of a newer SDK");
            }
            let embedded =
                embed(&parsed, &read_file(component)?).with_context(|| format!("{component} with {manifest}"))?;
            std::fs::write(output, embedded).with_context(|| output.clone())
        }
        [command, extension] if command == "print" => {
            let (manifest, contract) = read(&read_file(extension)?).with_context(|| extension.clone())?;
            println!("{}", serde_json::to_string_pretty(&Printed { manifest, contract })?);
            Ok(())
        }
        [command, directory, rest @ ..] if command == "package" => {
            let (tag, files) = match rest {
                [flag, tag, files @ ..] if flag == "--tag" => (Some(tag.as_str()), files),
                files => (None, files),
            };
            let mut variants = Vec::new();
            for file in files {
                let (target, path) = file
                    .split_once('=')
                    .with_context(|| format!("{file} is not <target>=<file>"))?;
                variants.push((target.to_string(), read_file(&path.to_string())?));
            }
            let (_, packaged) = package(&variants, tag)?;
            std::fs::create_dir_all(directory).with_context(|| directory.clone())?;
            for (name, bytes) in packaged {
                let path = std::path::Path::new(directory).join(&name);
                std::fs::write(&path, bytes).with_context(|| path.display().to_string())?;
                println!("{name}");
            }
            Ok(())
        }
        _ => bail!(
            "usage: manifest embed <dbdcx.yaml> <component> <output> | manifest print <extension> | manifest package \
             <directory> [--tag <tag>] <target>=<file>..."
        ),
    }
}
