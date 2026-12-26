//! The versions of the contract (docs/design/versioning.md):
//!
//! - `contract references <folder>` writes the reference component of every released version, and of the version of
//!   spec/current/ if it is a draft, as `<folder>/<version>.wasm`. @dbdcx/loader is generated from them.
//! - `contract check <extension>…` checks that the code module of each extension (a component) fits the reference of
//!   its version, a released one, that the component imports nothing that the reference does not, and that it has a
//!   valid manifest of that version, and prints the version.
//!
//! The reference of a version is the component of a module that imports every function of the world and every function
//! of WASI preview 1 that the adapter implements, and exports every function of the world. Glue generated from it runs
//! the code module of any extension whose imports are a subset of the reference's and whose exports include all of its.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use anyhow::{Context, Result, bail};
use wasm_encoder::reencode::{Error as ReencodeError, Reencode, utils};
use wasm_encoder::{EntityType, ExportSection, ImportSection, Module, TypeSection};
use wasmparser::{CompositeInnerType, ExternalKind, FuncType, Parser, Payload, TypeRef};
use wit_component::{ComponentEncoder, IndexType, StringEncoding, dummy_module, embed_component_metadata};
use wit_parser::{LiftLowerAbi, ManglingAndAbi, PackageId, Resolve, WorldId};

mod contracts;

/// The files of a version of the contract: the WIT and the FlatBuffers schemas of its two packages.
pub struct Spec {
    pub runtime_wit: &'static str,
    pub runtime_fbs: &'static str,
    pub functions_wit: &'static str,
    pub functions_fbs: &'static str,
}

/// The adapter of WASI preview 1, which every extension is packed with.
const ADAPTER: &[u8] = include_bytes!(env!("DBDCX_ADAPTER"));

/// The world that every extension has.
const WORLD: &str = "dbdcx:functions/extension";

/// The name under which modules import WASI preview 1.
const PREVIEW1: &str = "wasi_snapshot_preview1";

/// A version that is not released yet, e.g. `0.2.0-draft`.
const DRAFT: &str = "-draft";

/// A version of the contract, its WIT parsed: the runtime and the functions package.
struct Contract {
    resolve: Resolve,
    runtime: PackageId,
    functions: PackageId,
    #[cfg(test)]
    spec: &'static Spec,
}

impl Contract {
    fn parse(spec: &'static Spec) -> Result<Contract> {
        let mut resolve = Resolve::default();
        let runtime = resolve.push_str("runtime.wit", spec.runtime_wit)?;
        let functions = resolve.push_str("functions.wit", spec.functions_wit)?;
        #[cfg(not(test))]
        let _ = spec;
        Ok(Contract {
            resolve,
            runtime,
            functions,
            #[cfg(test)]
            spec,
        })
    }

    /// The version of both packages, which must be the same.
    fn version(&self) -> Result<String> {
        let version = |package: PackageId| {
            let name = &self.resolve.packages[package].name;
            name.version
                .as_ref()
                .map(ToString::to_string)
                .with_context(|| format!("{name} has no version"))
        };
        let (runtime, functions) = (version(self.runtime)?, version(self.functions)?);
        if runtime != functions {
            bail!("dbdcx:runtime is {runtime} but dbdcx:functions is {functions}: they have one version");
        }
        Ok(runtime)
    }

    fn world(&self) -> Result<WorldId> {
        self.resolve.select_world(&[self.functions], Some(WORLD))
    }

    /// The WIT and the schemas of both packages without their docs: what a released version freezes.
    #[cfg(test)]
    fn frozen(&self) -> Result<String> {
        // A schema without comments and with single spaces
        let schema = |text: &str| -> String {
            text.lines()
                .map(|line| {
                    line.split("//")
                        .next()
                        .unwrap_or("")
                        .split_whitespace()
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .filter(|line| !line.is_empty())
                .collect::<Vec<_>>()
                .join("\n")
        };
        let print = |package: PackageId| -> Result<String> {
            let mut printer = wit_component::WitPrinter::default();
            printer.emit_docs(false);
            printer.print(&self.resolve, package, &[])?;
            Ok(printer.output.to_string())
        };
        Ok([
            print(self.runtime)?,
            print(self.functions)?,
            schema(self.spec.runtime_fbs),
            schema(self.spec.functions_fbs),
        ]
        .join("\n"))
    }

    /// The code module of the reference component.
    fn reference_module(&self) -> Result<Vec<u8>> {
        let dummy = dummy_module(
            &self.resolve,
            self.world()?,
            ManglingAndAbi::Legacy(LiftLowerAbi::Sync),
            IndexType::I32,
        );
        let preview1 = preview1_functions()?;
        let imported = Parser::new(0)
            .parse_all(&dummy)
            .filter_map(|payload| match payload {
                Ok(Payload::ImportSection(section)) => Some(section.into_imports().count() as u32),
                _ => None,
            })
            .sum();
        let mut extend = Extend {
            imported,
            preview1,
            first_type: 0,
        };
        let mut module = Module::new();
        extend
            .parse_core_module(&mut module, Parser::new(0), &dummy)
            .map_err(|error| anyhow::anyhow!("{error:?}"))?;
        let mut module = module.finish();
        embed_component_metadata(&mut module, &self.resolve, self.world()?, StringEncoding::UTF8, false)?;
        Ok(module)
    }

    /// The reference component.
    fn reference(&self) -> Result<Vec<u8>> {
        ComponentEncoder::default()
            .module(&self.reference_module()?)?
            .adapter(PREVIEW1, ADAPTER)?
            .validate(true)
            .encode()
            .context("making the reference component")
    }
}

/// The functions of WASI preview 1 that the adapter implements, with their types; not those of the adapter itself.
fn preview1_functions() -> Result<Vec<(String, FuncType)>> {
    let signatures = signatures(ADAPTER)?;
    Ok(signatures
        .exports
        .into_iter()
        .filter(|(name, _)| {
            !(name.starts_with("adapter_") || name.starts_with("cabi_") || name == "reset_adapter_state")
        })
        .collect())
}

/// The function imports and exports of a module with their types.
struct Signatures {
    imports: HashMap<(String, String), FuncType>,
    exports: Vec<(String, FuncType)>,
    other_imports: Vec<String>,
}

fn signatures(module: &[u8]) -> Result<Signatures> {
    let mut types: Vec<Option<FuncType>> = Vec::new();
    let mut functions: Vec<u32> = Vec::new();
    let mut result = Signatures {
        imports: HashMap::new(),
        exports: Vec::new(),
        other_imports: Vec::new(),
    };
    let function_type = |types: &[Option<FuncType>], index: u32| {
        types
            .get(index as usize)
            .cloned()
            .flatten()
            .with_context(|| format!("type {index} is not a function type"))
    };
    for payload in Parser::new(0).parse_all(module) {
        match payload? {
            Payload::TypeSection(section) => {
                for group in section {
                    for ty in group?.into_types() {
                        types.push(match ty.composite_type.inner {
                            CompositeInnerType::Func(ty) => Some(ty),
                            _ => None,
                        });
                    }
                }
            }
            Payload::ImportSection(section) => {
                for import in section.into_imports() {
                    let import = import?;
                    match import.ty {
                        TypeRef::Func(index) => {
                            functions.push(index);
                            let ty = function_type(&types, index)?;
                            result
                                .imports
                                .insert((import.module.to_string(), import.name.to_string()), ty);
                        }
                        _ => result.other_imports.push(format!("{}#{}", import.module, import.name)),
                    }
                }
            }
            Payload::FunctionSection(section) => {
                for index in section {
                    functions.push(index?);
                }
            }
            Payload::ExportSection(section) => {
                for export in section {
                    let export = export?;
                    if export.kind == ExternalKind::Func {
                        let ty = function_type(&types, functions[export.index as usize])?;
                        result.exports.push((export.name.to_string(), ty));
                    }
                }
            }
            _ => {}
        }
    }
    Ok(result)
}

/// Extends the dummy module of the world: imports the functions of WASI preview 1 after its own, which moves its
/// functions, and leaves out the post-returns of constructors, which return a handle and free nothing.
struct Extend {
    imported: u32,
    preview1: Vec<(String, FuncType)>,
    first_type: u32,
}

impl Reencode for Extend {
    type Error = std::convert::Infallible;

    fn function_index(&mut self, func: u32) -> Result<u32, ReencodeError<Self::Error>> {
        Ok(if func < self.imported {
            func
        } else {
            func + self.preview1.len() as u32
        })
    }

    fn parse_type_section(
        &mut self,
        types: &mut TypeSection,
        section: wasmparser::TypeSectionReader<'_>,
    ) -> Result<(), ReencodeError<Self::Error>> {
        utils::parse_type_section(self, types, section)?;
        self.first_type = types.len();
        for (_, ty) in self.preview1.clone() {
            let params: Vec<_> = ty
                .params()
                .iter()
                .map(|&ty| self.val_type(ty))
                .collect::<Result<_, _>>()?;
            let results: Vec<_> = ty
                .results()
                .iter()
                .map(|&ty| self.val_type(ty))
                .collect::<Result<_, _>>()?;
            types.ty().function(params, results);
        }
        Ok(())
    }

    fn parse_import_section(
        &mut self,
        imports: &mut ImportSection,
        section: wasmparser::ImportSectionReader<'_>,
    ) -> Result<(), ReencodeError<Self::Error>> {
        utils::parse_import_section(self, imports, section)?;
        for (index, (name, _)) in self.preview1.iter().enumerate() {
            imports.import(PREVIEW1, name, EntityType::Function(self.first_type + index as u32));
        }
        Ok(())
    }

    fn parse_export(
        &mut self,
        exports: &mut ExportSection,
        export: wasmparser::Export<'_>,
    ) -> Result<(), ReencodeError<Self::Error>> {
        if export.name.starts_with("cabi_post_") && export.name.contains("[constructor]") {
            return Ok(());
        }
        utils::parse_export(self, exports, export)
    }

    fn parse_custom_section(
        &mut self,
        _module: &mut Module,
        _section: wasmparser::CustomSectionReader<'_>,
    ) -> Result<(), ReencodeError<Self::Error>> {
        Ok(())
    }
}

/// The released versions, parsed.
fn released() -> Result<Vec<(String, Contract)>> {
    contracts::RELEASED
        .iter()
        .map(|(version, wit)| {
            Ok((
                version.to_string(),
                Contract::parse(wit).with_context(|| format!("contract {version}"))?,
            ))
        })
        .collect()
}

/// The contract of spec/current/.
fn current() -> Result<Contract> {
    Contract::parse(&contracts::CURRENT).context("the contract of spec/current/")
}

/// The code module of a component: its first core module.
fn code_module(component: &[u8]) -> Result<&[u8]> {
    for payload in Parser::new(0).parse_all(component) {
        match payload? {
            Payload::Version {
                encoding: wasmparser::Encoding::Module,
                ..
            } => bail!("a core module, not a component"),
            Payload::ModuleSection { unchecked_range, .. } => {
                return Ok(&component[unchecked_range.start as usize..unchecked_range.end as usize]);
            }
            _ => {}
        }
    }
    bail!("the component has no core module")
}

/// The version of the contract that a code module was built for: the one in the names of its imports and exports
/// of dbdcx interfaces, e.g. `dbdcx:runtime/task-execution@0.1.0#[constructor]worker`.
fn module_version(signatures: &Signatures) -> Result<String> {
    let names = signatures
        .imports
        .keys()
        .map(|(module, _)| module)
        .chain(signatures.exports.iter().map(|(name, _)| name));
    let mut versions: Vec<&str> = names
        .filter(|name| name.starts_with("dbdcx:"))
        .filter_map(|name| name.split('#').next()?.split_once('@').map(|(_, version)| version))
        .collect();
    versions.sort();
    versions.dedup();
    match versions.as_slice() {
        [version] => Ok(version.to_string()),
        [] => bail!("it imports and exports no interface of dbdcx"),
        _ => bail!("it uses several versions of the contract: {}", versions.join(", ")),
    }
}

/// Checks an extension: its component against the reference of its version, and its manifest; its version.
fn check(component: &[u8], released: &[(String, Contract)]) -> Result<String> {
    let version = check_component(component, released)?;
    let (_, manifest) = dbdcx_manifest::read(component).context("its manifest")?;
    if manifest != version {
        bail!("its manifest is of contract {manifest}, but its interfaces are of {version}");
    }
    Ok(version)
}

/// Checks a component against the reference of its version; its version.
fn check_component(component: &[u8], released: &[(String, Contract)]) -> Result<String> {
    let version = check_module(code_module(component)?, released)?;
    let (_, contract) = released
        .iter()
        .find(|(released, _)| *released == version)
        .context("a released version")?;
    let extra = extra_imports(component, &contract.reference()?)?;
    if !extra.is_empty() {
        bail!(
            "it imports {}, which contract {version} does not have, so hosts need not provide it",
            extra.join(", ")
        );
    }
    Ok(version)
}

/// The imports of a component that its reference does not have. The code module fits the reference, but a component
/// that was made with another adapter, or of more than the module, may import more, e.g. `wasi:sockets`.
fn extra_imports(component: &[u8], reference: &[u8]) -> Result<Vec<String>> {
    let allowed: HashSet<String> = component_imports(reference)?
        .iter()
        .map(|name| compatible(name))
        .collect();
    Ok(component_imports(component)?
        .into_iter()
        .filter(|name| !allowed.contains(&compatible(name)))
        .collect())
}

/// The imports of a component itself, not of the modules in it, e.g. `wasi:io/streams@0.2.12`.
fn component_imports(component: &[u8]) -> Result<Vec<String>> {
    let mut depth = 0;
    let mut imports = Vec::new();
    for payload in Parser::new(0).parse_all(component) {
        match payload? {
            Payload::Version { .. } => depth += 1,
            Payload::End(_) => depth -= 1,
            Payload::ComponentImportSection(section) if depth == 1 => {
                for import in section {
                    imports.push(import?.name.name.to_string());
                }
            }
            _ => {}
        }
    }
    Ok(imports)
}

/// What an import has to match in the reference: its name with the part of its version that hosts link by, the minor
/// version for 0.x and the major one otherwise, e.g. `wasi:io/streams@0.2`. An adapter of a newer Wasmtime imports a
/// newer patch version of WASI than the reference.
fn compatible(name: &str) -> String {
    let Some((base, version)) = name.split_once('@') else {
        return name.to_string();
    };
    let mut parts = version.split(['.', '-', '+']);
    match (parts.next(), parts.next()) {
        (Some("0"), Some(minor)) => format!("{base}@0.{minor}"),
        (Some(major), _) => format!("{base}@{major}"),
        _ => name.to_string(),
    }
}

/// Checks the code module of a component against the reference of its version; its version.
fn check_module(code: &[u8], released: &[(String, Contract)]) -> Result<String> {
    let module = signatures(code)?;
    let version = module_version(&module)?;
    let Some((_, contract)) = released.iter().find(|(released, _)| *released == version) else {
        bail!("contract {version} is not released");
    };
    let reference = signatures(&contract.reference_module()?)?;
    if let Some(import) = module.other_imports.first() {
        bail!("it imports {import}, which is not a function");
    }
    let mut problems = Vec::new();
    for ((import_module, name), ty) in &module.imports {
        match reference.imports.get(&(import_module.clone(), name.clone())) {
            None => problems.push(format!(
                "imports {import_module}#{name}, which contract {version} does not have"
            )),
            Some(expected) if expected != ty => {
                problems.push(format!("imports {import_module}#{name} as {ty}, not as {expected}"))
            }
            Some(_) => {}
        }
    }
    let exports: HashMap<&String, &FuncType> = module.exports.iter().map(|(name, ty)| (name, ty)).collect();
    for (name, expected) in &reference.exports {
        match exports.get(name) {
            None => problems.push(format!("does not export {name}")),
            Some(ty) if *ty != expected => problems.push(format!("exports {name} as {ty}, not as {expected}")),
            Some(_) => {}
        }
    }
    if !problems.is_empty() {
        problems.sort();
        bail!("it does not fit contract {version}:\n  {}", problems.join("\n  "));
    }
    Ok(version)
}

/// The reference components that @dbdcx/loader has glue for: every released version, and spec/current/ if it is a
/// draft.
fn references(folder: &Path) -> Result<()> {
    std::fs::create_dir_all(folder)?;
    let current = current()?;
    let mut contracts = released()?;
    let version = current.version()?;
    if version.ends_with(DRAFT) {
        contracts.push((version, current));
    }
    for (version, contract) in contracts {
        let path = folder.join(format!("{version}.wasm"));
        std::fs::write(&path, contract.reference()?).with_context(|| path.display().to_string())?;
    }
    Ok(())
}

fn main() -> Result<()> {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    match arguments.as_slice() {
        [command, folder] if command == "references" => references(Path::new(folder)),
        [command, extensions @ ..] if command == "check" && !extensions.is_empty() => {
            let released = released()?;
            for path in extensions {
                let component = std::fs::read(path).with_context(|| path.clone())?;
                let version = check(&component, &released).with_context(|| path.clone())?;
                println!("{path}: contract {version}");
            }
            Ok(())
        }
        _ => bail!("usage: contract references <folder> | contract check <extension>..."),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A released version is frozen: spec/current/ either is one, without changes but to its docs and new optional
    /// fields of the manifest, or a draft of the next.
    #[test]
    fn current_is_released_or_a_draft() -> Result<()> {
        let current = current()?;
        let version = current.version()?;
        let released = released()?;
        match released.iter().find(|(released, _)| *released == version) {
            Some((_, contract)) => {
                let frozen = contract.frozen()?;
                let now = without_new_manifest_fields(&current.frozen()?, &frozen);
                assert!(
                    now == frozen,
                    "spec/current/ changes contract {version}, which is released: make it {}{DRAFT}\n{}",
                    next_minor(&version),
                    changed_lines(&frozen, &now)
                );
            }
            None => assert!(
                version.ends_with(DRAFT),
                "spec/current/ is {version}, which is not released: a version is a draft (`{}{DRAFT}`) until its release",
                version.trim_end_matches(DRAFT)
            ),
        }
        Ok(())
    }

    #[test]
    fn released_versions_are_their_folders() -> Result<()> {
        for (folder, contract) in released()? {
            assert_eq!(contract.version()?, folder, "spec/released/{folder}");
            assert!(
                !folder.contains('-'),
                "spec/released/{folder}: a released version has no pre-release"
            );
        }
        Ok(())
    }

    /// Every test extension, in Rust and C++, fits the reference of its version.
    #[test]
    fn extensions_fit_their_contract() -> Result<()> {
        let current = current()?;
        let version = current.version()?;
        let mut contracts = released()?;
        if version.ends_with(DRAFT) {
            // Built from spec/current/: check them against its reference
            contracts.push((version, current));
        }
        let extensions = std::env::var("DBDCX_EXTENSIONS")?;
        assert!(!extensions.is_empty());
        for path in extensions.split(' ') {
            check(&std::fs::read(path)?, &contracts).with_context(|| path.to_string())?;
        }
        Ok(())
    }

    #[test]
    fn a_missing_export_does_not_fit() -> Result<()> {
        let released = released()?;
        let (version, contract) = released.last().context("no released version")?;
        // The reference fits itself, as its component
        assert_eq!(check_component(&contract.reference()?, &released)?, *version);
        // A reference has no manifest
        let error = format!("{:#}", check(&contract.reference()?, &released).unwrap_err());
        assert!(error.contains("no dbdcx-manifest"), "{error}");
        // Not without a post-return, which the glue calls
        let mut module = contract.reference_module()?;
        let name = signatures(&module)?
            .exports
            .into_iter()
            .find(|(name, _)| name.starts_with("cabi_post_"))
            .unwrap()
            .0;
        let renamed = name.replacen("cabi_post_", "cabi_pxst_", 1);
        let at = module
            .windows(name.len())
            .position(|window| window == name.as_bytes())
            .unwrap();
        module[at..at + name.len()].copy_from_slice(renamed.as_bytes());
        let error = format!("{:#}", check_module(&module, &released).unwrap_err());
        assert!(error.contains(&format!("does not export {name}")), "{error}");
        Ok(())
    }

    /// A component that imports more than its reference does not fit, whatever its code module.
    #[test]
    fn extra_imports_do_not_fit() -> Result<()> {
        let released = released()?;
        let (_, contract) = released.last().context("no released version")?;
        let reference = contract.reference()?;
        assert!(extra_imports(&reference, &reference)?.is_empty());
        // A component of a world that imports an interface which no contract has
        let mut resolve = Resolve::default();
        let package = resolve.push_str(
            "other.wit",
            "package other:sockets@0.2.12; interface tcp { connect: func(); } world w { import tcp; }",
        )?;
        let world = resolve.select_world(&[package], Some("w"))?;
        let mut module = dummy_module(
            &resolve,
            world,
            ManglingAndAbi::Legacy(LiftLowerAbi::Sync),
            IndexType::I32,
        );
        embed_component_metadata(&mut module, &resolve, world, StringEncoding::UTF8, false)?;
        let component = ComponentEncoder::default().module(&module)?.encode()?;
        assert_eq!(extra_imports(&component, &reference)?, ["other:sockets/tcp@0.2.12"]);
        Ok(())
    }

    #[test]
    fn newer_patch_versions_are_compatible() {
        assert_eq!(
            compatible("wasi:io/streams@0.2.13"),
            compatible("wasi:io/streams@0.2.12")
        );
        assert_ne!(
            compatible("wasi:io/streams@0.3.0"),
            compatible("wasi:io/streams@0.2.12")
        );
        assert_eq!(compatible("wasi:io/streams@1.4.0"), compatible("wasi:io/streams@1.0.0"));
        assert_ne!(
            compatible("dbdcx:runtime/tasks@0.2.0"),
            compatible("dbdcx:runtime/tasks@0.1.0")
        );
    }

    /// The contract without the fields that it adds at the end of tables of the manifest, which older readers skip. A
    /// field that is required, or before another one, stays and is a change.
    fn without_new_manifest_fields(now: &str, frozen: &str) -> String {
        let mut frozen = frozen.lines().peekable();
        let mut manifest = false;
        let mut kept = Vec::new();
        for line in now.lines() {
            match line {
                "namespace dbdcx.runtime;" => manifest = true,
                "root_type Manifest;" => manifest = false,
                _ => {}
            }
            let optional_field = line.contains(": ") && line.ends_with(';') && !line.contains('(');
            if manifest && optional_field && frozen.peek() == Some(&"}") {
                continue;
            }
            if frozen.peek() == Some(&line) {
                frozen.next();
            }
            kept.push(line);
        }
        kept.join("\n")
    }

    #[test]
    fn only_optional_fields_at_the_end_extend_a_released_manifest() {
        let schema = |parameter: &str, setting: &str| {
            format!(
                "namespace dbdcx.runtime;\ntable Parameter {{\nname: string;\n{parameter}}}\nroot_type Manifest;\n\
                 table Setting {{\nvalue: string;\n{setting}}}"
            )
        };
        let frozen = schema("", "");
        let extends = |now: &str| without_new_manifest_fields(now, &frozen) == frozen;
        assert!(extends(&frozen));
        assert!(extends(&schema("description: string;\nunit: string;\n", "")));
        assert!(!extends(&schema("description: string (required);\n", "")));
        assert!(!extends(&schema("", "description: string;\n")));
        assert!(!extends(
            &frozen.replace("name: string;", "unit: string;\nname: string;")
        ));
        assert!(!extends(&frozen.replace("name: string;", "name: [ubyte];")));
        assert!(!extends(&frozen.replace("name: string;\n", "")));
    }

    /// The lines that only one text has, `-` for the first and `+` for the second.
    fn changed_lines(before: &str, after: &str) -> String {
        let only = |a: &str, b: &str, sign: char| -> Vec<String> {
            let mut rest: Vec<&str> = b.lines().collect();
            a.lines()
                .filter(|line| match rest.iter().position(|other| other == line) {
                    Some(at) => {
                        rest.remove(at);
                        false
                    }
                    None => true,
                })
                .map(|line| format!("{sign} {}", line.trim()))
                .collect()
        };
        [only(before, after, '-'), only(after, before, '+')].concat().join("\n")
    }

    fn next_minor(version: &str) -> String {
        let parts: Vec<u64> = version.split('.').map(|part| part.parse().unwrap_or(0)).collect();
        match parts.as_slice() {
            [0, minor, _] => format!("0.{}.0", minor + 1),
            [major, ..] => format!("{}.0.0", major + 1),
            [] => version.to_string(),
        }
    }
}
