//! The manifest of an extension (runtime contract, Manifest). Its author writes it as `dbdcx.yaml`. The build validates
//! it, checks that its functions are those that the extension registers, and writes it into the component as the custom
//! section `dbdcx-manifest`, right after the header, so that a host reads it from the first bytes of the file. Hosts,
//! the registry and `contract check` read it back.

use std::collections::{BTreeSet, HashSet};
use std::fmt;

use anyhow::{Context, Result, bail};
use dbdcx_schemas::runtime::{
    CapabilityT, ExampleT, FunctionDeclarationT, FunctionKind, Manifest as ManifestTable, ManifestT, SettingDescriptorT,
};
use serde::{Deserialize, Serialize};
use wasmparser::{Encoding, Parser, Payload};

/// The custom section of the component with the `Manifest` FlatBuffer.
pub const MANIFEST_SECTION: &str = "dbdcx-manifest";

/// The custom section of the code module in which the SDKs list the functions that the extension registers, as lines
/// `<kind> <name>`.
pub const REGISTERED_SECTION: &str = "dbdcx-registered";

/// The capability of the functions, which every extension has.
const FUNCTIONS: &str = "functions";

/// The manifest, as its author writes it in `dbdcx.yaml`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    /// The id of the extension, e.g. `xlsx`
    pub name: String,
    pub title: String,
    pub description: String,
    /// The version of the extension, e.g. `1.2.0`; its release has the tag `v<version>`
    pub version: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub settings: Vec<Setting>,
    pub functions: Vec<Function>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub examples: Vec<Example>,
}

/// A setting that the host can set, as `<name of the extension>.<name>`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Setting {
    pub name: String,
    pub description: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Scalar,
    Table,
}

impl Kind {
    fn parse(text: &str) -> Option<Kind> {
        match text {
            "scalar" => Some(Kind::Scalar),
            "table" => Some(Kind::Table),
            _ => None,
        }
    }

    fn schema(self) -> FunctionKind {
        match self {
            Kind::Scalar => FunctionKind::Scalar,
            Kind::Table => FunctionKind::Table,
        }
    }

    fn of(kind: FunctionKind) -> Result<Kind> {
        match kind {
            FunctionKind::Scalar => Ok(Kind::Scalar),
            FunctionKind::Table => Ok(Kind::Table),
            other => bail!("unknown kind of function {}", other.0),
        }
    }
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Kind::Scalar => "scalar",
            Kind::Table => "table",
        })
    }
}

/// A function that the extension registers.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Function {
    pub name: String,
    pub kind: Kind,
    pub description: String,
}

/// How users use a function: statements that they run, in their order.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Example {
    pub title: String,
    pub description: String,
    pub function: String,
    /// The kind of the function, needed only if a scalar and a table function have its name
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<Kind>,
    pub statements: Vec<String>,
}

impl Manifest {
    /// The manifest of `dbdcx.yaml`, valid. Its values are strings as written, also e.g. `0.10` or `yes`, as serde
    /// asks for strings. Descriptions and statements lose trailing whitespace and the blank lines around them, e.g. the
    /// final newline of a block scalar (`|` or `>`), which already has no indentation of its own.
    pub fn parse(yaml: &str) -> Result<Manifest> {
        let mut manifest: Manifest = serde_saphyr::from_str(yaml)?;
        manifest.description = tidy(&manifest.description);
        for setting in &mut manifest.settings {
            setting.description = tidy(&setting.description);
        }
        for function in &mut manifest.functions {
            function.description = tidy(&function.description);
        }
        for example in &mut manifest.examples {
            example.description = tidy(&example.description);
            for statement in &mut example.statements {
                *statement = tidy(statement);
            }
        }
        manifest.validate()?;
        Ok(manifest)
    }

    /// Checks the rules of the contracts and of the registry, and lists every problem.
    pub fn validate(&self) -> Result<()> {
        let mut problems = Vec::new();
        name(&mut problems, &self.name);
        line(&mut problems, "the title", &self.title);
        text(&mut problems, "the description", &self.description);
        if !is_version(&self.version) {
            problems.push(format!("the version {:?} is no version like 1.2.0", self.version));
        }
        let mut settings = HashSet::new();
        for setting in &self.settings {
            identifier(&mut problems, "a setting", &setting.name);
            text(
                &mut problems,
                &format!("the description of setting {}", setting.name),
                &setting.description,
            );
            if !settings.insert(&setting.name) {
                problems.push(format!("setting {} is declared twice", setting.name));
            }
        }
        if !(1..=100).contains(&self.functions.len()) {
            problems.push(format!("it declares {} functions, not 1 to 100", self.functions.len()));
        }
        let mut functions = HashSet::new();
        for function in &self.functions {
            identifier(&mut problems, "a function", &function.name);
            let name = format!("{} function {}", function.kind, function.name);
            text(
                &mut problems,
                &format!("the description of {name}"),
                &function.description,
            );
            if !functions.insert((function.kind, &function.name)) {
                problems.push(format!("{name} is declared twice"));
            }
        }
        if self.examples.len() > 20 {
            problems.push(format!("it has {} examples, not at most 20", self.examples.len()));
        }
        for example in &self.examples {
            let name = format!("example {:?}", example.title);
            line(&mut problems, &format!("the title of {name}"), &example.title);
            text(
                &mut problems,
                &format!("the description of {name}"),
                &example.description,
            );
            if let Err(error) = self.example_kind(example) {
                problems.push(format!("{name}: {error}"));
            }
            if !(1..=20).contains(&example.statements.len()) {
                problems.push(format!(
                    "{name} has {} statements, not 1 to 20",
                    example.statements.len()
                ));
            }
            for statement in &example.statements {
                if statement.trim().is_empty() || statement.chars().count() > 10000 {
                    problems.push(format!(
                        "{name} has a statement that is empty or longer than 10000 characters"
                    ));
                }
            }
        }
        if !problems.is_empty() {
            bail!("the manifest is not valid:\n  {}", problems.join("\n  "));
        }
        Ok(())
    }

    /// The kind of the function of an example.
    fn example_kind(&self, example: &Example) -> Result<Kind> {
        let kinds: Vec<Kind> = self
            .functions
            .iter()
            .filter(|function| function.name == example.function)
            .map(|function| function.kind)
            .collect();
        match (example.kind, kinds.as_slice()) {
            (Some(kind), kinds) if kinds.contains(&kind) => Ok(kind),
            (None, [kind]) => Ok(*kind),
            (None, [_, _]) => bail!("{} is a scalar and a table function: name its kind", example.function),
            (Some(kind), _) => bail!("the manifest declares no {kind} function {}", example.function),
            (None, _) => bail!("the manifest declares no function {}", example.function),
        }
    }

    /// The `Manifest` FlatBuffer of an extension of a version of the contract.
    pub fn encode(&self, contract: &str) -> Result<Vec<u8>> {
        // The owned types of flatc are non-exhaustive
        let mut capability = CapabilityT::default();
        capability.name = Some(FUNCTIONS.to_string());
        capability.version = Some(contract.to_string());
        let mut manifest = ManifestT::default();
        manifest.id = Some(self.name.clone());
        manifest.title = Some(self.title.clone());
        manifest.description = Some(self.description.clone());
        manifest.version = Some(self.version.clone());
        manifest.capabilities = Some(vec![capability]);
        manifest.settings = Some(
            self.settings
                .iter()
                .map(|setting| {
                    let mut descriptor = SettingDescriptorT::default();
                    descriptor.name = Some(setting.name.clone());
                    descriptor.description = Some(setting.description.clone());
                    descriptor
                })
                .collect(),
        );
        let mut examples = Vec::new();
        for example in &self.examples {
            let mut table = ExampleT::default();
            table.title = Some(example.title.clone());
            table.description = Some(example.description.clone());
            table.function = Some(example.function.clone());
            table.function_kind = self.example_kind(example)?.schema();
            table.statements = Some(example.statements.clone());
            examples.push(table);
        }
        manifest.functions = Some(
            self.functions
                .iter()
                .map(|function| {
                    let mut declaration = FunctionDeclarationT::default();
                    declaration.name = Some(function.name.clone());
                    declaration.kind = function.kind.schema();
                    declaration.description = Some(function.description.clone());
                    declaration
                })
                .collect(),
        );
        manifest.examples = Some(examples);
        let mut builder = flatbuffers::FlatBufferBuilder::new();
        let root = manifest.pack(&mut builder);
        builder.finish(root, None);
        Ok(builder.finished_data().to_vec())
    }

    /// The manifest of a `Manifest` FlatBuffer, and the version of its capability `functions`. The kind of an example
    /// is only there if a scalar and a table function have its name, as authors write it.
    pub fn decode(manifest: &[u8]) -> Result<(Manifest, String)> {
        let manifest = flatbuffers::root::<ManifestTable>(manifest)
            .context("dbdcx-manifest is no Manifest")?
            .unpack();
        let capabilities = manifest.capabilities.unwrap_or_default();
        let contract = match capabilities.as_slice() {
            [capability] if capability.name.as_deref() == Some(FUNCTIONS) => capability
                .version
                .clone()
                .context("the capability functions has no version")?,
            _ => bail!("the manifest has other capabilities than {FUNCTIONS}"),
        };
        let mut declared = Vec::new();
        for function in manifest.functions.unwrap_or_default() {
            declared.push(Function {
                name: function.name.unwrap_or_default(),
                kind: Kind::of(function.kind)?,
                description: function.description.unwrap_or_default(),
            });
        }
        let mut examples = Vec::new();
        for example in manifest.examples.unwrap_or_default() {
            let function = example.function.unwrap_or_default();
            let kinds = declared.iter().filter(|declared| declared.name == function).count();
            examples.push(Example {
                title: example.title.unwrap_or_default(),
                description: example.description.unwrap_or_default(),
                kind: if kinds > 1 {
                    Some(Kind::of(example.function_kind)?)
                } else {
                    None
                },
                function,
                statements: example.statements.unwrap_or_default(),
            });
        }
        let manifest = Manifest {
            name: manifest.id.unwrap_or_default(),
            title: manifest.title.unwrap_or_default(),
            description: manifest.description.unwrap_or_default(),
            version: manifest.version.unwrap_or_default(),
            settings: manifest
                .settings
                .unwrap_or_default()
                .into_iter()
                .map(|setting| Setting {
                    name: setting.name.unwrap_or_default(),
                    description: setting.description.unwrap_or_default(),
                })
                .collect(),
            functions: declared,
            examples,
        };
        manifest.validate()?;
        Ok((manifest, contract))
    }
}

/// The component of an extension with its manifest, right after the header. The functions of the manifest must be
/// those that the code module registers.
pub fn embed(manifest: &Manifest, component: &[u8]) -> Result<Vec<u8>> {
    let parts = Parts::of(component)?;
    if parts.section(MANIFEST_SECTION).is_some() {
        bail!("the component has a manifest already");
    }
    check_registrations(manifest, parts.code.context("the component has no core module")?)?;
    let manifest = manifest.encode(&parts.contract()?)?;
    let mut output = Vec::with_capacity(component.len() + manifest.len() + 32);
    output.extend_from_slice(&component[..8]);
    custom_section(&mut output, MANIFEST_SECTION, &manifest);
    output.extend_from_slice(&component[8..]);
    read(&output).context("reading the manifest back")?;
    Ok(output)
}

/// The manifest of a component, valid, and the version of the contract, which is that of its capability `functions`
/// and of its interfaces.
pub fn read(component: &[u8]) -> Result<(Manifest, String)> {
    let parts = Parts::of(component)?;
    let manifest = parts
        .section(MANIFEST_SECTION)
        .context("the component has no dbdcx-manifest")??;
    let (manifest, version) = Manifest::decode(manifest)?;
    let contract = parts.contract()?;
    if version != contract {
        bail!("the manifest has the functions of contract {version}, but the interfaces are of {contract}");
    }
    Ok((manifest, contract))
}

/// Files by their name.
pub type Files = Vec<(String, Vec<u8>)>;

/// The targets of the registry: a component of a module with a 32-bit or with a 64-bit memory.
pub const TARGETS: [&str; 2] = ["wasm32-wasip1", "wasm64-wasip1"];

/// The files of a release of an extension: of every variant, `<name>-<target>.wasm`. The variants must have the same
/// manifest and the memory of their target, and a tag must be `v<version>` of the manifest.
pub fn package(variants: &[(String, Vec<u8>)], tag: Option<&str>) -> Result<(Manifest, Files)> {
    let mut manifest: Option<Manifest> = None;
    let mut files = Vec::new();
    let mut targets = HashSet::new();
    for (target, component) in variants {
        if !TARGETS.contains(&target.as_str()) {
            bail!("{target} is not a target of the registry: {}", TARGETS.join(", "));
        }
        if !targets.insert(target) {
            bail!("{target} has more than one file");
        }
        let (read, _) = read(component).with_context(|| format!("the file of {target}"))?;
        let memory64 = memory64(Parts::of(component)?.code.context("the component has no core module")?)?;
        if memory64 != (target == "wasm64-wasip1") {
            bail!(
                "the file of {target} has a {}-bit memory",
                if memory64 { 64 } else { 32 }
            );
        }
        match &manifest {
            None => manifest = Some(read),
            Some(first) if *first != read => {
                bail!("the file of {target} has another manifest than the variants before it")
            }
            Some(_) => {}
        }
        let name = format!(
            "{}-{target}.wasm",
            manifest.as_ref().map_or("", |manifest| &manifest.name)
        );
        files.push((name, component.clone()));
    }
    let manifest = manifest.context("no files")?;
    if let Some(tag) = tag.filter(|tag| *tag != format!("v{}", manifest.version)) {
        bail!(
            "the tag is {tag}, but the manifest is of version {0}: its tag is v{0}",
            manifest.version
        );
    }
    files.sort();
    Ok((manifest, files))
}

/// Whether the memory of a module has 64-bit addresses.
fn memory64(module: &[u8]) -> Result<bool> {
    for payload in Parser::new(0).parse_all(module) {
        if let Payload::MemorySection(memories) = payload?
            && let Some(memory) = memories.into_iter().next()
        {
            return Ok(memory?.memory64);
        }
    }
    bail!("the module defines no memory")
}

/// Checks that the functions of the manifest are those that the code module registers.
pub fn check_registrations(manifest: &Manifest, code: &[u8]) -> Result<()> {
    let mut registered = BTreeSet::new();
    let mut found = false;
    for payload in Parser::new(0).parse_all(code) {
        if let Payload::CustomSection(section) = payload? {
            if section.name() != REGISTERED_SECTION {
                continue;
            }
            found = true;
            let text = std::str::from_utf8(section.data()).context("dbdcx-registered is no text")?;
            for line in text
                .split('\n')
                .map(|line| line.trim_matches('\0'))
                .filter(|line| !line.is_empty())
            {
                let (kind, name) = line
                    .split_once(' ')
                    .and_then(|(kind, name)| Some((Kind::parse(kind)?, name)))
                    .with_context(|| format!("dbdcx-registered has the line {line:?}"))?;
                registered.insert((kind, name.to_string()));
            }
        }
    }
    if !found {
        bail!("the module does not list its functions in {REGISTERED_SECTION}: build it with dbdcx_rust or dbdcx_cc");
    }
    let declared: BTreeSet<(Kind, String)> = manifest
        .functions
        .iter()
        .map(|function| (function.kind, function.name.clone()))
        .collect();
    let mut problems = Vec::new();
    for (kind, name) in registered.difference(&declared) {
        problems.push(format!(
            "it registers the {kind} function {name}, which the manifest does not declare"
        ));
    }
    for (kind, name) in declared.difference(&registered) {
        problems.push(format!(
            "the manifest declares the {kind} function {name}, which it does not register"
        ));
    }
    if !problems.is_empty() {
        bail!("the functions differ:\n  {}", problems.join("\n  "));
    }
    Ok(())
}

/// What the manifest needs of a component: its own custom sections, its first core module and the names of its
/// exports.
struct Parts<'a> {
    sections: Vec<(&'a str, &'a [u8])>,
    code: Option<&'a [u8]>,
    exports: Vec<&'a str>,
}

impl<'a> Parts<'a> {
    fn of(component: &'a [u8]) -> Result<Parts<'a>> {
        let mut parts = Parts {
            sections: Vec::new(),
            code: None,
            exports: Vec::new(),
        };
        let mut depth = 0;
        for payload in Parser::new(0).parse_all(component) {
            match payload? {
                Payload::Version { encoding, .. } => {
                    if depth == 0 && encoding != Encoding::Component {
                        bail!("the extension is a core module, not a component");
                    }
                    depth += 1;
                }
                Payload::End(_) => depth -= 1,
                Payload::CustomSection(section) if depth == 1 => parts.sections.push((section.name(), section.data())),
                Payload::ModuleSection { unchecked_range, .. } if parts.code.is_none() => {
                    parts.code = Some(&component[unchecked_range.start as usize..unchecked_range.end as usize]);
                }
                Payload::ComponentExportSection(section) if depth == 1 => {
                    for export in section {
                        parts.exports.push(export?.name.name);
                    }
                }
                _ => {}
            }
        }
        Ok(parts)
    }

    /// The custom section of a name, if the component has it; an error if it has it more than once.
    fn section(&self, name: &str) -> Option<Result<&'a [u8]>> {
        let mut sections = self.sections.iter().filter(|(section, _)| *section == name);
        let (_, data) = sections.next()?;
        Some(match sections.next() {
            Some(_) => Err(anyhow::anyhow!("the component has {name} more than once")),
            None => Ok(*data),
        })
    }

    /// The version of the contract in the names of the exports, e.g. `dbdcx:functions/table-function@0.1.0`.
    fn contract(&self) -> Result<String> {
        let versions: BTreeSet<&str> = self
            .exports
            .iter()
            .filter(|name| name.starts_with("dbdcx:"))
            .filter_map(|name| name.split_once('@').map(|(_, version)| version))
            .collect();
        match versions.into_iter().collect::<Vec<_>>().as_slice() {
            [version] => Ok(version.to_string()),
            [] => bail!("the component exports no interface of dbdcx"),
            versions => bail!(
                "the component exports several versions of the contract: {}",
                versions.join(", ")
            ),
        }
    }
}

/// Appends a custom section.
fn custom_section(output: &mut Vec<u8>, name: &str, data: &[u8]) {
    let mut name_length = Vec::new();
    leb128(&mut name_length, name.len());
    output.push(0);
    leb128(output, name_length.len() + name.len() + data.len());
    output.extend_from_slice(&name_length);
    output.extend_from_slice(name.as_bytes());
    output.extend_from_slice(data);
}

fn leb128(output: &mut Vec<u8>, mut value: usize) {
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            output.push(byte);
            return;
        }
        output.push(byte | 0x80);
    }
}

/// A text without trailing whitespace and without blank lines before and after it.
fn tidy(text: &str) -> String {
    let lines: Vec<&str> = text.lines().map(str::trim_end).collect();
    lines.join("\n").trim_matches('\n').to_string()
}

/// The name of an extension, e.g. `dbdcx-excel`: lowercase letters, digits, underscores and hyphens, starting with a
/// letter and not ending with a hyphen, at most 63 characters. Its files are named after it, and hosts its settings.
fn name(problems: &mut Vec<String>, name: &str) {
    let mut characters = name.chars();
    let valid = matches!(characters.next(), Some('a'..='z'))
        && characters.all(|character| matches!(character, 'a'..='z' | '0'..='9' | '_' | '-'))
        && !name.ends_with('-')
        && name.len() <= 63;
    if !valid {
        problems.push(format!(
            "the name, {name:?}, is not lowercase letters, digits, underscores and hyphens, starting with a letter and not \
             ending with a hyphen, at most 63"
        ));
    }
}

/// An identifier: lowercase letters, digits and underscores, starting with a letter, at most 63 characters.
fn identifier(problems: &mut Vec<String>, what: &str, name: &str) {
    let mut characters = name.chars();
    let valid = matches!(characters.next(), Some('a'..='z'))
        && characters.all(|character| matches!(character, 'a'..='z' | '0'..='9' | '_'))
        && name.len() <= 63;
    if !valid {
        problems.push(format!(
            "{what}, {name:?}, is not lowercase letters, digits and underscores, starting with a letter, at most 63"
        ));
    }
}

/// One line of 1 to 100 characters.
fn line(problems: &mut Vec<String>, what: &str, line: &str) {
    if line.trim().is_empty() || line.contains('\n') || line.chars().count() > 100 {
        problems.push(format!("{what} is not one line of 1 to 100 characters"));
    }
}

/// A text of 1 to 1000 characters.
fn text(problems: &mut Vec<String>, what: &str, text: &str) {
    if text.trim().is_empty() || text.chars().count() > 1000 {
        problems.push(format!("{what} is not 1 to 1000 characters"));
    }
}

/// A version like 1.2.0, maybe with a pre-release, e.g. 1.2.0-rc.1.
fn is_version(version: &str) -> bool {
    let (core, pre_release) = match version.split_once('-') {
        Some((core, pre_release)) => (core, Some(pre_release)),
        None => (version, None),
    };
    let numbers: Vec<&str> = core.split('.').collect();
    numbers.len() == 3
        && numbers
            .iter()
            .all(|number| !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit()))
        && pre_release.is_none_or(|pre_release| {
            !pre_release.is_empty()
                && pre_release
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'.')
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    const MANIFEST: &str = r#"
name: sheets
title: Sheets
description: Reads sheets.
version: 1.2.0

settings:
  - name: max_rows
    description: The most rows that a sheet has.

functions:
  - name: read_sheet
    kind: table
    description: Reads a sheet.

  - name: cell
    kind: scalar
    description: A cell.

  - name: cell
    kind: table
    description: The cells.

examples:
  - title: Read
    description: Reads one.
    function: read_sheet
    statements:
      - |
        SELECT *
        FROM read_sheet('a.xlsx')
          WHERE true

  - title: Cells
    description: All.
    function: cell
    kind: table
    statements:
      - SELECT 2
"#;

    /// A code module that registers functions.
    fn module(registered: &str) -> Vec<u8> {
        let mut module = wasm_encoder::Module::new();
        module.section(&wasm_encoder::CustomSection {
            name: REGISTERED_SECTION.into(),
            data: registered.as_bytes().into(),
        });
        module.finish()
    }

    #[test]
    fn statements_keep_only_their_own_indentation() -> Result<()> {
        let manifest = Manifest::parse(MANIFEST)?;
        assert_eq!(
            manifest.examples[0].statements,
            ["SELECT *\nFROM read_sheet('a.xlsx')\n  WHERE true"]
        );
        Ok(())
    }

    #[test]
    fn values_are_strings_as_written() -> Result<()> {
        // A YAML reader that guesses types makes 1.10 a number and yes a boolean
        let manifest = Manifest::parse(
            &MANIFEST
                .replace("version: 1.2.0", "version: 1.10.0")
                .replace("title: Sheets", "title: yes"),
        )?;
        assert_eq!((manifest.version.as_str(), manifest.title.as_str()), ("1.10.0", "yes"));
        let error = format!(
            "{:#}",
            Manifest::parse(&format!("{MANIFEST}name: other\n")).unwrap_err()
        );
        assert!(error.contains("duplicate"), "{error}");
        Ok(())
    }

    #[test]
    fn unknown_fields_are_errors() {
        let error = format!(
            "{:#}",
            Manifest::parse(&format!("{MANIFEST}license: MIT\n")).unwrap_err()
        );
        assert!(error.contains("license"), "{error}");
    }

    #[test]
    fn encodes_and_decodes() -> Result<()> {
        let manifest = Manifest::parse(MANIFEST)?;
        let encoded = manifest.encode("0.1.0")?;
        assert_eq!(Manifest::decode(&encoded)?, (manifest, "0.1.0".to_string()));
        Ok(())
    }

    #[test]
    fn lists_every_problem() {
        let invalid = MANIFEST
            .replace("name: sheets", "name: Sheets")
            .replace("version: 1.2.0", "version: 1.2")
            .replace("    kind: table\n    statements", "    statements");
        let error = format!("{:#}", Manifest::parse(&invalid).unwrap_err());
        assert!(error.contains(r#"the name, "Sheets""#), "{error}");
        assert!(error.contains("the version"), "{error}");
        assert!(error.contains("cell is a scalar and a table function"), "{error}");
        // Names of extensions may have hyphens, those of functions and settings not
        assert!(Manifest::parse(&MANIFEST.replace("name: sheets", "name: dbdcx-sheets")).is_ok());
        let error = format!(
            "{:#}",
            Manifest::parse(&MANIFEST.replace("name: read_sheet", "name: read-sheet")).unwrap_err()
        );
        assert!(error.contains(r#"a function, "read-sheet""#), "{error}");
    }

    #[test]
    fn functions_are_those_registered() -> Result<()> {
        let manifest = Manifest::parse(MANIFEST)?;
        check_registrations(&manifest, &module("table read_sheet\nscalar cell\n\0table cell\n\0"))?;
        let error = format!(
            "{:#}",
            check_registrations(&manifest, &module("table read_sheet\nscalar cell\nscalar other\n")).unwrap_err()
        );
        assert!(error.contains("registers the scalar function other"), "{error}");
        assert!(error.contains("declares the table function cell"), "{error}");
        let error = format!(
            "{:#}",
            check_registrations(&manifest, &wasm_encoder::Module::new().finish()).unwrap_err()
        );
        assert!(error.contains("does not list its functions"), "{error}");
        Ok(())
    }

    /// A component of a world with one table function, `read_sheet`, and its manifest, whose name is `sheets`.
    fn component(memory64: bool) -> Result<Vec<u8>> {
        let mut resolve = wit_parser::Resolve::default();
        let package = resolve.push_str(
            "world.wit",
            "package dbdcx:functions@0.1.0; interface table-function { run: func(); } world extension { export table-function; }",
        )?;
        let world = resolve.select_world(&[package], Some("extension"))?;
        let index = if memory64 {
            wit_component::IndexType::I64
        } else {
            wit_component::IndexType::I32
        };
        let mut module = wit_component::dummy_module(
            &resolve,
            world,
            wit_parser::ManglingAndAbi::Legacy(wit_parser::LiftLowerAbi::Sync),
            index,
        );
        // The registrations that the SDKs record
        use wasm_encoder::Section as _;
        wasm_encoder::CustomSection {
            name: REGISTERED_SECTION.into(),
            data: b"table read_sheet\n".as_slice().into(),
        }
        .append_to(&mut module);
        wit_component::embed_component_metadata(
            &mut module,
            &resolve,
            world,
            wit_component::StringEncoding::UTF8,
            false,
        )?;
        let component = wit_component::ComponentEncoder::default().module(&module)?.encode()?;
        let manifest = Manifest::parse(
            r#"
name: sheets
title: Sheets
description: Reads sheets.
version: 1.2.0
functions:
  - name: read_sheet
    kind: table
    description: Reads a sheet.
"#,
        )?;
        embed(&manifest, &component)
    }

    #[test]
    fn packages_the_files_of_a_release() -> Result<()> {
        let file = component(false)?;
        let (manifest, files) = package(&[("wasm32-wasip1".to_string(), file.clone())], Some("v1.2.0"))?;
        assert_eq!(manifest.name, "sheets");
        let names: Vec<&str> = files.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, ["sheets-wasm32-wasip1.wasm"]);
        assert_eq!(files[0].1, file);
        Ok(())
    }

    #[test]
    fn a_release_has_the_tag_of_its_version_and_targets_of_its_memory() -> Result<()> {
        let file = component(false)?;
        let error = format!(
            "{:#}",
            package(&[("wasm32-wasip1".to_string(), file.clone())], Some("v1.3.0")).unwrap_err()
        );
        assert!(error.contains("its tag is v1.2.0"), "{error}");
        let error = format!(
            "{:#}",
            package(&[("wasm64-wasip1".to_string(), file.clone())], None).unwrap_err()
        );
        assert!(error.contains("has a 32-bit memory"), "{error}");
        let error = format!(
            "{:#}",
            package(&[("wasm32-wasip2".to_string(), file)], None).unwrap_err()
        );
        assert!(error.contains("not a target of the registry"), "{error}");
        Ok(())
    }

    #[test]
    fn versions() {
        for version in ["0.1.0", "1.20.3", "1.2.0-rc.1"] {
            assert!(is_version(version), "{version}");
        }
        for version in ["1.2", "v1.2.0", "1.2.x", "1.2.0-", ""] {
            assert!(!is_version(version), "{version}");
        }
    }
}
