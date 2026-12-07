//! The interfaces as a host sees them, for `dbdcx-test-core`: one module per interface.
//!
//! wit-bindgen and wasmtime generate hosts for components, but an extension is a core module with a shared memory. So this
//! generates what a host needs to call its exports: the types, with their layout through the macros `record!` and
//! `variant!`, and a constant for every function of a resource.

use std::collections::BTreeSet;
use std::fmt::Write;

use anyhow::{Context, Result, bail, ensure};
use wit_bindgen_core::wit_parser::{
    Docs, Function, Handle, Interface, InterfaceId, Resolve, Type, TypeDefKind, TypeId, TypeOwner, WorldId, WorldItem,
};

use crate::names::{pascal, snake};

fn constant(name: &str) -> String {
    snake(name).to_uppercase()
}

struct Host<'a> {
    resolve: &'a Resolve,
}

impl Host<'_> {
    /// Follows `use` and aliases to the declaration.
    fn declaration(&self, id: TypeId) -> TypeId {
        match self.resolve.types[id].kind {
            TypeDefKind::Type(Type::Id(target)) => self.declaration(target),
            _ => id,
        }
    }

    /// The module of an interface: package, then interface.
    fn module(&self, id: InterfaceId) -> Result<(String, String)> {
        let interface = &self.resolve.interfaces[id];
        let package = interface.package.context("an interface without a package")?;
        let name = interface.name.as_ref().context("an interface without a name")?;
        Ok((snake(&self.resolve.packages[package].name.name), snake(name)))
    }

    /// A type that the interface declares, with its path.
    fn path(&self, id: TypeId) -> Result<String> {
        let declaration = &self.resolve.types[id];
        let name = declaration.name.as_ref().context("a type without a name")?;
        let TypeOwner::Interface(owner) = declaration.owner else {
            bail!("the type {name} belongs to no interface");
        };
        let (package, interface) = self.module(owner)?;
        Ok(format!("crate::interfaces::{package}::{interface}::{}", pascal(name)))
    }

    fn type_name(&self, ty: &Type) -> Result<String> {
        Ok(match ty {
            Type::Bool => "bool".into(),
            Type::U8 => "u8".into(),
            Type::U16 => "u16".into(),
            Type::U32 => "u32".into(),
            Type::U64 => "u64".into(),
            Type::String => "String".into(),
            Type::Id(id) => {
                let id = self.declaration(*id);
                match &self.resolve.types[id].kind {
                    TypeDefKind::Record(_) | TypeDefKind::Variant(_) | TypeDefKind::Enum(_) => self.path(id)?,
                    TypeDefKind::Handle(Handle::Own(resource)) => {
                        format!("crate::Resource<{}>", self.path(self.declaration(*resource))?)
                    }
                    TypeDefKind::Option(element) => format!("Option<{}>", self.type_name(element)?),
                    TypeDefKind::List(element) => format!("Vec<{}>", self.type_name(element)?),
                    TypeDefKind::Type(target) => self.type_name(target)?,
                    TypeDefKind::Tuple(tuple) if tuple.types.len() == 2 => format!(
                        "({}, {})",
                        self.type_name(&tuple.types[0])?,
                        self.type_name(&tuple.types[1])?
                    ),
                    other => bail!("hosts do not support a {} here", other.as_str()),
                }
            }
            other => bail!("hosts do not support the type {other:?}"),
        })
    }

    /// Whether a value is only numbers: the host can write it, and it is `Copy`.
    fn is_plain(&self, ty: &Type) -> bool {
        match ty {
            Type::String => false,
            Type::Id(id) => match &self.resolve.types[self.declaration(*id)].kind {
                TypeDefKind::Record(record) => record.fields.iter().all(|field| self.is_plain(&field.ty)),
                TypeDefKind::Variant(variant) => {
                    let mut payloads = variant.cases.iter().filter_map(|case| case.ty.as_ref());
                    payloads.all(|payload| self.is_plain(payload))
                }
                TypeDefKind::Enum(_) => true,
                TypeDefKind::Option(element) | TypeDefKind::Type(element) => self.is_plain(element),
                _ => false,
            },
            _ => true,
        }
    }

    fn declare(&self, code: &mut String, name: &str, id: TypeId, interface: &str) -> Result<()> {
        let declaration = &self.resolve.types[id];
        let plain = self.is_plain(&Type::Id(id));
        let derive = if plain {
            "Clone, Copy, Debug, PartialEq, Eq"
        } else {
            "Clone, Debug, PartialEq, Eq"
        };
        let write = if plain { " write" } else { "" };
        let docs = |docs: &Docs| comment(docs);
        let type_name = pascal(name);
        match &declaration.kind {
            TypeDefKind::Record(record) => {
                writeln!(code, "crate::record! {{{write}")?;
                writeln!(
                    code,
                    "{}#[derive({derive})]\npub struct {type_name} {{",
                    docs(&declaration.docs)
                )?;
                for field in &record.fields {
                    let ty = self.type_name(&field.ty)?;
                    writeln!(code, "{}pub {}: {ty},", docs(&field.docs), snake(&field.name))?;
                }
                writeln!(code, "}}}}\n")?;
            }
            TypeDefKind::Variant(variant) => {
                writeln!(code, "crate::variant! {{{write}")?;
                writeln!(
                    code,
                    "{}#[derive({derive})]\npub enum {type_name} {{",
                    docs(&declaration.docs)
                )?;
                for case in &variant.cases {
                    let payload = match &case.ty {
                        Some(ty) => format!("({})", self.type_name(ty)?),
                        None => String::new(),
                    };
                    writeln!(code, "{}{}{payload},", docs(&case.docs), pascal(&case.name))?;
                }
                writeln!(code, "}}}}\n")?;
            }
            TypeDefKind::Enum(cases) => {
                writeln!(code, "crate::variant! {{{write}")?;
                writeln!(
                    code,
                    "{}#[derive({derive})]\npub enum {type_name} {{",
                    docs(&declaration.docs)
                )?;
                for case in &cases.cases {
                    writeln!(code, "{}{},", docs(&case.docs), pascal(&case.name))?;
                }
                writeln!(code, "}}}}\n")?;
            }
            TypeDefKind::Resource => {
                writeln!(code, "{}pub enum {type_name} {{}}\n", docs(&declaration.docs))?;
                writeln!(
                    code,
                    "impl crate::ResourceType for {type_name} {{\nconst INTERFACE: &'static str = {interface:?};\n\
                     const NAME: &'static str = {name:?};\n}}\n"
                )?;
            }
            // `use` and handles: their declarations are elsewhere
            TypeDefKind::Type(_) | TypeDefKind::Handle(_) => {}
            other => bail!("hosts do not support that an interface declares a {}", other.as_str()),
        }
        Ok(())
    }

    /// The functions of a resource: those with a `-resume`, those that create a child, and others.
    fn methods(&self, code: &mut String, interface: &Interface, id: &str, resource: &str) -> Result<()> {
        let prefix = format!("[method]{resource}.");
        let methods: Vec<(&str, &Function)> = interface
            .functions
            .iter()
            .filter_map(|(name, function)| Some((name.strip_prefix(&prefix)?, function)))
            .collect();
        let names: BTreeSet<&str> = methods.iter().map(|(name, _)| *name).collect();
        writeln!(
            code,
            "/// The functions of [`{}`].\npub mod {} {{",
            pascal(resource),
            snake(resource)
        )?;
        writeln!(code, "use super::{} as This;\n", pascal(resource))?;
        for (name, function) in &methods {
            if let Some(start) = name.strip_suffix("-resume") {
                ensure!(names.contains(start), "{resource}.{name} resumes no function");
                ensure!(function.params.len() == 1, "{resource}.{name} must have no arguments");
                let started = methods.iter().find(|(other, _)| *other == start);
                ensure!(
                    started.is_some_and(|(_, started)| started.result == function.result),
                    "{resource}.{name} returns another type than {start}"
                );
                continue;
            }
            let result = function.result.as_ref().context("a method without a result")?;
            let export = format!("{id}#{prefix}{name}");
            let (kind, result, arguments) = match self.child(result)? {
                Some(child) => ("Create", child, format!("{export:?}")),
                None if names.contains(format!("{name}-resume").as_str()) => {
                    let resume = format!("{export}-resume");
                    ("Function", self.type_name(result)?, format!("{export:?}, {resume:?}"))
                }
                None => ("Method", self.type_name(result)?, format!("{export:?}")),
            };
            let constant = constant(name);
            writeln!(
                code,
                "{}pub const {constant}: crate::{kind}<This, {result}> = crate::{kind}::new({arguments});",
                comment(&function.docs)
            )?;
        }
        writeln!(code, "}}\n")?;
        Ok(())
    }

    /// The resource that a function returns, if it creates one.
    fn child(&self, result: &Type) -> Result<Option<String>> {
        let Type::Id(id) = result else {
            return Ok(None);
        };
        match self.resolve.types[self.declaration(*id)].kind {
            TypeDefKind::Handle(Handle::Own(resource)) => self.path(self.declaration(resource)).map(Some),
            _ => Ok(None),
        }
    }

    fn interface(&self, code: &mut String, id: InterfaceId, exported: bool) -> Result<()> {
        let interface = &self.resolve.interfaces[id];
        let name = self.resolve.id_of(id).context("an interface without an id")?;
        let (_, module) = self.module(id)?;
        writeln!(code, "{}pub mod {module} {{", comment(&interface.docs))?;
        writeln!(code, "pub const INTERFACE: &str = {name:?};\n")?;
        for (type_name, id) in &interface.types {
            let resource = matches!(self.resolve.types[*id].kind, TypeDefKind::Resource);
            // The resources of an imported interface are those of the host, which does not call them
            if resource && !exported {
                continue;
            }
            self.declare(code, type_name, *id, &name)?;
            if resource {
                self.methods(code, interface, &name, type_name)?;
            }
        }
        for (function, declaration) in &interface.functions {
            // The functions of the host have no export: the extension imports them from the interface
            if exported && !function.starts_with('[') {
                let export = format!("{name}#{function}");
                writeln!(
                    code,
                    "{}pub const {}: &str = {export:?};",
                    comment(&declaration.docs),
                    constant(function)
                )?;
            }
        }
        writeln!(code, "}}\n")?;
        Ok(())
    }
}

fn comment(docs: &Docs) -> String {
    let lines = docs.contents.iter().flat_map(|contents| contents.trim().lines());
    lines
        .map(|line| format!("/// {line}").trim_end().to_owned() + "\n")
        .collect()
}

/// The interfaces that the world imports and exports, by package.
pub fn generate(resolve: &Resolve, world: WorldId) -> Result<String> {
    let host = Host { resolve };
    let world = &resolve.worlds[world];
    let mut interfaces = Vec::new();
    let imports = world.imports.values().map(|item| (item, false));
    for (item, exported) in imports.chain(world.exports.values().map(|item| (item, true))) {
        if let WorldItem::Interface { id, .. } = item
            && !interfaces.iter().any(|(other, _)| other == id)
        {
            interfaces.push((*id, exported));
        }
    }
    let mut packages: Vec<(String, String)> = Vec::new();
    for (id, exported) in interfaces {
        let (package, _) = host.module(id)?;
        let index = match packages.iter().position(|(name, _)| *name == package) {
            Some(index) => index,
            None => {
                packages.push((package, String::new()));
                packages.len() - 1
            }
        };
        host.interface(&mut packages[index].1, id, exported)?;
    }
    let mut code = String::from("// Generated by //spec/bindgen from spec/*/*.wit\n\n");
    for (package, modules) in packages {
        writeln!(code, "pub mod {package} {{\n{modules}}}\n")?;
    }
    Ok(code)
}
