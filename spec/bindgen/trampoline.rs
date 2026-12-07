//! The trampoline: exports every function by calling the import of the same name.
//!
//! An exported resource holds the imported one. The bindings have types of their own for the imports and the exports of an
//! interface, so results are converted.

use std::collections::BTreeMap;
use std::fmt::Write;

use anyhow::{Result, bail, ensure};
use wit_bindgen_core::wit_parser::{Function, InterfaceId, Resolve, Type, TypeDefKind, TypeId, WorldId};

use crate::names::{pascal, snake};
use crate::types::{Side, Types};

struct Trampoline<'a> {
    types: Types<'a>,
    /// The functions that convert results, by name
    conversions: BTreeMap<String, String>,
}

impl Trampoline<'_> {
    /// The type that implements a resource.
    fn implementation(&self, resource: TypeId) -> Result<String> {
        let interface = self.types.interface_name(self.types.owner(resource)?)?;
        Ok(pascal(interface) + &pascal(self.types.name(resource)?))
    }

    /// An exported value from an imported one.
    fn export(&mut self, ty: &Type, value: &str) -> Result<String> {
        if let Some(resource) = self.types.owned(ty) {
            let path = self.types.path(resource, Side::Export)?;
            return Ok(format!("{path}::new({}({value}))", self.implementation(resource)?));
        }
        let Type::Id(id) = ty else { return Ok(value.into()) };
        let id = self.types.declaration(*id);
        Ok(match self.types.resolve.types[id].kind.clone() {
            TypeDefKind::Option(element) => match self.export(&element, "value")?.as_str() {
                "value" => value.into(),
                element => format!("{value}.map(|value| {element})"),
            },
            TypeDefKind::List(element) => match self.export(&element, "value")?.as_str() {
                "value" => value.into(),
                element => format!("{value}.into_iter().map(|value| {element}).collect()"),
            },
            // Interfaces that only have types are the same on both sides
            _ if !self.types.interfaces.contains(&self.types.owner(id)?) => value.into(),
            _ => format!("{}({value})", self.conversion(id)?),
        })
    }

    /// The function that converts a record, a variant or an enum.
    fn conversion(&mut self, id: TypeId) -> Result<String> {
        let interface = self.types.interface_name(self.types.owner(id)?)?;
        let name = format!("export_{}_{}", snake(interface), snake(self.types.name(id)?));
        if self.conversions.contains_key(&name) {
            return Ok(name);
        }
        self.conversions.insert(name.clone(), String::new());
        let (from, to) = (self.types.path(id, Side::Import)?, self.types.path(id, Side::Export)?);
        let mut code = format!("fn {name}(value: {from}) -> {to} {{\n");
        match self.types.resolve.types[id].kind.clone() {
            TypeDefKind::Record(record) => {
                writeln!(code, "{to} {{")?;
                for field in &record.fields {
                    let field_name = snake(&field.name);
                    let value = self.export(&field.ty, &format!("value.{field_name}"))?;
                    writeln!(code, "{field_name}: {value},")?;
                }
                writeln!(code, "}}")?;
            }
            TypeDefKind::Variant(variant) => {
                writeln!(code, "match value {{")?;
                for case in &variant.cases {
                    let case_name = pascal(&case.name);
                    match &case.ty {
                        Some(ty) => {
                            let value = self.export(ty, "value")?;
                            writeln!(code, "{from}::{case_name}(value) => {to}::{case_name}({value}),")?;
                        }
                        None => writeln!(code, "{from}::{case_name} => {to}::{case_name},")?,
                    }
                }
                writeln!(code, "}}")?;
            }
            TypeDefKind::Enum(cases) => {
                writeln!(code, "match value {{")?;
                for case in &cases.cases {
                    let case = pascal(&case.name);
                    writeln!(code, "{from}::{case} => {to}::{case},")?;
                }
                writeln!(code, "}}")?;
            }
            other => bail!("the trampoline does not support a {} here", other.as_str()),
        }
        code.push_str("}\n");
        self.conversions.insert(name.clone(), code);
        Ok(name)
    }

    /// An imported argument from an exported one.
    fn import(&mut self, ty: &Type, value: &str) -> Result<String> {
        if let Some(resource) = self.types.owned(ty) {
            return Ok(format!("{value}.into_inner::<{}>().0", self.implementation(resource)?));
        }
        ensure!(
            self.export(ty, value)? == value,
            "the trampoline does not convert the argument {value}"
        );
        Ok(value.into())
    }

    /// Writes a function that passes its call on to `target`.
    fn function(&mut self, code: &mut String, name: &str, function: &Function, target: &str) -> Result<()> {
        let method = function.name.starts_with("[method]");
        let mut signature = if method { vec!["&self".to_owned()] } else { vec![] };
        let mut arguments = Vec::new();
        for param in function.params.iter().skip(usize::from(method)) {
            let param_name = snake(&param.name);
            let ty = self.types.type_name(&param.ty, Side::Export, &|path| path)?;
            arguments.push(self.import(&param.ty, &param_name)?);
            signature.push(format!("{param_name}: {ty}"));
        }
        let (signature, call) = (signature.join(", "), format!("{target}({})", arguments.join(", ")));
        if function.name.starts_with("[constructor]") {
            writeln!(code, "fn {name}({signature}) -> Self {{\nSelf({call})\n}}\n")?;
        } else if let Some(result) = &function.result {
            let ty = self.types.type_name(result, Side::Export, &|path| path)?;
            let value = self.export(result, &call)?;
            writeln!(code, "fn {name}({signature}) -> {ty} {{\n{value}\n}}\n")?;
        } else {
            writeln!(code, "fn {name}({signature}) {{\n{call}\n}}\n")?;
        }
        Ok(())
    }

    fn interface(&mut self, code: &mut String, id: InterfaceId) -> Result<()> {
        let (import, export) = (
            self.types.module(id, Side::Import)?,
            self.types.module(id, Side::Export)?,
        );
        let functions = &self.types.resolve.interfaces[id].functions;
        let resources: Vec<_> = self.types.resources(id).collect();
        let mut guest = String::new();
        for (name, resource) in resources {
            let (ty, implementation) = (pascal(name), self.implementation(resource)?);
            writeln!(guest, "type {ty} = {implementation};")?;
            writeln!(code, "pub struct {implementation}({import}::{ty});\n")?;
            writeln!(code, "impl {export}::Guest{ty} for {implementation} {{")?;
            for function in functions.values() {
                if function.name == format!("[constructor]{name}") {
                    self.function(code, "new", function, &format!("{import}::{ty}::new"))?;
                } else if let Some(method) = function.name.strip_prefix(&format!("[method]{name}.")) {
                    let method = snake(method);
                    self.function(code, &method, function, &format!("self.0.{method}"))?;
                }
            }
            writeln!(code, "}}\n")?;
        }
        for (name, function) in functions.iter().filter(|(name, _)| !name.starts_with('[')) {
            let name = snake(name);
            self.function(&mut guest, &name, function, &format!("{import}::{name}"))?;
        }
        writeln!(code, "impl {export}::Guest for Trampoline {{\n{guest}}}\n")?;
        Ok(())
    }
}

pub fn generate(resolve: &Resolve, world: WorldId) -> Result<String> {
    let mut trampoline = Trampoline {
        types: Types::new(resolve, world)?,
        conversions: BTreeMap::new(),
    };
    let mut code =
        String::from("// Generated by //spec/bindgen from spec/*/*.wit\n\nuse crate::{Trampoline, bindings};\n\n");
    for id in trampoline.types.interfaces.clone() {
        trampoline.interface(&mut code, id)?;
    }
    for conversion in trampoline.conversions.values() {
        writeln!(code, "{conversion}")?;
    }
    Ok(code)
}
