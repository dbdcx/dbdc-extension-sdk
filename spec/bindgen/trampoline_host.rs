//! The imports of the trampoline, implemented by a host on wasmtime: every function calls the export of the shared
//! module with the same name.
//!
//! The module has the layouts of the Canonical ABI, but its results are in the shared heap, where wasmtime does not read
//! them. This code does, with the offsets of wit-parser. A resource is represented by its address in the heap.

use std::collections::BTreeMap;
use std::fmt::Write;

use anyhow::{Context, Result, bail};
use wit_bindgen_core::wit_parser::{
    Function, Int, InterfaceId, Resolve, SizeAlign, Type, TypeDefKind, TypeId, WorldId, WorldItem,
};

use crate::names::{pascal, snake};
use crate::types::{Side, Types};

struct Host<'a> {
    types: Types<'a>,
    sizes: SizeAlign,
    /// The functions that read values, by name
    reads: BTreeMap<String, String>,
    /// The number of exports of the module that are called
    exports: usize,
}

fn resource(path: String) -> String {
    format!("Resource<{path}>")
}

impl Host<'_> {
    /// Whether a value owns memory in the heap, which the module frees in `cabi_post_…`.
    fn owns_memory(&self, ty: &Type) -> bool {
        match ty {
            Type::String => true,
            Type::Id(id) => match &self.types.resolve.types[self.types.declaration(*id)].kind {
                TypeDefKind::Record(record) => record.fields.iter().any(|field| self.owns_memory(&field.ty)),
                TypeDefKind::Variant(variant) => {
                    let mut payloads = variant.cases.iter().filter_map(|case| case.ty.as_ref());
                    payloads.any(|payload| self.owns_memory(payload))
                }
                TypeDefKind::Option(element) | TypeDefKind::Type(element) => self.owns_memory(element),
                TypeDefKind::List(_) => true,
                _ => false,
            },
            _ => false,
        }
    }

    /// An expression that reads a value of the bytes `m` at an offset.
    fn read(&mut self, ty: &Type, at: &str) -> Result<String> {
        if self.types.owned(ty).is_some() {
            return Ok(format!("Resource::new_own(m.u32({at}))"));
        }
        Ok(match ty {
            Type::Bool => format!("(m.u8({at}) != 0)"),
            Type::U16 => format!("m.u16({at})"),
            Type::U32 => format!("m.u32({at})"),
            Type::U64 => format!("m.u64({at})"),
            Type::String => format!("m.string({at})?"),
            Type::Id(id) => {
                let id = self.types.declaration(*id);
                match self.types.resolve.types[id].kind.clone() {
                    TypeDefKind::Type(target) => self.read(&target, at)?,
                    TypeDefKind::Option(element) => {
                        let payload = self.sizes.payload_offset(Int::U8, [None, Some(&element)]).size_wasm32();
                        let element = self.read(&element, &format!("{at} + {payload}"))?;
                        format!("if m.u8({at}) != 0 {{ Some({element}) }} else {{ None }}")
                    }
                    TypeDefKind::List(element) => {
                        let size = self.sizes.size(&element).size_wasm32();
                        let element = self.read(&element, "at")?;
                        format!("m.list({at}, {size}, |m, at| Ok({element}))?")
                    }
                    TypeDefKind::Record(_) | TypeDefKind::Variant(_) | TypeDefKind::Enum(_) => {
                        format!("{}(m, {at})?", self.read_function(id)?)
                    }
                    other => bail!("the host does not read a {}", other.as_str()),
                }
            }
            other => bail!("the host does not read the type {other:?}"),
        })
    }

    /// The function that reads a record, a variant or an enum.
    fn read_function(&mut self, id: TypeId) -> Result<String> {
        let path = self.types.path(id, Side::Import)?;
        let interface = self.types.interface_name(self.types.owner(id)?)?;
        let name = format!("read_{}_{}", snake(interface), snake(self.types.name(id)?));
        if self.reads.contains_key(&name) {
            return Ok(name);
        }
        self.reads.insert(name.clone(), String::new());
        let mut code = format!("fn {name}(m: &Bytes, at: usize) -> Result<{path}> {{\n");
        match self.types.resolve.types[id].kind.clone() {
            TypeDefKind::Record(record) => {
                let offsets = self.sizes.field_offsets(record.fields.iter().map(|field| &field.ty));
                let offsets: Vec<_> = offsets.iter().map(|(offset, _)| offset.size_wasm32()).collect();
                writeln!(code, "Ok({path} {{")?;
                for (field, offset) in record.fields.iter().zip(offsets) {
                    let value = self.read(&field.ty, &format!("at + {offset}"))?;
                    writeln!(code, "{}: {value},", snake(&field.name))?;
                }
                writeln!(code, "}})")?;
            }
            TypeDefKind::Variant(variant) => {
                let payloads = variant.cases.iter().map(|case| case.ty.as_ref());
                let payload = self.sizes.payload_offset(variant.tag(), payloads).size_wasm32();
                writeln!(code, "Ok(match m.u8(at) {{")?;
                for (index, case) in variant.cases.iter().enumerate() {
                    let value = match &case.ty {
                        Some(ty) => format!("({})", self.read(ty, &format!("at + {payload}"))?),
                        None => String::new(),
                    };
                    writeln!(code, "{index} => {path}::{}{value},", pascal(&case.name))?;
                }
                writeln!(code, "case => bail!(\"{name}: invalid case {{case}}\"),\n}})")?;
            }
            TypeDefKind::Enum(cases) => {
                writeln!(code, "Ok(match m.u8(at) {{")?;
                for (index, case) in cases.cases.iter().enumerate() {
                    writeln!(code, "{index} => {path}::{},", pascal(&case.name))?;
                }
                writeln!(code, "case => bail!(\"{name}: invalid case {{case}}\"),\n}})")?;
            }
            other => bail!("the host does not read a {}", other.as_str()),
        }
        code.push_str("}\n");
        self.reads.insert(name.clone(), code);
        Ok(name)
    }

    /// The core values of an argument.
    fn flatten(&self, ty: &Type, value: &str, values: &mut Vec<String>) -> Result<()> {
        match ty {
            Type::U32 => values.push(format!("i32({value})")),
            Type::U64 => values.push(format!("i64({value})")),
            Type::Bool => values.push(format!("i32(u32::from({value}))")),
            Type::Id(id) => match &self.types.resolve.types[self.types.declaration(*id)].kind {
                TypeDefKind::Record(record) => {
                    for field in &record.fields {
                        self.flatten(&field.ty, &format!("{value}.{}", snake(&field.name)), values)?;
                    }
                }
                TypeDefKind::Option(element @ (Type::U32 | Type::U64)) => {
                    values.push(format!("i32(u32::from({value}.is_some()))"));
                    self.flatten(element, &format!("{value}.unwrap_or(0)"), values)?;
                }
                other => bail!("the host does not pass a {} to the module", other.as_str()),
            },
            other => bail!("the host does not pass the type {other:?} to the module"),
        }
        Ok(())
    }

    /// A call of an export; `length` bytes of its result are read.
    fn call(&mut self, export: &str, arguments: &str, length: usize) -> String {
        let index = self.exports;
        self.exports += 1;
        format!("self.call(Export {{ index: {index}, name: {export:?} }}, &[{arguments}], {length})?")
    }

    /// A constructor or a method: calls the export of the same name.
    fn method(&mut self, code: &mut String, interface: &str, function: &Function, name: &str) -> Result<()> {
        let mut signature = vec!["&mut self".to_owned()];
        let mut arguments = Vec::new();
        let mut params = &function.params[..];
        if function.name.starts_with("[method]") {
            let id = function.kind.resource().context("a method without a resource")?;
            signature.push(format!("this: {}", resource(self.types.path(id, Side::Import)?)));
            arguments.push("i32(this.rep())".to_owned());
            params = &params[1..];
        }
        for param in params {
            let ty = self.types.type_name(&param.ty, Side::Import, &resource)?;
            signature.push(format!("{}: {ty}", snake(&param.name)));
            self.flatten(&param.ty, &snake(&param.name), &mut arguments)?;
        }
        let (signature, arguments) = (signature.join(", "), arguments.join(", "));
        let export = format!("{interface}#{}", function.name);
        let result = function.result.as_ref().context("a function without a result")?;
        let ty = self.types.type_name(result, Side::Import, &resource)?;
        writeln!(code, "fn {name}({signature}) -> Result<{ty}> {{")?;
        if self.types.owned(result).is_some() {
            let call = self.call(&export, &arguments, 0);
            writeln!(code, "Ok(Resource::new_own({call}.address))\n}}\n")?;
            return Ok(());
        }
        let call = self.call(&export, &arguments, self.sizes.size(result).size_wasm32());
        let value = self.read(result, "0")?;
        writeln!(code, "let m = &{call};\nlet value = {value};")?;
        if self.owns_memory(result) {
            let call = self.call(&format!("cabi_post_{export}"), "i32(m.address)", 0);
            writeln!(code, "{call};")?;
        }
        writeln!(code, "Ok(value)\n}}\n")?;
        Ok(())
    }

    /// A function that moves a resource: its address is the representation.
    fn transfer(&mut self, code: &mut String, name: &str, function: &Function) -> Result<()> {
        let ([param], Some(result)) = (&function.params[..], &function.result) else {
            bail!("{name} must have one argument and a result");
        };
        let value = match (self.types.owned(&param.ty), self.types.owned(result)) {
            (Some(_), None) => format!("{}.rep()", snake(&param.name)),
            (None, Some(_)) => format!("Resource::new_own({})", snake(&param.name)),
            _ => bail!("{name} moves no resource"),
        };
        let argument = self.types.type_name(&param.ty, Side::Import, &resource)?;
        let result = self.types.type_name(result, Side::Import, &resource)?;
        let (name, param) = (snake(name), snake(&param.name));
        writeln!(
            code,
            "fn {name}(&mut self, {param}: {argument}) -> Result<{result}> {{\nOk({value})\n}}\n"
        )?;
        Ok(())
    }

    fn interface(&mut self, code: &mut String, id: InterfaceId) -> Result<()> {
        let module = self.types.module(id, Side::Import)?;
        let interface = self.types.resolve.id_of(id).context("an interface without an id")?;
        let functions = &self.types.resolve.interfaces[id].functions;
        let resources: Vec<_> = self.types.resources(id).collect();
        for (name, _) in resources {
            let ty = pascal(name);
            writeln!(code, "impl {module}::Host{ty} for Shared {{")?;
            for function in functions.values() {
                if function.name == format!("[constructor]{name}") {
                    self.method(code, &interface, function, "new")?;
                } else if let Some(method) = function.name.strip_prefix(&format!("[method]{name}.")) {
                    self.method(code, &interface, function, &snake(method))?;
                }
            }
            let call = self.call(&format!("{interface}#[dtor]{name}"), "i32(resource.rep())", 0);
            writeln!(
                code,
                "fn drop(&mut self, resource: Resource<{module}::{ty}>) -> Result<()> {{\n{call};\nOk(())\n}}\n}}\n"
            )?;
        }
        writeln!(code, "impl {module}::Host for Shared {{")?;
        for (name, function) in functions.iter().filter(|(name, _)| !name.starts_with('[')) {
            self.transfer(code, name, function)?;
        }
        writeln!(code, "}}\n")?;
        Ok(())
    }
}

pub fn generate(resolve: &Resolve, world: WorldId) -> Result<String> {
    let mut sizes = SizeAlign::default();
    sizes.fill(resolve, world)?;
    let mut host = Host {
        types: Types::new(resolve, world)?,
        sizes,
        reads: BTreeMap::new(),
        exports: 0,
    };
    let mut code = String::from(
        "// Generated by //spec/bindgen from spec/*/*.wit\n\n\
         use wasmtime::component::Resource;\nuse wasmtime::{Result, bail};\n\n\
         use super::{Bytes, Export, Shared, bindings, i32, i64};\n\n",
    );
    for item in resolve.worlds[world].imports.values() {
        match item {
            WorldItem::Interface { id, .. } if host.types.interfaces.contains(id) => {}
            // It only has types
            WorldItem::Interface { id, .. } if resolve.interfaces[*id].functions.is_empty() => {
                writeln!(
                    code,
                    "impl {}::Host for Shared {{}}\n",
                    host.types.module(*id, Side::Import)?
                )?;
            }
            _ => bail!("the trampoline imports something that it does not export"),
        }
    }
    for id in host.types.interfaces.clone() {
        host.interface(&mut code, id)?;
    }
    for read in host.reads.values() {
        writeln!(code, "{read}")?;
    }
    writeln!(
        code,
        "/// The number of exports.\npub const EXPORTS: usize = {};",
        host.exports
    )?;
    Ok(code)
}
