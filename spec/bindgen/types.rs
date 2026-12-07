//! The types of the trampoline, which imports and exports the same interfaces.

use anyhow::{Context, Result, bail};
use wit_bindgen_core::wit_parser::{
    Handle, InterfaceId, Resolve, Type, TypeDefKind, TypeId, TypeOwner, WorldId, WorldItem,
};

use crate::names::{pascal, snake};

/// The side of the trampoline on which a type or a function is.
#[derive(Clone, Copy)]
pub enum Side {
    Import,
    Export,
}

pub struct Types<'a> {
    pub resolve: &'a Resolve,
    /// The interfaces that the trampoline exports. It imports them too
    pub interfaces: Vec<InterfaceId>,
}

impl<'a> Types<'a> {
    pub fn new(resolve: &'a Resolve, world: WorldId) -> Result<Self> {
        let interfaces = resolve.worlds[world].exports.iter().map(|(key, item)| match item {
            WorldItem::Interface { id, .. } if resolve.worlds[world].imports.contains_key(key) => Ok(*id),
            _ => bail!("the trampoline exports something that it does not import"),
        });
        Ok(Self {
            resolve,
            interfaces: interfaces.collect::<Result<_>>()?,
        })
    }

    /// The type that an alias refers to.
    pub fn declaration(&self, id: TypeId) -> TypeId {
        match self.resolve.types[id].kind {
            TypeDefKind::Type(Type::Id(target)) => self.declaration(target),
            _ => id,
        }
    }

    pub fn owner(&self, id: TypeId) -> Result<InterfaceId> {
        match self.resolve.types[id].owner {
            TypeOwner::Interface(owner) => Ok(owner),
            _ => bail!("a type belongs to no interface"),
        }
    }

    pub fn name(&self, id: TypeId) -> Result<&'a str> {
        self.resolve.types[id].name.as_deref().context("a type without a name")
    }

    pub fn interface_name(&self, id: InterfaceId) -> Result<&'a str> {
        let name = self.resolve.interfaces[id].name.as_deref();
        name.context("an interface without a name")
    }

    /// The module of an interface in the bindings.
    pub fn module(&self, id: InterfaceId, side: Side) -> Result<String> {
        let package = self.resolve.interfaces[id]
            .package
            .context("an interface without a package")?;
        let package = &self.resolve.packages[package].name;
        let root = match side {
            Side::Export if self.interfaces.contains(&id) => "exports::",
            _ => "",
        };
        Ok(format!(
            "bindings::{root}{}::{}::{}",
            snake(&package.namespace),
            snake(&package.name),
            snake(self.interface_name(id)?)
        ))
    }

    pub fn path(&self, id: TypeId, side: Side) -> Result<String> {
        Ok(format!(
            "{}::{}",
            self.module(self.owner(id)?, side)?,
            pascal(self.name(id)?)
        ))
    }

    /// The resource that a type owns.
    pub fn owned(&self, ty: &Type) -> Option<TypeId> {
        let Type::Id(id) = ty else { return None };
        match self.resolve.types[self.declaration(*id)].kind {
            TypeDefKind::Handle(Handle::Own(resource)) => Some(self.declaration(resource)),
            _ => None,
        }
    }

    /// The resources of an interface, by name.
    pub fn resources(&self, id: InterfaceId) -> impl Iterator<Item = (&'a str, TypeId)> {
        let types = self.resolve.interfaces[id].types.iter();
        let resource = |id: TypeId| matches!(self.resolve.types[id].kind, TypeDefKind::Resource);
        types.filter_map(move |(name, id)| resource(*id).then_some((name.as_str(), *id)))
    }

    /// A type in a signature. `own` names the type that owns a resource.
    pub fn type_name(&self, ty: &Type, side: Side, own: &dyn Fn(String) -> String) -> Result<String> {
        if let Some(resource) = self.owned(ty) {
            return Ok(own(self.path(resource, side)?));
        }
        Ok(match ty {
            Type::Bool => "bool".into(),
            Type::U32 => "u32".into(),
            Type::U64 => "u64".into(),
            Type::Id(id) => {
                let id = self.declaration(*id);
                match &self.resolve.types[id].kind {
                    TypeDefKind::Record(_) | TypeDefKind::Variant(_) | TypeDefKind::Enum(_) => self.path(id, side)?,
                    TypeDefKind::Option(element) => format!("Option<{}>", self.type_name(element, side, own)?),
                    other => bail!("the trampoline does not support a {} here", other.as_str()),
                }
            }
            other => bail!("the trampoline does not support the type {other:?} here"),
        })
    }
}
