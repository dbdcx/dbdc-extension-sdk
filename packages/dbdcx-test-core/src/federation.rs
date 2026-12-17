//! Target comparison and a fixed join shared by the native and browser test hosts.

use std::collections::BTreeSet;

use arrow_schema::{DataType, Field, Schema};

use crate::functions::{Description, QualifiedName, Value, federation_metadata};
use crate::{Error, Result};

/// The fixture signatures. Only the host needs parameter names to resolve target_properties.
pub const REMOTE_PARAMETERS: &[&str] = &["sql", "connection_url", "prefix", "token", "schema"];
pub const PUBLIC_PARAMETERS: &[&str] = &["sql", "schema"];

/// The host binds a full row in declaration order, including omitted optional parameters.
#[derive(Clone)]
pub struct Source<'a> {
    pub extension: &'a str,
    pub access: &'a str,
    pub function: &'a str,
    pub parameters: &'a [&'a str],
    pub arguments: Vec<Value<'a>>,
    pub table: Option<QualifiedName>,
}

/// Only the selected, typed arguments participate. Never print their values in diagnostics.
#[derive(PartialEq, Eq)]
pub struct Target<'a> {
    extension: &'a str,
    access: &'a str,
    function: &'a str,
    dialect: &'a str,
    arguments: Vec<(&'a str, Value<'a>)>,
}

impl<'a> Source<'a> {
    pub fn request(&self) -> Result<Vec<u8>> {
        federation_metadata(self.function, &self.arguments, self.table.as_ref(), None)
    }

    pub fn target(&self, description: &'a Description) -> Result<Target<'a>> {
        let dialect = description
            .dialect
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| Error::new("missing federation dialect"))?;
        if self.table.is_some() != description.qualified_name.is_some()
            || description
                .qualified_name
                .as_ref()
                .is_some_and(|name| name.table.is_empty())
        {
            return Err(Error::new("unexpected or missing resolved table name"));
        }
        let Some((Value::Text(sql), driver)) = self.arguments.split_first() else {
            return Err(Error::new("missing SQL parameter"));
        };
        if sql.is_none() != self.table.is_some()
            || !description.inputs.is_empty()
            || self.parameters.len() != self.arguments.len()
        {
            return Err(Error::new("invalid federation call"));
        }
        if driver.contains(&Value::UnavailableText) {
            return Err(Error::new("unavailable driver argument"));
        }
        let names = &self.parameters[1..];
        let mut selected = BTreeSet::new();
        if let Some(properties) = &description.target_properties {
            for name in properties {
                if !names.contains(&name.as_str()) || !selected.insert(name.as_str()) {
                    return Err(Error::new("invalid target property"));
                }
            }
        }
        let arguments = names
            .iter()
            .copied()
            .zip(driver.iter().copied())
            .filter(|(name, _)| description.target_properties.is_none() || selected.contains(name))
            .collect();
        Ok(Target {
            extension: self.extension,
            access: self.access,
            function: self.function,
            dialect,
            arguments,
        })
    }

    /// Build new executor metadata. Keep slot positions, never the source values, name or plan data.
    pub fn execution(&self, description: &'a Description, sql: &str, columns: &[&str]) -> Result<Vec<u8>> {
        let target = self.target(description)?;
        if target.dialect != "postgresql_15" {
            return Err(Error::new("unsupported federation dialect"));
        }
        let mut arguments = vec![Value::Text(Some(sql))];
        for (&name, &value) in self.parameters[1..].iter().zip(&self.arguments[1..]) {
            arguments.push(if target.arguments.iter().any(|(key, _)| *key == name) {
                value
            } else {
                value.null()
            });
        }
        let fields: Vec<_> = columns
            .iter()
            .map(|name| Field::new(*name, DataType::Utf8, false))
            .collect();
        federation_metadata(self.function, &arguments, None, Some(&Schema::new(fields)))
    }
}

/// The one join this host knows how to render. Reject any other source pair.
pub const JOIN: &str = r#"SELECT o.text AS order_text, c.text AS customer_text FROM "sales"."v_customers" c JOIN "inventory"."v_orders" o ON c.text = o.text"#;

pub fn join(left: (&Source<'_>, &Description), right: (&Source<'_>, &Description)) -> Result<Option<Vec<u8>>> {
    if left.0.target(left.1)? != right.0.target(right.1)? {
        return Ok(None);
    }
    let matches = |description: &Description, schema: &str, table: &str| {
        description.qualified_name.as_ref().is_some_and(|name| {
            name.database.is_none() && name.schema.as_deref() == Some(schema) && name.table == table
        }) && description.columns == ["text"]
    };
    if !matches(left.1, "sales", "v_customers") || !matches(right.1, "inventory", "v_orders") {
        return Ok(None);
    }
    left.0
        .execution(left.1, JOIN, &["order_text", "customer_text"])
        .map(Some)
}
