//! The host side of `dbdcx:runtime/secrets`: the secrets that a test created, all of them readable.

use std::collections::HashMap;

use crate::types::SecretValue;

struct Secret {
    /// The URL prefix that the secret is for
    scope: String,
    fields: HashMap<String, String>,
}

/// The secrets of a runtime by their binding.
#[derive(Default)]
pub struct SecretTable(HashMap<u32, Secret>);

impl SecretTable {
    /// Binds a secret with these fields, for URLs that start with `scope`.
    pub fn bind(&mut self, binding: u32, scope: &str, fields: &[(&str, &str)]) {
        let fields = fields.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned()));
        let secret = Secret {
            scope: scope.to_owned(),
            fields: fields.collect(),
        };
        self.0.insert(binding, secret);
    }

    /// `read(binding, field, url) -> value`
    pub fn read(&self, binding: u32, field: &str, url: Option<&str>) -> SecretValue {
        let url = url.unwrap_or_default();
        let secret = self.0.get(&binding).filter(|secret| url.starts_with(&secret.scope));
        match secret.map(|secret| secret.fields.get(field)) {
            None => SecretValue::NoSecret,
            Some(None) => SecretValue::UnknownField,
            Some(Some(value)) => SecretValue::Read(value.clone()),
        }
    }
}
