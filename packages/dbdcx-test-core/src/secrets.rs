//! The host side of `dbdcx:runtime/secrets`: the secrets that a test created, all of them readable.

use std::collections::HashMap;

use crate::canonical::{Lower, align_to, lift_string};
use crate::{Heap, Result};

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

    /// `read(binding, field, url, into) -> value`; the result goes to `result`. The URL has its case first.
    pub fn read(
        &self,
        heap: &dyn Heap,
        binding: u32,
        field: (u32, u32),
        url: (u32, u32, u32),
        into: (u32, u32),
        result: u32,
    ) -> Result<()> {
        let field = lift_string(heap, field.0, field.1)?;
        let url = match url {
            (0, ..) => String::new(),
            (_, address, length) => lift_string(heap, address, length)?,
        };
        let secret = self.0.get(&binding).filter(|secret| url.starts_with(&secret.scope));
        let (case, length) = match secret.map(|secret| secret.fields.get(&field)) {
            None => (Case::NoSecret, 0),
            Some(None) => (Case::UnknownField, 0),
            Some(Some(value)) if value.len() > into.1 as usize => (Case::TooSmall, value.len() as u32),
            Some(Some(value)) => {
                heap.write(into.0, value.as_bytes())?;
                (Case::Read, value.len() as u32)
            }
        };
        length.lower(heap, result + align_to(1, 4))?;
        (case as u8).lower(heap, result)
    }
}

/// The cases of `value` that the test hosts return; the first two have a length.
enum Case {
    Read = 0,
    TooSmall = 1,
    NoSecret = 2,
    UnknownField = 4,
}
