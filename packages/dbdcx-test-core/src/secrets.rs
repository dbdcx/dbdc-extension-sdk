//! The host side of `dbdcx:worker/secrets`: the secrets that a test created, all of them readable.

use std::collections::HashMap;

use crate::Heap;

struct Secret {
    /// The URL prefix that the secret is for
    scope: String,
    fields: HashMap<String, String>,
}

/// The secrets of a worker by their binding.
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

    /// `read(binding, field, url, value_out, capacity, value_len_out)`: 0 success, 1 `capacity` is too small, -1 failure.
    #[allow(clippy::too_many_arguments)]
    pub fn read(
        &self,
        heap: &dyn Heap,
        binding: u32,
        field: (u32, u32),
        url: (u32, u32),
        value_out: u32,
        capacity: u32,
        value_len_out: u32,
    ) -> i32 {
        let read = |(pointer, length): (u32, u32)| String::from_utf8(heap.read(pointer, length).ok()?).ok();
        let value = (|| {
            let (field, url) = (read(field)?, read(url)?);
            let secret = self.0.get(&binding)?;
            url.starts_with(&secret.scope).then_some(())?;
            secret.fields.get(&field)
        })();
        let Some(value) = value else {
            return -1;
        };
        if heap.write_u32(value_len_out, value.len() as u32).is_err() {
            return -1;
        }
        if value.len() > capacity as usize {
            return 1;
        }
        if heap.write(value_out, value.as_bytes()).is_ok() {
            0
        } else {
            -1
        }
    }
}
