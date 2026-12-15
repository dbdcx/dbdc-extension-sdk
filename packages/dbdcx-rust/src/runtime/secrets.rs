//! Reading secrets (runtime contract, Secrets): only for uses that the host cannot apply to an HTTP request itself.

use super::Error;
use crate::bindings::dbdcx::runtime::secrets::{self, Value};

/// A field of the secret that a binding refers to for requests to `url`.
pub(crate) fn read(binding: u32, field: &str, url: &str) -> Result<String, Error> {
    match secrets::read(binding, field, Some(url)) {
        Value::Read(value) => Ok(value),
        Value::NoSecret | Value::NotReadable | Value::UnknownField => Err(Error::new(format!(
            "the field {field} of the secret for {url} cannot be read"
        ))),
    }
}
