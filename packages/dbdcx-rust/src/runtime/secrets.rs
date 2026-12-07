//! Reading secrets (runtime contract, Secrets): only for uses that the host cannot apply to an HTTP request itself.

use super::{Error, task};
use crate::bindings::dbdcx::runtime::secrets::{self, Value};

/// A field of the secret that a binding refers to for requests to `url`.
pub(crate) fn read(binding: u32, field: &str, url: &str) -> Result<String, Error> {
    let mut value = vec![0u8; 4096];
    loop {
        match secrets::read(binding, field, Some(url), task::buffer_mut(&mut value)?) {
            Value::Read(length) => {
                value.truncate(length as usize);
                return String::from_utf8(value)
                    .map_err(|_| Error::new(format!("the secret field {field} is no text")));
            }
            Value::TooSmall(length) if length as usize > value.len() => value.resize(length as usize, 0),
            Value::TooSmall(_) | Value::NoSecret | Value::NotReadable | Value::UnknownField => {
                return Err(Error::new(format!(
                    "the field {field} of the secret for {url} cannot be read"
                )));
            }
        }
    }
}
