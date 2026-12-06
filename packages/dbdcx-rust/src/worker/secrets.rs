//! Reading secrets (worker contract, Secrets): only for uses that the host cannot apply to an HTTP request itself.

use super::abi::Error;

/// The import of `dbdcx:worker/secrets`: its status and the length of the value.
#[cfg(target_arch = "wasm32")]
#[allow(unsafe_code, reason = "the host gets addresses")]
fn read_into(binding: u32, field: &str, url: &str, value: &mut [u8]) -> (i32, usize) {
    #[link(wasm_import_module = "dbdcx:worker/secrets")]
    unsafe extern "C" {
        #[allow(clippy::too_many_arguments)]
        fn read(
            binding: u32,
            field: *const u8,
            field_len: usize,
            url: *const u8,
            url_len: usize,
            value_out: *mut u8,
            capacity: usize,
            value_len_out: &mut u32,
        ) -> i32;
    }
    let mut length = 0;
    // SAFETY: the host reads the field and the URL and writes at most `value.len()` bytes, all during the call
    let status = unsafe {
        read(
            binding,
            field.as_ptr(),
            field.len(),
            url.as_ptr(),
            url.len(),
            value.as_mut_ptr(),
            value.len(),
            &mut length,
        )
    };
    (status, length as usize)
}

/// Native builds (unit tests, lints) have no host: no secret can be read.
#[cfg(not(target_arch = "wasm32"))]
fn read_into(_: u32, _: &str, _: &str, _: &mut [u8]) -> (i32, usize) {
    (-1, 0)
}

/// A field of the secret that a binding refers to for requests to `url`.
pub(crate) fn read(binding: u32, field: &str, url: &str) -> Result<String, Error> {
    let mut value = vec![0u8; 4096];
    loop {
        match read_into(binding, field, url, &mut value) {
            (0, length) => {
                value.truncate(length);
                return String::from_utf8(value)
                    .map_err(|_| Error::new(format!("the secret field {field} is no text")));
            }
            (1, length) if length > value.len() => value.resize(length, 0),
            _ => {
                return Err(Error::new(format!(
                    "the field {field} of the secret for {url} cannot be read"
                )));
            }
        }
    }
}
