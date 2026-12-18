//! The C++ binding uses the C++ Hyper API. COPY preserves the SQL result as Arrow IPC.

use std::ffi::{CStr, CString, c_char, c_void};
use std::path::Path;

use tempfile::TempDir;

use super::ServerConfig;
use crate::{Error, Result};

unsafe extern "C" {
    fn dbdcx_hyper_execute(
        directory: *const c_char,
        bundled: bool,
        logs: *const c_char,
        parallelism: usize,
        http_hosts: *const c_char,
        create: *const c_char,
        copy: *const c_char,
        error: *mut c_void,
        report: extern "C" fn(*mut c_void, *const c_char),
    );
}

extern "C" fn report(context: *mut c_void, message: *const c_char) {
    // Both the caller's error slot and the exception's message live until this callback returns.
    unsafe {
        *context.cast::<String>() = CStr::from_ptr(message).to_string_lossy().into_owned();
    }
}

pub(super) struct Client {
    directory: CString,
    bundled: bool,
}

impl Client {
    pub fn start(hyperd: &Path, dir: &Path, bundled: bool) -> Result<Self> {
        // HyperProcess accepts a directory and always appends "hyperd".
        let directory = if hyperd.file_name().is_some_and(|name| name == "hyperd") {
            hyperd.parent().unwrap()
        } else {
            std::os::unix::fs::symlink(hyperd, dir.join("hyperd")).map_err(Error::other)?;
            dir
        };
        let directory = CString::new(directory.as_os_str().as_encoded_bytes()).map_err(Error::other)?;
        Ok(Self { directory, bundled })
    }

    pub fn execute(&self, dir: &TempDir, config: ServerConfig, create: &str, query: &str) -> Result<Vec<u8>> {
        let path = dir.path().join("result.arrow");
        let copy = format!("COPY ({query}) TO {} (FORMAT arrowstream)", super::path_literal(&path)?);
        let logs = CString::new(dir.path().as_os_str().as_encoded_bytes()).map_err(Error::other)?;
        let http_hosts =
            CString::new(serde_json::to_vec(&config.http_hosts).map_err(Error::other)?).map_err(Error::other)?;
        let create = CString::new(create).map_err(Error::other)?;
        let copy = CString::new(copy).map_err(Error::other)?;
        let mut error = String::new();
        // All strings stay alive until the synchronous C++ call and any error callback return.
        unsafe {
            dbdcx_hyper_execute(
                self.directory.as_ptr(),
                self.bundled,
                logs.as_ptr(),
                config.parallelism,
                http_hosts.as_ptr(),
                create.as_ptr(),
                copy.as_ptr(),
                (&raw mut error).cast(),
                report,
            );
        }
        if !error.is_empty() {
            return Err(Error::new(error));
        }
        std::fs::read(path).map_err(Error::other)
    }
}
