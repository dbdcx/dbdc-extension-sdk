//! A private Playwright session for each loaded component. Calls use separate SQL connections.

use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdout, Command, Stdio};
use std::sync::Mutex;

use super::{ServerConfig, runfile};
use crate::{Error, Result};

pub(super) struct Client(Mutex<Worker>);

struct Worker {
    child: Child,
    replies: BufReader<ChildStdout>,
}

impl Drop for Worker {
    fn drop(&mut self) {
        // EOF asks the runner to terminate its engine and release all worker threads.
        drop(self.child.stdin.take());
        let _ = self.child.wait();
    }
}

impl Client {
    pub fn load(path: Option<PathBuf>, directory: &Path) -> Result<(PathBuf, Self)> {
        let entry = match path.or_else(|| std::env::var_os("HYPER_WASM_PATH").map(PathBuf::from)) {
            Some(package) => package.join("dist/raw.browser.js"),
            None => runfile(env!("DBDCX_HYPER_WASM"))?,
        };
        let entry = entry
            .canonicalize()
            .map_err(|error| Error::new(format!("hyperdb-wasm {}: {error}", entry.display())))?;
        let package = entry
            .parent()
            .and_then(Path::parent)
            .ok_or_else(|| Error::new("expected a hyperdb-wasm package directory"))?
            .to_owned();
        // A named Bazel case fixes the browser. Multi-browser test binaries choose at load time.
        let runner = if let Some(runner) = option_env!("DBDCX_PLAYWRIGHT") {
            runner
        } else {
            let name = std::env::var("DBDCX_BROWSER").unwrap_or_else(|_| "chromium".to_owned());
            match name.as_str() {
                "chromium" | "chrome" => option_env!("DBDCX_PLAYWRIGHT_CHROMIUM"),
                "firefox" => option_env!("DBDCX_PLAYWRIGHT_FIREFOX"),
                "webkit" => option_env!("DBDCX_PLAYWRIGHT_WEBKIT"),
                _ => None,
            }
            .ok_or_else(|| {
                Error::new(format!(
                    "unknown DBDCX_BROWSER {name:?}, expected chromium, firefox or webkit"
                ))
            })?
        };
        // The js_binary launcher discovers its dependencies from its path under *.runfiles.
        // On bazel run, resolving the manifest entry instead would bypass that symlink.
        let executable = if std::env::var_os("RUNFILES_MANIFEST_FILE").is_some_and(|value| !value.is_empty()) {
            runfile(runner)?
        } else {
            runfiles::find_runfiles_dir().map_err(Error::other)?.join(runner)
        };
        let mut child = Command::new(executable)
            // We invoke js_binary from the caller's working directory, outside a Bazel build action.
            .env("BAZEL_BINDIR", ".")
            .arg(entry)
            .arg(directory)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .map_err(|error| Error::new(format!("starting Playwright for hyperdb-wasm: {error}")))?;
        let replies = BufReader::new(child.stdout.take().unwrap());
        Ok((package, Self(Mutex::new(Worker { child, replies }))))
    }

    pub fn execute(&self, directory: &Path, config: ServerConfig, create: &str, query: &str) -> Result<Vec<u8>> {
        let request = serde_json::json!({
            "directory": directory,
            "create": create,
            "select": query,
            "settings": {
                "global.experimental_udf_creation": true,
                "global.hard_concurrent_query_thread_limit": config.parallelism,
                "global.soft_concurrent_query_thread_limit": config.parallelism,
                "global.http_location_allow_http": !config.http_hosts.is_empty(),
                "global.http_location_allowlist": config.http_hosts,
            },
        });
        let mut worker = self.0.lock().map_err(Error::other)?;
        writeln!(worker.child.stdin.as_mut().unwrap(), "{request}").map_err(Error::other)?;
        let mut header = String::new();
        if worker.replies.read_line(&mut header).map_err(Error::other)? == 0 {
            return Err(Error::new("Hyper Wasm browser exited without a response"));
        }
        // Keep Arrow IPC binary so a large result never passes through JSON.
        let response: serde_json::Value = serde_json::from_str(&header).map_err(Error::other)?;
        if let Some(message) = response.as_str() {
            return Err(Error::new(message));
        }
        let length = response
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(|| Error::new("invalid Arrow length from the browser"))?;
        let mut bytes = vec![0; length];
        worker.replies.read_exact(&mut bytes).map_err(Error::other)?;
        Ok(bytes)
    }
}
