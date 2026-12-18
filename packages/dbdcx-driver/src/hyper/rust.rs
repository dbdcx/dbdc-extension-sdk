//! Rust and CLI transport. A fresh connection scopes the SQL registration to one call.

use std::path::{Path, PathBuf};
use std::sync::Mutex;

use hyperdb_api::{Connection, CreateMode, HyperProcess, Parameters, TransportMode};
use tempfile::TempDir;

use super::ServerConfig;
use crate::{Error, Result};

pub(super) struct Client {
    hyperd: PathBuf,
    log_dir: PathBuf,
    bundled: bool,
    server: Mutex<Option<(ServerConfig, HyperProcess)>>,
}

impl Client {
    pub fn start(hyperd: &Path, log_dir: &Path, bundled: bool) -> Result<Self> {
        Ok(Self {
            hyperd: hyperd.to_owned(),
            log_dir: log_dir.to_owned(),
            bundled,
            server: Mutex::new(None),
        })
    }

    pub fn execute(&self, dir: &TempDir, config: ServerConfig, create: &str, query: &str) -> Result<Vec<u8>> {
        let mut server = self.server.lock().map_err(Error::other)?;
        let process = if let Some((current, process)) = &*server
            && *current == config
        {
            process
        } else {
            // Release the previous process's socket before reusing its private directory.
            server.take();
            let mut params = Parameters::new();
            // Keep HAPI defaults for its own server. Newer builds have removed the skip_license option.
            if !self.bundled {
                params
                    .set("no_default_parameters", "")
                    .set("init_user", "tableau_internal_user")
                    .set("no_password", "true");
            }
            if !config.http_hosts.is_empty() {
                params.set(
                    "http_location_allowlist",
                    serde_json::to_string(&config.http_hosts).map_err(Error::other)?,
                );
            }
            params
                .set_transport_mode(TransportMode::Ipc)
                .set_domain_socket_directory(&self.log_dir)
                .set("log_dir", self.log_dir.to_string_lossy())
                .set("hard_concurrent_query_thread_limit", config.parallelism.to_string())
                .set("soft_concurrent_query_thread_limit", config.parallelism.to_string());
            let process = HyperProcess::new(Some(&self.hyperd), Some(&params))
                .map_err(|error| Error::new(format!("starting {}: {error}", self.hyperd.display())))?;
            &server.insert((config, process)).1
        };
        // Connecting through the process preserves its structured Unix socket endpoint.
        let connection =
            Connection::new(process, dir.path().join("call.hyper"), CreateMode::Create).map_err(Error::other)?;
        connection
            .execute_command("SET global.experimental_udf_creation = 1")
            .and_then(|_| connection.execute_command(create))
            .map_err(|error| {
                Error::new(format!(
                    "registering a Wasm UDF with {}: {error}. Set HYPERD_PATH to a Wasm-enabled hyperd",
                    self.hyperd.display()
                ))
            })?;
        connection
            .execute_query_to_arrow(query)
            .map(|bytes| bytes.to_vec())
            .map_err(Error::other)
    }
}
