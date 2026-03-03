//! IPC client for communicating with the Airlock daemon.
//!
//! This is a copy of the Tauri app's IPC client, adapted for use in
//! the airlock-web HTTP bridge. It communicates with airlockd using
//! JSON-RPC 2.0 over Unix domain sockets (or named pipes on Windows).

mod config;
pub mod error;
mod intents;
mod operations;
mod repos;
mod runs;
pub mod types;

use airlock_core::AirlockPaths;
use interprocess::local_socket::tokio::Stream;
use interprocess::local_socket::tokio::prelude::*;
use std::sync::atomic::{AtomicU32, Ordering};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[cfg(unix)]
use interprocess::local_socket::GenericFilePath;
#[cfg(windows)]
use interprocess::local_socket::GenericNamespaced;

use types::{Request, Response};

pub use error::IpcError;

/// IPC client for communicating with the Airlock daemon
pub struct IpcClient {
    paths: AirlockPaths,
    request_id: AtomicU32,
}

impl IpcClient {
    /// Create a new IPC client
    pub fn new() -> Self {
        Self {
            paths: AirlockPaths::default(),
            request_id: AtomicU32::new(1),
        }
    }

    /// Get the socket name for external use (e.g., event bridge)
    pub fn socket_name(&self) -> String {
        self.paths.socket_name()
    }

    /// Get the artifacts directory path
    pub fn artifacts_dir(&self) -> std::path::PathBuf {
        self.paths.artifacts_dir()
    }

    /// Get the next request ID
    fn next_id(&self) -> u32 {
        self.request_id.fetch_add(1, Ordering::SeqCst)
    }

    /// Connect to the daemon
    #[cfg(unix)]
    async fn connect(&self) -> Result<Stream, IpcError> {
        let socket_name = self.paths.socket_name();
        let name = socket_name
            .to_fs_name::<GenericFilePath>()
            .map_err(|e| IpcError::ConnectionError(e.to_string()))?;

        Stream::connect(name)
            .await
            .map_err(|e| IpcError::ConnectionError(e.to_string()))
    }

    /// Connect to the daemon (Windows)
    #[cfg(windows)]
    async fn connect(&self) -> Result<Stream, IpcError> {
        let socket_name = self.paths.socket_name();
        let name = socket_name
            .to_ns_name::<GenericNamespaced>()
            .map_err(|e| IpcError::ConnectionError(e.to_string()))?;

        Stream::connect(name)
            .await
            .map_err(|e| IpcError::ConnectionError(e.to_string()))
    }

    /// Send a request and get a response
    pub(crate) async fn send_request(
        &self,
        method: &'static str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, IpcError> {
        let stream = self.connect().await?;
        let (reader, mut writer) = stream.split();
        let mut reader = BufReader::new(reader);

        let request = Request {
            jsonrpc: "2.0",
            method,
            params,
            id: self.next_id(),
        };

        // Send request
        let request_json = serde_json::to_string(&request)?;
        writer
            .write_all(request_json.as_bytes())
            .await
            .map_err(|e| IpcError::SendError(e.to_string()))?;
        writer
            .write_all(b"\n")
            .await
            .map_err(|e| IpcError::SendError(e.to_string()))?;
        writer
            .flush()
            .await
            .map_err(|e| IpcError::SendError(e.to_string()))?;

        // Read response
        let mut line = String::new();
        reader
            .read_line(&mut line)
            .await
            .map_err(|e| IpcError::ReceiveError(e.to_string()))?;

        let response: Response = serde_json::from_str(&line)?;

        if let Some(error) = response.error {
            return Err(IpcError::RpcError {
                code: error.code,
                message: error.message,
            });
        }

        response.result.ok_or_else(|| IpcError::RpcError {
            code: -32603,
            message: "No result in response".to_string(),
        })
    }
}

impl Default for IpcClient {
    fn default() -> Self {
        Self::new()
    }
}
