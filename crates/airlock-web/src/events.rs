//! GET /api/events SSE bridge.
//!
//! Connects to the daemon's subscribe endpoint and streams events
//! to the browser as Server-Sent Events.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::response::sse::{Event, KeepAlive, Sse};
use futures::stream::Stream;
use tokio_stream::wrappers::ReceiverStream;

use airlock_core::AirlockPaths;
#[cfg(unix)]
use interprocess::local_socket::GenericFilePath;
#[cfg(windows)]
use interprocess::local_socket::GenericNamespaced;
use interprocess::local_socket::tokio::prelude::*;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use crate::ipc::IpcClient;

#[derive(Debug, Serialize)]
struct SubscribeRequest {
    jsonrpc: &'static str,
    method: &'static str,
    params: serde_json::Value,
    id: u32,
}

#[derive(Debug, Deserialize)]
struct Response {
    #[allow(dead_code)]
    result: Option<serde_json::Value>,
    error: Option<RpcError>,
}

#[derive(Debug, Deserialize)]
struct RpcError {
    #[allow(dead_code)]
    code: i32,
    message: String,
}

#[derive(Debug, Deserialize)]
struct Notification {
    #[allow(dead_code)]
    jsonrpc: String,
    method: String,
    params: serde_json::Value,
}

/// SSE endpoint that streams daemon events to the browser.
pub async fn handle_events(
    State(ipc): State<Arc<IpcClient>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let socket_name = ipc.socket_name();
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Event, Infallible>>(64);

    // Spawn a task that connects to the daemon and forwards events
    tokio::spawn(async move {
        let mut reconnect_delay = Duration::from_secs(1);
        let max_delay = Duration::from_secs(30);

        loop {
            match run_subscription(&socket_name, &tx).await {
                Ok(()) => break, // clean exit (channel closed)
                Err(e) => {
                    tracing::warn!(
                        "Event bridge disconnected: {}. Reconnecting in {:?}...",
                        e,
                        reconnect_delay
                    );

                    // Send a reconnect hint to the client
                    let _ = tx
                        .send(Ok(Event::default()
                            .event("error")
                            .data(format!("daemon disconnected: {}", e))))
                        .await;

                    tokio::time::sleep(reconnect_delay).await;
                    reconnect_delay = std::cmp::min(reconnect_delay * 2, max_delay);
                }
            }
        }
    });

    Sse::new(ReceiverStream::new(rx)).keep_alive(KeepAlive::default())
}

/// Run a single subscription session.
async fn run_subscription(
    socket_name: &str,
    tx: &tokio::sync::mpsc::Sender<Result<Event, Infallible>>,
) -> Result<(), String> {
    let stream = connect_to_daemon(socket_name).await?;
    let (reader, mut writer) = stream.split();
    let mut reader = BufReader::new(reader);

    // Send subscribe request
    let request = SubscribeRequest {
        jsonrpc: "2.0",
        method: "subscribe",
        params: serde_json::json!({}),
        id: 1,
    };

    let request_json = serde_json::to_string(&request)
        .map_err(|e| format!("Failed to serialize subscribe request: {}", e))?;

    writer
        .write_all(request_json.as_bytes())
        .await
        .map_err(|e| format!("Failed to send subscribe request: {}", e))?;
    writer
        .write_all(b"\n")
        .await
        .map_err(|e| format!("Failed to send newline: {}", e))?;
    writer
        .flush()
        .await
        .map_err(|e| format!("Failed to flush: {}", e))?;

    // Read subscribe response
    let mut line = String::new();
    reader
        .read_line(&mut line)
        .await
        .map_err(|e| format!("Failed to read subscribe response: {}", e))?;

    let response: Response = serde_json::from_str(&line)
        .map_err(|e| format!("Failed to parse subscribe response: {}", e))?;

    if let Some(error) = response.error {
        return Err(format!("Subscribe failed: {}", error.message));
    }

    tracing::info!("SSE bridge subscribed to daemon events");

    // Reset backoff on successful connection is handled by caller

    // Stream events
    loop {
        line.clear();
        match reader.read_line(&mut line).await {
            Ok(0) => return Err("Daemon disconnected".to_string()),
            Ok(_) => {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }

                match serde_json::from_str::<Notification>(trimmed) {
                    Ok(notification) if notification.method == "event" => {
                        let data = serde_json::to_string(&notification.params).unwrap_or_default();

                        if tx.send(Ok(Event::default().data(data))).await.is_err() {
                            // Client disconnected
                            return Ok(());
                        }
                    }
                    Ok(_) => {} // ignore non-event notifications
                    Err(e) => {
                        tracing::warn!("Failed to parse notification: {}", e);
                    }
                }
            }
            Err(e) => return Err(format!("Read error: {}", e)),
        }
    }
}

/// Connect to the daemon socket.
#[cfg(unix)]
async fn connect_to_daemon(
    socket_name: &str,
) -> Result<interprocess::local_socket::tokio::Stream, String> {
    let paths = AirlockPaths::default();
    let name_str = paths.socket_name();
    let _ = socket_name; // use paths for consistency
    let name = name_str
        .to_fs_name::<GenericFilePath>()
        .map_err(|e| format!("Failed to create socket name: {}", e))?;

    interprocess::local_socket::tokio::Stream::connect(name)
        .await
        .map_err(|e| format!("Failed to connect to daemon: {}", e))
}

#[cfg(windows)]
async fn connect_to_daemon(
    socket_name: &str,
) -> Result<interprocess::local_socket::tokio::Stream, String> {
    let name = socket_name
        .to_ns_name::<GenericNamespaced>()
        .map_err(|e| format!("Failed to create socket name: {}", e))?;

    interprocess::local_socket::tokio::Stream::connect(name)
        .await
        .map_err(|e| format!("Failed to connect to daemon: {}", e))
}
