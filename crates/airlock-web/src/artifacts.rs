//! GET /api/artifacts/* file serving.
//!
//! Serves artifact files from ~/.airlock/artifacts/ with path security checks.

use std::path::Path;
use std::sync::Arc;

use axum::extract::{Path as AxumPath, State};
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;

use crate::ipc::IpcClient;
use crate::ipc::types::ReadArtifactResult;

/// Serve an artifact file by path.
pub async fn handle_artifact(
    State(ipc): State<Arc<IpcClient>>,
    AxumPath(path): AxumPath<String>,
) -> impl IntoResponse {
    let artifacts_dir = ipc.artifacts_dir();
    let file_path = artifacts_dir.join(&path);

    // Security: ensure resolved path is within artifacts dir
    let canonical = match file_path.canonicalize() {
        Ok(p) => p,
        Err(_) => {
            return (StatusCode::NOT_FOUND, "Artifact not found").into_response();
        }
    };
    let canonical_artifacts = match artifacts_dir.canonicalize() {
        Ok(p) => p,
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Artifacts directory not found",
            )
                .into_response();
        }
    };
    if !canonical.starts_with(&canonical_artifacts) {
        return (StatusCode::FORBIDDEN, "Access denied").into_response();
    }

    // Read the file
    match tokio::fs::read(&canonical).await {
        Ok(bytes) => {
            let mime = mime_guess(&path);
            ([(header::CONTENT_TYPE, mime)], bytes).into_response()
        }
        Err(_) => (StatusCode::NOT_FOUND, "Artifact not found").into_response(),
    }
}

/// Guess MIME type from file extension.
fn mime_guess(path: &str) -> String {
    let ext = Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("");

    match ext {
        "txt" | "log" => "text/plain; charset=utf-8".to_string(),
        "json" => "application/json".to_string(),
        "patch" | "diff" => "text/plain; charset=utf-8".to_string(),
        "html" | "htm" => "text/html".to_string(),
        _ => "application/octet-stream".to_string(),
    }
}

/// Read an artifact with offset/limit support (used by the RPC handler).
pub fn read_artifact_impl(
    ipc: &IpcClient,
    artifact_path: &str,
    offset: Option<u64>,
    limit: Option<u64>,
) -> Result<ReadArtifactResult, String> {
    use std::io::{Read, Seek, SeekFrom};

    let path = Path::new(artifact_path);

    // Security check: only allow reading from airlock artifacts directory
    let artifacts_dir = ipc.artifacts_dir();
    if !path.starts_with(&artifacts_dir) {
        return Err(format!(
            "Access denied: artifact path must be within {}",
            artifacts_dir.display()
        ));
    }

    if !path.exists() {
        return Err(format!("Artifact not found: {}", artifact_path));
    }

    let metadata =
        std::fs::metadata(path).map_err(|e| format!("Failed to read artifact metadata: {}", e))?;
    let total_size = metadata.len();

    let mut file =
        std::fs::File::open(path).map_err(|e| format!("Failed to open artifact: {}", e))?;

    let read_offset = offset.unwrap_or(0);
    if read_offset > 0 {
        file.seek(SeekFrom::Start(read_offset))
            .map_err(|e| format!("Failed to seek in artifact: {}", e))?;
    }

    let remaining = total_size.saturating_sub(read_offset);
    let bytes_to_read = match limit {
        Some(lim) => std::cmp::min(lim, remaining),
        None => remaining,
    };

    let mut buffer = vec![0u8; bytes_to_read as usize];
    let bytes_actually_read = file
        .read(&mut buffer)
        .map_err(|e| format!("Failed to read artifact: {}", e))?;
    buffer.truncate(bytes_actually_read);

    match String::from_utf8(buffer.clone()) {
        Ok(content) => Ok(ReadArtifactResult {
            content,
            is_binary: false,
            total_size,
            bytes_read: bytes_actually_read as u64,
            offset: read_offset,
        }),
        Err(_) => Ok(ReadArtifactResult {
            content: format!(
                "[Binary file, {} bytes. Use the download button to save.]",
                total_size
            ),
            is_binary: true,
            total_size,
            bytes_read: bytes_actually_read as u64,
            offset: read_offset,
        }),
    }
}
