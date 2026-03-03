//! POST /api/rpc handler.
//!
//! Routes Tauri command names to IpcClient methods, returning the same
//! JSON responses the Tauri frontend expects.

use std::sync::Arc;

use axum::{Json, extract::State, http::StatusCode, response::IntoResponse};
use serde::Deserialize;

use crate::ipc::IpcClient;

#[derive(Debug, Deserialize)]
pub struct RpcRequest {
    cmd: String,
    #[serde(default)]
    args: serde_json::Value,
}

/// Handle an RPC request by routing to the appropriate IpcClient method.
pub async fn handle_rpc(
    State(ipc): State<Arc<IpcClient>>,
    Json(req): Json<RpcRequest>,
) -> impl IntoResponse {
    let args = if req.args.is_null() {
        serde_json::Value::Object(serde_json::Map::new())
    } else {
        req.args
    };

    match dispatch(&ipc, &req.cmd, &args).await {
        Ok(result) => Json(serde_json::json!({ "result": result })).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": { "message": e } })),
        )
            .into_response(),
    }
}

/// Dispatch a command to the appropriate IpcClient method.
async fn dispatch(
    ipc: &IpcClient,
    cmd: &str,
    args: &serde_json::Value,
) -> Result<serde_json::Value, String> {
    match cmd {
        "check_health" => {
            let result = ipc.health().await.map_err(|e| e.to_string())?;
            serde_json::to_value(result).map_err(|e| e.to_string())
        }

        "list_repos" => {
            let result = ipc.list_repos().await.map_err(|e| e.to_string())?;
            serde_json::to_value(result).map_err(|e| e.to_string())
        }

        "get_repo_status" => {
            let repo_id = args["repoId"]
                .as_str()
                .or_else(|| args["repo_id"].as_str())
                .ok_or("missing repoId")?;
            let result = ipc.get_status(repo_id).await.map_err(|e| e.to_string())?;
            serde_json::to_value(result).map_err(|e| e.to_string())
        }

        "get_runs" => {
            let repo_id = args["repoId"]
                .as_str()
                .or_else(|| args["repo_id"].as_str())
                .ok_or("missing repoId")?;
            let limit = args["limit"].as_u64().map(|l| l as u32);
            let result = ipc
                .get_runs(repo_id, limit)
                .await
                .map_err(|e| e.to_string())?;
            serde_json::to_value(result).map_err(|e| e.to_string())
        }

        "get_run_detail" => {
            let run_id = args["runId"]
                .as_str()
                .or_else(|| args["run_id"].as_str())
                .ok_or("missing runId")?;
            let result = ipc
                .get_run_detail(run_id)
                .await
                .map_err(|e| e.to_string())?;
            serde_json::to_value(result).map_err(|e| e.to_string())
        }

        "get_intent_diff" => {
            let intent_id = args["intentId"]
                .as_str()
                .or_else(|| args["intent_id"].as_str())
                .ok_or("missing intentId")?;
            let result = ipc
                .get_intent_diff(intent_id)
                .await
                .map_err(|e| e.to_string())?;
            serde_json::to_value(result).map_err(|e| e.to_string())
        }

        "get_intent_tour" => {
            let intent_id = args["intentId"]
                .as_str()
                .or_else(|| args["intent_id"].as_str())
                .ok_or("missing intentId")?;
            let result = ipc
                .get_intent_tour(intent_id)
                .await
                .map_err(|e| e.to_string())?;
            serde_json::to_value(result).map_err(|e| e.to_string())
        }

        "sync_repo" => {
            let repo_id = args["repoId"]
                .as_str()
                .or_else(|| args["repo_id"].as_str())
                .ok_or("missing repoId")?;
            let result = ipc.sync_repo(repo_id).await.map_err(|e| e.to_string())?;
            serde_json::to_value(result).map_err(|e| e.to_string())
        }

        "sync_all" => {
            let (synced, failed) = ipc.sync_all().await.map_err(|e| e.to_string())?;
            serde_json::to_value([synced, failed]).map_err(|e| e.to_string())
        }

        "update_intent_description" => {
            let intent_id = args["intentId"]
                .as_str()
                .or_else(|| args["intent_id"].as_str())
                .ok_or("missing intentId")?;
            let description = args["description"].as_str().ok_or("missing description")?;
            let result = ipc
                .update_intent_description(intent_id, description)
                .await
                .map_err(|e| e.to_string())?;
            serde_json::to_value(result).map_err(|e| e.to_string())
        }

        "reprocess_run" => {
            let run_id = args["runId"]
                .as_str()
                .or_else(|| args["run_id"].as_str())
                .ok_or("missing runId")?;
            let result = ipc.reprocess_run(run_id).await.map_err(|e| e.to_string())?;
            serde_json::to_value(result).map_err(|e| e.to_string())
        }

        "approve_intent" => {
            let intent_id = args["intentId"]
                .as_str()
                .or_else(|| args["intent_id"].as_str())
                .ok_or("missing intentId")?;
            let result = ipc
                .approve_intent(intent_id)
                .await
                .map_err(|e| e.to_string())?;
            serde_json::to_value(result).map_err(|e| e.to_string())
        }

        "reject_intent" => {
            let intent_id = args["intentId"]
                .as_str()
                .or_else(|| args["intent_id"].as_str())
                .ok_or("missing intentId")?;
            let reason = args["reason"].as_str();
            let result = ipc
                .reject_intent(intent_id, reason)
                .await
                .map_err(|e| e.to_string())?;
            serde_json::to_value(result).map_err(|e| e.to_string())
        }

        "approve_step" => {
            let run_id = args["runId"]
                .as_str()
                .or_else(|| args["run_id"].as_str())
                .ok_or("missing runId")?;
            let job_key = args["jobKey"]
                .as_str()
                .or_else(|| args["job_key"].as_str())
                .ok_or("missing jobKey")?;
            let step_name = args["stepName"]
                .as_str()
                .or_else(|| args["step_name"].as_str())
                .ok_or("missing stepName")?;
            let result = ipc
                .approve_step(run_id, job_key, step_name)
                .await
                .map_err(|e| e.to_string())?;
            serde_json::to_value(result).map_err(|e| e.to_string())
        }

        "get_run_diff" => {
            let run_id = args["runId"]
                .as_str()
                .or_else(|| args["run_id"].as_str())
                .ok_or("missing runId")?;
            let result = ipc.get_run_diff(run_id).await.map_err(|e| e.to_string())?;
            serde_json::to_value(result).map_err(|e| e.to_string())
        }

        "apply_patches" => {
            let run_id = args["runId"]
                .as_str()
                .or_else(|| args["run_id"].as_str())
                .ok_or("missing runId")?;
            let patch_paths: Vec<String> = args["patchPaths"]
                .as_array()
                .or_else(|| args["patch_paths"].as_array())
                .ok_or("missing patchPaths")?
                .iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect();
            let result = ipc
                .apply_patches(run_id, &patch_paths)
                .await
                .map_err(|e| e.to_string())?;
            serde_json::to_value(result).map_err(|e| e.to_string())
        }

        "get_config" => {
            let repo_id = args["repoId"].as_str().or_else(|| args["repo_id"].as_str());
            let result = ipc.get_config(repo_id).await.map_err(|e| e.to_string())?;
            serde_json::to_value(result).map_err(|e| e.to_string())
        }

        "update_config" => {
            let global = args
                .get("global")
                .and_then(|v| serde_json::from_value(v.clone()).ok());
            let repo = args
                .get("repo")
                .and_then(|v| serde_json::from_value(v.clone()).ok());
            let result = ipc
                .update_config(global, repo)
                .await
                .map_err(|e| e.to_string())?;
            serde_json::to_value(result).map_err(|e| e.to_string())
        }

        "read_artifact" => {
            let artifact_path = args["artifactPath"]
                .as_str()
                .or_else(|| args["artifact_path"].as_str())
                .ok_or("missing artifactPath")?;
            let offset = args["offset"].as_u64();
            let limit = args["limit"].as_u64();
            let result = crate::artifacts::read_artifact_impl(ipc, artifact_path, offset, limit)?;
            serde_json::to_value(result).map_err(|e| e.to_string())
        }

        _ => Err(format!("Unknown command: {}", cmd)),
    }
}
