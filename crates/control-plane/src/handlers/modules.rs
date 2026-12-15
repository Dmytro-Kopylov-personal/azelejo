use axum::{
    body::Bytes,
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use azulejos_core::error::AzulejosError;
use azulejos_core::ids::ModuleId;
use serde_json::json;
use std::sync::Arc;

use crate::handlers::ApiError;
use crate::state::AppState;

/// `POST /modules`
///
/// Accepts raw WASM bytes (Content-Type: application/wasm or application/octet-stream).
/// Computes the `ModuleId` (SHA-256 of the bytes), stores the bytes, and returns the ID.
pub async fn upload_module(
    State(state): State<Arc<AppState>>,
    body: Bytes,
) -> Result<(StatusCode, Json<serde_json::Value>), ApiError> {
    if body.is_empty() {
        return Err(ApiError::bad_request(
            "request body must contain WASM bytes",
        ));
    }
    let body_for_check = body.clone();
    tokio::task::spawn_blocking(move || {
        runtime::determinism::validate_wasm_replay_contract(&body_for_check)
    })
    .await
    .map_err(|e| ApiError::internal(format!("module validation task failed: {e}")))?
    .map_err(|e| match e {
        AzulejosError::Wasm(msg) | AzulejosError::DeterminismContract(msg) => {
            ApiError::bad_request(msg)
        }
        other => ApiError::from(other),
    })?;
    let id = ModuleId::from_wasm_bytes(&body);
    state
        .module_store
        .store(&id, body.to_vec())
        .await
        .map_err(ApiError::from)?;
    Ok((StatusCode::CREATED, Json(json!({ "module_id": id.0 }))))
}

/// `GET /modules/:id`
///
/// Returns existence information for the given module ID.
pub async fn get_module(
    State(state): State<Arc<AppState>>,
    Path(id_str): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let id = ModuleId(id_str.clone());
    let exists = state
        .module_store
        .exists(&id)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(json!({ "module_id": id_str, "exists": exists })))
}
