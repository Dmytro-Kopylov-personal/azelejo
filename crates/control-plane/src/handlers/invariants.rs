use axum::{
    extract::{Path, State},
    Json,
};
use serde::Deserialize;
use std::str::FromStr;
use std::sync::Arc;

use crate::handlers::ApiError;
use crate::state::AppState;
use azulejos_core::cell::CellStatus;
use azulejos_core::simulation::{
    InvariantCheckResult, InvariantId, InvariantKind, InvariantViolation, RegisteredInvariant,
};

#[derive(Debug, Deserialize)]
pub struct CreateInvariantRequest {
    pub name: String,
    pub kind: InvariantKind,
}

/// `POST /invariants`
pub async fn create_invariant(
    State(state): State<Arc<AppState>>,
    Json(req): Json<CreateInvariantRequest>,
) -> Result<(axum::http::StatusCode, Json<RegisteredInvariant>), ApiError> {
    let epoch = state.epoch.load(std::sync::atomic::Ordering::SeqCst);
    let registered = state
        .invariant_store
        .register(req.name, req.kind, epoch)
        .map_err(ApiError::from)?;
    Ok((axum::http::StatusCode::CREATED, Json(registered)))
}

/// `GET /invariants`
pub async fn list_invariants(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<RegisteredInvariant>>, ApiError> {
    Ok(Json(state.invariant_store.list()))
}

/// `GET /invariants/:id`
pub async fn get_invariant(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<RegisteredInvariant>, ApiError> {
    let iid =
        InvariantId::from_str(&id).map_err(|_| ApiError::bad_request("invalid invariant id"))?;
    state
        .invariant_store
        .get(iid)
        .map(Json)
        .ok_or_else(|| ApiError::not_found("invariant not found"))
}

/// `DELETE /invariants/:id`
pub async fn delete_invariant(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<axum::http::StatusCode, ApiError> {
    let iid =
        InvariantId::from_str(&id).map_err(|_| ApiError::bad_request("invalid invariant id"))?;
    if state.invariant_store.remove(iid) {
        Ok(axum::http::StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::not_found("invariant not found"))
    }
}

/// `POST /invariants/:id/check`
///
/// Evaluates the invariant against tick history and current cell state.
pub async fn check_invariant(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<InvariantCheckResult>, ApiError> {
    let iid =
        InvariantId::from_str(&id).map_err(|_| ApiError::bad_request("invalid invariant id"))?;
    let invariant = state
        .invariant_store
        .get(iid)
        .ok_or_else(|| ApiError::not_found("invariant not found"))?;

    let violations = evaluate_invariant(&state, &invariant.kind).await?;
    let pass = violations.is_empty();

    Ok(Json(InvariantCheckResult {
        invariant_id: iid,
        pass,
        violations,
    }))
}

// ── Evaluation logic ──────────────────────────────────────────────────────────

async fn evaluate_invariant(
    state: &Arc<AppState>,
    kind: &InvariantKind,
) -> Result<Vec<InvariantViolation>, ApiError> {
    match kind {
        InvariantKind::NoDroppedMessages {
            cell_id,
            channel_id,
        } => {
            let history = state.tick_history.lock().await;
            let mut violations = Vec::new();
            for record in history.all() {
                for dropped in &record.dropped_messages {
                    let cell_match = cell_id.as_ref().is_none_or(|cid| cid == &dropped.cell_id);
                    let chan_match = channel_id
                        .as_ref()
                        .is_none_or(|ch| ch == &dropped.channel_id);
                    if cell_match && chan_match {
                        violations.push(InvariantViolation {
                            epoch: record.epoch,
                            description: format!(
                                "message dropped on channel {:?} from cell {} (reason: {:?})",
                                dropped.channel_id, dropped.cell_id, dropped.reason
                            ),
                        });
                    }
                }
            }
            Ok(violations)
        }

        InvariantKind::StateKeyEquals {
            cell_id,
            key,
            expected_value,
        } => {
            state.cell_registry.get(cell_id).await.map_err(|e| {
                use azulejos_core::error::AzulejosError;
                match e {
                    AzulejosError::CellNotFound(_) => ApiError::not_found("cell not found"),
                    _ => ApiError::internal(e.to_string()),
                }
            })?;
            let cell_state = state
                .state_store
                .load(cell_id)
                .await
                .map_err(|e| ApiError::internal(e.to_string()))?;

            let epoch = state.epoch.load(std::sync::atomic::Ordering::SeqCst);
            let actual = cell_state
                .data
                .get(key)
                .map(|v| serde_json::to_value(v).unwrap_or(serde_json::Value::Null));

            if actual.as_ref() != Some(expected_value) {
                Ok(vec![InvariantViolation {
                    epoch,
                    description: format!(
                        "state key '{}' has value {:?}, expected {:?}",
                        key, actual, expected_value
                    ),
                }])
            } else {
                Ok(vec![])
            }
        }

        InvariantKind::CellNotTerminated { cell_id } => {
            let cell = state.cell_registry.get(cell_id).await.map_err(|e| {
                use azulejos_core::error::AzulejosError;
                match e {
                    AzulejosError::CellNotFound(_) => ApiError::not_found("cell not found"),
                    _ => ApiError::internal(e.to_string()),
                }
            })?;

            let epoch = state.epoch.load(std::sync::atomic::Ordering::SeqCst);
            if cell.status == CellStatus::Terminated {
                Ok(vec![InvariantViolation {
                    epoch,
                    description: format!("cell {} is Terminated", cell_id),
                }])
            } else {
                Ok(vec![])
            }
        }
    }
}
