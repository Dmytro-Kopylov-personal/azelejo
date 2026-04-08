use axum::{
    extract::{Path, State},
    Json,
};
use azulejos_core::ids::TransitionId;
use std::sync::Arc;
use uuid::Uuid;

use crate::handlers::ApiError;
use crate::state::AppState;

fn parse_transition_id(s: &str) -> Result<TransitionId, ApiError> {
    let uuid = Uuid::parse_str(s)
        .map_err(|_| ApiError::bad_request(format!("invalid transition id: '{s}'")))?;
    Ok(TransitionId(uuid))
}

fn parse_trace_id(s: &str) -> Result<azulejos_core::ids::TraceId, ApiError> {
    let uuid = Uuid::parse_str(s)
        .map_err(|_| ApiError::bad_request(format!("invalid trace id: '{s}'")))?;
    Ok(azulejos_core::ids::TraceId(uuid))
}

/// `GET /transitions/:id`
///
/// Returns the `AuditRecord` for a given transition ID.
/// 400 if the ID is not a valid UUID, 404 if not found.
pub async fn get_transition(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<audit::AuditRecord>, ApiError> {
    let transition_id = parse_transition_id(&id)?;
    let record = state
        .audit
        .get_audit_record(&transition_id)
        .await
        .map_err(|e| {
            use azulejos_core::error::AzulejosError;
            match e {
                AzulejosError::Internal(ref msg) if msg.contains("not found") => {
                    ApiError::not_found(format!("transition '{}' not found", id))
                }
                other => ApiError::from(other),
            }
        })?;
    Ok(Json(record))
}

/// `GET /transitions/:id/receipt`
///
/// Returns the `Receipt` for a given transition ID.
/// 400 if the ID is not a valid UUID, 404 if not found.
pub async fn get_transition_receipt(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<azulejos_core::receipt::Receipt>, ApiError> {
    let transition_id = parse_transition_id(&id)?;
    let receipt = state
        .audit
        .get_receipt(&transition_id)
        .await
        .map_err(|e| {
            use azulejos_core::error::AzulejosError;
            match e {
                AzulejosError::Internal(ref msg) if msg.contains("not found") => {
                    ApiError::not_found(format!("receipt for transition '{}' not found", id))
                }
                other => ApiError::from(other),
            }
        })?;
    Ok(Json(receipt))
}

/// `GET /traces/:trace_id`
///
/// Returns all `AuditRecord`s for a trace, ordered by creation time.
/// Returns an empty array if no records exist for that trace.
/// 400 if the trace ID is not a valid UUID.
pub async fn get_trace(
    State(state): State<Arc<AppState>>,
    Path(trace_id): Path<String>,
) -> Result<Json<Vec<audit::AuditRecord>>, ApiError> {
    let tid = parse_trace_id(&trace_id)?;
    let records = state.audit.get_trace(&tid).await.map_err(ApiError::from)?;
    Ok(Json(records))
}
