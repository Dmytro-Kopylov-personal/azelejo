use axum::{
    body::Bytes,
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use azulejos_core::cell::{Cell, CellStatus, CellSummary, CreateCellRequest};
use azulejos_core::ids::{CellId, TraceId, TransitionId};
use azulejos_core::state::StatePatch;
use azulejos_core::transition::{ExecutionContext, InvocationPayload, TransitionInput, TransitionStatus};
use base64::Engine as _;
use chrono::Utc;
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;

use crate::handlers::ApiError;
use crate::state::AppState;

// ── Request / response types ─────────────────────────────────────────────────

/// Request body for `POST /cells/:id/invoke`.
#[derive(Deserialize, Default)]
struct InvokeRequest {
    /// Base64-encoded invocation payload. Omit or set to null for no payload.
    payload: Option<String>,
}

// ── Handlers ─────────────────────────────────────────────────────────────────

/// `POST /cells`
///
/// Creates a new cell from a `CreateCellRequest`, registers it in the cell registry,
/// and optionally commits an initial state document.
pub async fn create_cell(
    State(state): State<Arc<AppState>>,
    Json(req): Json<CreateCellRequest>,
) -> Result<(StatusCode, Json<serde_json::Value>), ApiError> {
    // Verify the module exists
    let module_exists = state
        .module_store
        .exists(&req.module_id)
        .await
        .map_err(ApiError::from)?;
    if !module_exists {
        return Err(ApiError::not_found(format!(
            "module {} not found",
            req.module_id.0
        )));
    }

    let cell_id = CellId::new();
    let cell = Cell {
        id: cell_id.clone(),
        module_id: req.module_id,
        policy: req.policy,
        role: req.role,
        status: CellStatus::Idle,
    };

    state
        .cell_registry
        .register(cell)
        .await
        .map_err(ApiError::from)?;

    // Commit initial state if provided
    if let Some(initial_data) = req.initial_state {
        let initial_patch = StatePatch {
            ops: initial_data
                .into_iter()
                .map(|(k, v)| azulejos_core::state::PatchOp::Set { key: k, value: v })
                .collect(),
        };
        state
            .state_store
            .commit(&cell_id, initial_patch, 0, TransitionId::new())
            .await
            .map_err(ApiError::from)?;
    }

    Ok((StatusCode::CREATED, Json(json!({ "cell_id": cell_id.0 }))))
}

/// `GET /cells`
///
/// Returns a JSON array of `CellSummary` for all registered cells.
pub async fn list_cells(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<CellSummary>>, ApiError> {
    let cells = state.cell_registry.list().await.map_err(ApiError::from)?;
    let summaries: Vec<CellSummary> = cells.iter().map(CellSummary::from).collect();
    Ok(Json(summaries))
}

/// `GET /cells/:id`
///
/// Returns the full `Cell` document or 404 if not found.
pub async fn get_cell(
    State(state): State<Arc<AppState>>,
    Path(id_str): Path<String>,
) -> Result<Json<Cell>, ApiError> {
    let cell_id = parse_cell_id(&id_str)?;
    let cell = state
        .cell_registry
        .get(&cell_id)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(cell))
}

/// `POST /cells/:id/invoke`
///
/// Executes a WASM transition for the given cell.
///
/// Returns `409 Conflict` if the cell is not `Idle`.
/// Returns a `TransitionResult` JSON on success (even if the WASM itself failed or panicked).
pub async fn invoke_cell(
    State(state): State<Arc<AppState>>,
    Path(id_str): Path<String>,
    body: Bytes,
) -> Result<Json<azulejos_core::transition::TransitionResult>, ApiError> {
    let cell_id = parse_cell_id(&id_str)?;

    // Parse request body (empty body = no payload)
    let req: InvokeRequest = if body.is_empty() {
        InvokeRequest::default()
    } else {
        serde_json::from_slice(&body)
            .map_err(|e| ApiError::bad_request(format!("invalid request body: {e}")))?
    };

    // Decode base64 payload
    let payload_bytes = match req.payload {
        Some(ref b64) => base64::engine::general_purpose::STANDARD
            .decode(b64)
            .map_err(|e| ApiError::bad_request(format!("invalid base64 payload: {e}")))?,
        None => vec![],
    };

    // Load cell — 404 if not found
    let cell = state
        .cell_registry
        .get(&cell_id)
        .await
        .map_err(ApiError::from)?;

    // Enforce Idle precondition — 409 if busy
    if cell.status != CellStatus::Idle {
        return Err(ApiError::conflict(format!(
            "cell is not idle (current status: {:?})",
            cell.status
        )));
    }

    // Load current state
    let current_state = state
        .state_store
        .load(&cell_id)
        .await
        .map_err(ApiError::from)?;
    let expected_revision = current_state.revision;

    // Load WASM bytes
    let wasm_bytes = state
        .module_store
        .load(&cell.module_id)
        .await
        .map_err(ApiError::from)?;

    // Mark cell as Running
    state
        .cell_registry
        .update_status(&cell_id, CellStatus::Running)
        .await
        .map_err(ApiError::from)?;

    // Build transition input
    let transition_input = TransitionInput {
        cell_id: cell_id.clone(),
        state_revision_expected: expected_revision,
        state: current_state,
        policy: cell.policy.clone(),
        message: None,
        invocation: Some(InvocationPayload { bytes: payload_bytes }),
        context: ExecutionContext {
            trace_id: TraceId::new(),
            parent_transition_id: None,
            triggered_at: Utc::now(),
        },
    };

    // Execute WASM transition — always reset cell to Idle afterwards
    let exec_result = state
        .runtime
        .execute(transition_input, &wasm_bytes)
        .await;

    // Always return cell to Idle (even on host-level error)
    let _ = state
        .cell_registry
        .update_status(&cell_id, CellStatus::Idle)
        .await;

    let result = exec_result.map_err(ApiError::from)?;

    // Commit state patch on success
    if result.status == TransitionStatus::Ok {
        state
            .state_store
            .commit(
                &cell_id,
                result.state_patch.clone(),
                expected_revision,
                result.transition_id.clone(),
            )
            .await
            .map_err(|e| {
                // Unexpected conflict (shouldn't happen in single-invoke M1 flow)
                ApiError::conflict(e.to_string())
            })?;
    }

    Ok(Json(result))
}

// ── Helpers ───────────────────────────────────────────────────────────────────

fn parse_cell_id(s: &str) -> Result<CellId, ApiError> {
    let uuid = uuid::Uuid::parse_str(s)
        .map_err(|_| ApiError::bad_request(format!("invalid cell id: '{s}'")))?;
    Ok(CellId(uuid))
}