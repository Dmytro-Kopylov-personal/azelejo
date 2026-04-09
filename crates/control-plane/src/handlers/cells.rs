use axum::{
    body::Bytes,
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use azulejos_core::cell::{Cell, CellStatus, CellSummary, CreateCellRequest};
use azulejos_core::ids::{CellId, ContentDigest, TraceId, TransitionId};
use azulejos_core::receipt::Receipt;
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
    let cell_role = req.role.clone();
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

    // Register the cell as a node in the graph topology.
    state
        .graph
        .add_node(&cell_id, cell_role)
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
/// Returns `{"transition": TransitionResult, "receipt": Receipt}` on success.
pub async fn invoke_cell(
    State(state): State<Arc<AppState>>,
    Path(id_str): Path<String>,
    body: Bytes,
) -> Result<Json<serde_json::Value>, ApiError> {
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

    // input_digest covers the raw invocation payload bytes (deterministic, cheap).
    let input_digest = ContentDigest::of(&payload_bytes);

    // Atomically check Idle and claim Running in a single write-lock operation.
    // Prevents the TOCTOU race where two concurrent invocations both observe Idle.
    state
        .cell_registry
        .try_claim_running(&cell_id)
        .await
        .map_err(ApiError::from)?;

    // Load cell data now that we hold the Running claim.
    let cell = state
        .cell_registry
        .get(&cell_id)
        .await
        .map_err(ApiError::from)?;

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

    // Snapshot state data before it's moved into TransitionInput — needed later
    // to compute state_after_digest from the patch without an extra DB round-trip.
    let state_before_data = current_state.data.clone();

    // Build transition input
    let transition_input = TransitionInput {
        cell_id: cell_id.clone(),
        state_revision_expected: expected_revision,
        state: current_state,
        policy: cell.policy.clone(),
        messages: vec![],
        invocation: Some(InvocationPayload { bytes: payload_bytes }),
        tick: None,
        context: ExecutionContext {
            trace_id: TraceId::new(),
            parent_transition_id: None,
            triggered_at: Utc::now(),
        },
    };

    // Execute WASM transition
    let exec_result = state
        .runtime
        .execute(transition_input, &wasm_bytes)
        .await;

    let mut result = exec_result.map_err(|e| {
        // Attempt to reset cell to Idle on host-level error; log if that also fails.
        let registry = Arc::clone(&state.cell_registry);
        let cid = cell_id.clone();
        tokio::spawn(async move {
            if let Err(err) = registry.update_status(&cid, CellStatus::Idle).await {
                tracing::error!(cell_id = %cid, error = %err, "failed to reset cell to Idle after host error");
            }
        });
        ApiError::from(e)
    })?;

    // Commit state BEFORE resetting to Idle so no concurrent invoke
    // can start on stale state while the commit is in flight.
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
            .map_err(|e| ApiError::conflict(e.to_string()))?;

        // Compute state_after_digest locally from the patch — avoids an extra
        // DB round-trip and cannot silently produce a wrong digest if the load
        // were to fail after a successful commit.
        let new_data = result
            .state_patch
            .apply_to_data(&state_before_data)
            .map_err(|e| ApiError::internal(format!("post-patch digest error: {e}")))?;
        result.state_after_digest = ContentDigest::of_json(&new_data)
            .map_err(|e| ApiError::internal(format!("post-patch digest error: {e}")))?;
    }

    // Only reset to Idle after the state commit has durably succeeded (or was skipped).
    if let Err(err) = state
        .cell_registry
        .update_status(&cell_id, CellStatus::Idle)
        .await
    {
        tracing::error!(cell_id = %cell_id, error = %err, "failed to reset cell to Idle");
    }

    // Compute output_digest over the emitted messages the cell declared —
    // separating intent (what the cell said it wanted) from delivery reality.
    let output_digest = ContentDigest::of_json(&result.emitted)
        .map_err(|e| ApiError::internal(format!("output digest error: {e}")))?;

    let receipt = Receipt {
        transition_id: result.transition_id.clone(),
        cell_id: cell_id.clone(),
        module_id: cell.module_id.clone(),
        policy_digest: cell.policy.digest.clone(),
        input_digest,
        output_digest,
        state_before_digest: result.state_before_digest.clone(),
        state_after_digest: result.state_after_digest.clone(),
        status: result.status.clone(),
        message_outcomes: vec![],
        timestamp: Utc::now(),
    };

    // Record in audit — best-effort: a logging failure must not fail the request,
    // but it IS an error — the audit invariant is broken.
    if let Err(err) = state.audit.record_transition(&result, &receipt).await {
        tracing::error!(
            transition_id = %result.transition_id.0,
            error = %err,
            "audit record failed — execution evidence not persisted"
        );
    }

    Ok(Json(json!({
        "transition": result,
        "receipt": receipt,
    })))
}

// ── Helpers ───────────────────────────────────────────────────────────────────

fn parse_cell_id(s: &str) -> Result<CellId, ApiError> {
    let uuid = uuid::Uuid::parse_str(s)
        .map_err(|_| ApiError::bad_request(format!("invalid cell id: '{s}'")))?;
    Ok(CellId(uuid))
}