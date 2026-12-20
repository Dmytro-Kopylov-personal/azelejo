use axum::{
    body::Bytes,
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use azulejos_core::cell::{Cell, CellStatus, CellSummary, CreateCellRequest};
use azulejos_core::ids::{CellId, ContentDigest, TraceId, TransitionId};
use azulejos_core::policy::{Policy, PolicySpec};
use azulejos_core::receipt::Receipt;
use azulejos_core::state::{CellState, StatePatch, StateRevision};
use azulejos_core::transition::{
    ExecutionContext, InvocationPayload, TransitionInput, TransitionStatus,
};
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

    // Recompute content-addressed policy id/digest from constraint fields so clients
    // cannot forge an arbitrary policy_digest in future audit receipts.
    let canonical_policy = Policy::new(req.policy.spec())
        .map_err(|e| ApiError::bad_request(format!("invalid policy spec: {e}")))?;

    // Validate initial state before registering the cell so invalid floats return 400.
    let initial_patch = if let Some(initial_data) = req.initial_state {
        let mut ops = Vec::with_capacity(initial_data.len());
        for (k, mut v) in initial_data {
            v.validate_and_normalize()
                .map_err(|e| ApiError::bad_request(format!("invalid initial_state: {e}")))?;
            ops.push(azulejos_core::state::PatchOp::Set { key: k, value: v });
        }
        Some(StatePatch { ops })
    } else {
        None
    };

    let cell_id = CellId::new();
    let cell_role = req.role.clone();
    let cell = Cell {
        id: cell_id.clone(),
        module_id: req.module_id,
        policy: canonical_policy,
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
    if let Some(patch) = initial_patch {
        state
            .state_store
            .commit(&cell_id, patch, 0, TransitionId::new())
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

/// `GET /cells/:id/state`
///
/// Returns the current cell state document (revision, digest, data). The cell must exist.
pub async fn get_cell_state(
    State(state): State<Arc<AppState>>,
    Path(id_str): Path<String>,
) -> Result<Json<CellState>, ApiError> {
    let cell_id = parse_cell_id(&id_str)?;
    state
        .cell_registry
        .get(&cell_id)
        .await
        .map_err(ApiError::from)?;
    let st = state
        .state_store
        .load(&cell_id)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(st))
}

/// `GET /cells/:id/state/history`
///
/// Returns persisted state revision history for the cell (empty when the store does not track revisions).
pub async fn get_cell_state_history(
    State(state): State<Arc<AppState>>,
    Path(id_str): Path<String>,
) -> Result<Json<Vec<StateRevision>>, ApiError> {
    let cell_id = parse_cell_id(&id_str)?;
    state
        .cell_registry
        .get(&cell_id)
        .await
        .map_err(ApiError::from)?;
    let hist = state
        .state_store
        .history(&cell_id)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(hist))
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

    // Run everything while holding the Running claim so any early error
    // always resets the cell back to Idle before returning.
    let claimed_outcome: Result<(Cell, azulejos_core::transition::TransitionResult), ApiError> =
        async {
            let cell = state
                .cell_registry
                .get(&cell_id)
                .await
                .map_err(ApiError::from)?;

            let current_state = state
                .state_store
                .load(&cell_id)
                .await
                .map_err(ApiError::from)?;
            let expected_revision = current_state.revision;

            let wasm_bytes = state
                .module_store
                .load(&cell.module_id)
                .await
                .map_err(ApiError::from)?;

            // Snapshot state data before it's moved into TransitionInput — needed later
            // to compute state_after_digest from the patch without an extra DB round-trip.
            let state_before_data = current_state.data.clone();

            let transition_input = TransitionInput {
                cell_id: cell_id.clone(),
                state_revision_expected: expected_revision,
                state: current_state,
                policy: cell.policy.clone(),
                messages: vec![],
                invocation: Some(InvocationPayload {
                    bytes: payload_bytes,
                }),
                tick: None,
                context: ExecutionContext {
                    trace_id: TraceId::new(),
                    parent_transition_id: None,
                    triggered_at: Utc::now(),
                },
            };

            let mut result = state
                .runtime
                .execute(transition_input, &wasm_bytes)
                .await
                .map_err(ApiError::from)?;

            // Enforce state write permissions and StateWriteGuard before committing.
            if result.status == TransitionStatus::Ok {
                if let Some(reason) = crate::handlers::check_state_write_policy(
                    &cell.policy,
                    &state_before_data,
                    &result.state_patch,
                ) {
                    tracing::warn!(
                        cell_id = %cell_id,
                        role = ?cell.role,
                        reason = %reason,
                        "cell attempted state write forbidden by policy — ops dropped"
                    );
                    result.state_patch = StatePatch::empty();
                    result.status = TransitionStatus::Failed { reason };
                }
            }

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
                    .map_err(ApiError::from)?;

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

            Ok((cell, result))
        }
        .await;

    // Release Running back to Idle without overwriting a concurrent Terminated/Suspended state.
    if let Err(err) = state.cell_registry.release_running(&cell_id).await {
        tracing::error!(cell_id = %cell_id, error = %err, "failed to release Running status");
    }

    let (cell, result) = claimed_outcome?;

    // Compute deterministic output_digest over the emitted messages the cell declared —
    // excluding per-run UUIDs and wall-clock timestamps.
    let output_digest = azulejos_core::receipt::canonical_emitted_digest(&result.emitted)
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

/// `POST /cells/:id/suspend`
///
/// Admin endpoint: suspend a cell (transitions to Suspended).
/// Returns 409 if already Terminated.
pub async fn suspend_cell(
    State(state): State<Arc<AppState>>,
    Path(id_str): Path<String>,
) -> Result<(StatusCode, Json<serde_json::Value>), ApiError> {
    let cell_id = parse_cell_id(&id_str)?;
    let cell = state
        .cell_registry
        .get(&cell_id)
        .await
        .map_err(ApiError::from)?;
    if matches!(cell.status, CellStatus::Terminated) {
        return Err(ApiError::conflict("cannot suspend a Terminated cell"));
    }
    state
        .cell_registry
        .update_status(&cell_id, CellStatus::Suspended)
        .await
        .map_err(ApiError::from)?;
    Ok((
        StatusCode::OK,
        Json(json!({ "cell_id": id_str, "status": "Suspended" })),
    ))
}

/// `POST /cells/:id/restart`
///
/// Admin endpoint: restart a Suspended or Failed cell (transitions to Idle).
/// Returns 409 if Terminated or Running.
pub async fn restart_cell(
    State(state): State<Arc<AppState>>,
    Path(id_str): Path<String>,
) -> Result<(StatusCode, Json<serde_json::Value>), ApiError> {
    let cell_id = parse_cell_id(&id_str)?;
    let cell = state
        .cell_registry
        .get(&cell_id)
        .await
        .map_err(ApiError::from)?;
    match cell.status {
        CellStatus::Terminated => {
            return Err(ApiError::conflict("cannot restart a Terminated cell"))
        }
        CellStatus::Running => {
            return Err(ApiError::conflict(
                "cell is Running — wait for it to become Idle",
            ))
        }
        _ => {}
    }
    state
        .cell_registry
        .update_status(&cell_id, CellStatus::Idle)
        .await
        .map_err(ApiError::from)?;
    Ok((
        StatusCode::OK,
        Json(json!({ "cell_id": id_str, "status": "Idle" })),
    ))
}

/// `POST /cells/:id/terminate`
///
/// Admin endpoint: terminate a cell (terminal state — irreversible).
pub async fn terminate_cell(
    State(state): State<Arc<AppState>>,
    Path(id_str): Path<String>,
) -> Result<(StatusCode, Json<serde_json::Value>), ApiError> {
    let cell_id = parse_cell_id(&id_str)?;
    // Verify cell exists (terminate is idempotent).
    state
        .cell_registry
        .get(&cell_id)
        .await
        .map_err(ApiError::from)?;
    state
        .cell_registry
        .update_status(&cell_id, CellStatus::Terminated)
        .await
        .map_err(ApiError::from)?;
    Ok((
        StatusCode::OK,
        Json(json!({ "cell_id": id_str, "status": "Terminated" })),
    ))
}

// ── Helpers ───────────────────────────────────────────────────────────────────

/// `GET /cells/:id/policy`
///
/// Returns the current policy for a cell.
pub async fn get_cell_policy(
    State(state): State<Arc<AppState>>,
    Path(id_str): Path<String>,
) -> Result<Json<Policy>, ApiError> {
    let cell_id = parse_cell_id(&id_str)?;
    let cell = state
        .cell_registry
        .get(&cell_id)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(cell.policy))
}

/// `PUT /cells/:id/policy`
///
/// Replace a cell's policy with a new one derived from the provided `PolicySpec`.
/// Computes a new content-addressed digest. Old audit receipts remain valid
/// (they reference the old policy_digest, which is still verifiable).
pub async fn update_cell_policy(
    State(state): State<Arc<AppState>>,
    Path(id_str): Path<String>,
    Json(spec): Json<PolicySpec>,
) -> Result<Json<Policy>, ApiError> {
    let cell_id = parse_cell_id(&id_str)?;
    // Verify cell exists and is not Terminated.
    let cell = state
        .cell_registry
        .get(&cell_id)
        .await
        .map_err(ApiError::from)?;
    if matches!(cell.status, CellStatus::Terminated) {
        return Err(ApiError::conflict(
            "cannot update policy of a Terminated cell",
        ));
    }

    let new_policy = Policy::new(spec)
        .map_err(|e| ApiError::bad_request(format!("invalid policy spec: {e}")))?;

    state
        .cell_registry
        .update_policy(&cell_id, new_policy.clone())
        .await
        .map_err(ApiError::from)?;

    Ok(Json(new_policy))
}

fn parse_cell_id(s: &str) -> Result<CellId, ApiError> {
    let uuid = uuid::Uuid::parse_str(s)
        .map_err(|_| ApiError::bad_request(format!("invalid cell id: '{s}'")))?;
    Ok(CellId(uuid))
}
