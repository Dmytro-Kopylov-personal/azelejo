use axum::{extract::State, Json};
use azulejos_core::snapshot::SnapshotId;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use uuid::Uuid;

use crate::handlers::ApiError;
use crate::handlers::tick::{run_tick_inner, TickResponse};
use crate::state::AppState;

/// Maximum number of ticks that a single replay request may execute.
/// Prevents runaway requests from holding the tick lock indefinitely.
const MAX_REPLAY_STEPS: u64 = 100;

// ── Request / Response types ──────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct ReplayRequest {
    /// UUID of the snapshot to restore before replaying.
    pub snapshot_id: Uuid,
    /// Number of ticks to execute after restoring the snapshot. Default: 1.
    #[serde(default = "default_steps")]
    pub steps: u64,
}

fn default_steps() -> u64 {
    1
}

#[derive(Debug, Serialize)]
pub struct ReplayResponse {
    /// The snapshot that was restored.
    pub snapshot_id: Uuid,
    /// Epoch value in the snapshot (before any replay ticks).
    pub started_at_epoch: u64,
    /// Number of ticks requested.
    pub steps_requested: u64,
    /// Number of ticks actually completed (may be less than `steps_requested`
    /// if an error occurred mid-replay).
    pub completed_steps: u64,
    /// Epoch after the last completed tick.
    pub final_epoch: u64,
    /// Per-tick results in execution order.
    pub tick_results: Vec<TickResponse>,
}

// ── Handler ───────────────────────────────────────────────────────────────────

/// `POST /replay`
///
/// **Destructive operation** — restores the runtime to a snapshot and
/// re-executes N ticks from that point. Any state that existed before this
/// call is overwritten by the restored snapshot.
///
/// The tick lock is acquired exclusively for the duration of the entire
/// replay, preventing concurrent ticks or other snapshot operations.
///
/// Audit log entries are **not** written during replay to avoid polluting
/// the live audit trail with synthetic replay history.
///
/// Returns `404` if the snapshot does not exist.
/// Returns `400` if `steps` is 0 or exceeds the maximum (100).
/// Returns `423 Locked` if a tick or other replay is already in progress.
pub async fn replay(
    State(state): State<Arc<AppState>>,
    Json(req): Json<ReplayRequest>,
) -> Result<Json<ReplayResponse>, ApiError> {
    // Validate steps before acquiring any locks.
    if req.steps == 0 {
        return Err(ApiError::bad_request("steps must be at least 1"));
    }
    if req.steps > MAX_REPLAY_STEPS {
        return Err(ApiError::bad_request(format!(
            "steps {steps} exceeds maximum {MAX_REPLAY_STEPS}",
            steps = req.steps
        )));
    }

    // Acquire tick lock for the whole replay — no concurrent ticks allowed.
    let _tick_guard = state
        .tick_lock
        .try_lock()
        .map_err(|_| ApiError::locked("a tick or replay is already in progress"))?;

    // Fetch and restore the snapshot.
    let id = SnapshotId(req.snapshot_id);
    let snapshot = state
        .snapshot_store
        .get(&id)
        .await
        .map_err(ApiError::from)?;

    let started_at_epoch = snapshot.epoch;

    state
        .cell_registry
        .restore_all(snapshot.cells.clone())
        .await
        .map_err(ApiError::from)?;

    state
        .state_store
        .restore_all(snapshot.cell_states.clone())
        .await
        .map_err(ApiError::from)?;

    state
        .graph
        .restore_all(snapshot.graph_nodes.clone(), snapshot.edges.clone())
        .await
        .map_err(ApiError::from)?;

    state
        .messaging
        .restore_mailboxes(snapshot.mailboxes.clone())
        .await
        .map_err(ApiError::from)?;

    state.epoch.store(snapshot.epoch, Ordering::SeqCst);

    tracing::info!(
        snapshot_id = %id,
        epoch = snapshot.epoch,
        steps = req.steps,
        "replay started"
    );

    // Execute ticks — stop on first error, record how many completed.
    let mut tick_results = Vec::with_capacity(req.steps as usize);
    for step in 0..req.steps {
        match run_tick_inner(&state, false).await {
            Ok(result) => tick_results.push(result),
            Err(e) => {
                tracing::warn!(
                    snapshot_id = %id,
                    completed_steps = step,
                    error = %e,
                    "replay aborted at step {step}"
                );
                let final_epoch = state.epoch.load(Ordering::SeqCst);
                return Ok(Json(ReplayResponse {
                    snapshot_id: req.snapshot_id,
                    started_at_epoch,
                    steps_requested: req.steps,
                    completed_steps: step,
                    final_epoch,
                    tick_results,
                }));
            }
        }
    }

    let final_epoch = state.epoch.load(Ordering::SeqCst);
    tracing::info!(
        snapshot_id = %id,
        started_at_epoch,
        final_epoch,
        completed_steps = tick_results.len(),
        "replay completed"
    );

    Ok(Json(ReplayResponse {
        snapshot_id: req.snapshot_id,
        started_at_epoch,
        steps_requested: req.steps,
        completed_steps: tick_results.len() as u64,
        final_epoch,
        tick_results,
    }))
}
