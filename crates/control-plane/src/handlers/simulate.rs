use std::sync::Arc;

use axum::{extract::State, http::StatusCode, Json};
use azulejos_core::ids::{CellId, TraceId};
use azulejos_core::policy::{Policy, PolicySpec};
use azulejos_core::state::{CellState, PatchOp};
use azulejos_core::transition::{ExecutionContext, TickPayload, TransitionInput, TransitionStatus};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::sync::atomic::Ordering;
use uuid::Uuid;

use crate::handlers::ApiError;
use crate::state::AppState;

// ── Request / Response types ──────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct SimulateRequest {
    pub cell_id: Uuid,
    pub policy_variant: PolicySpec,
    /// Number of steps to simulate (1–10). Default 1.
    #[serde(default = "default_steps")]
    pub steps: u64,
}

fn default_steps() -> u64 {
    1
}

#[derive(Debug, Serialize)]
pub struct PolicyDiff {
    /// State-patch op keys allowed in baseline but blocked in variant.
    pub dropped_in_variant: Vec<String>,
    /// State-patch op keys allowed in variant but blocked in baseline.
    pub dropped_in_baseline: Vec<String>,
    /// Whether the final status strings differ between the two runs.
    pub status_differs: bool,
    /// Whether the number of permitted emitted messages differs.
    pub message_count_differs: bool,
}

#[derive(Debug, Serialize)]
pub struct SimulateResponse {
    pub cell_id: String,
    pub steps: u64,
    pub baseline_status: String,
    pub variant_status: String,
    pub diff: PolicyDiff,
}

// ── Dry-run helper ────────────────────────────────────────────────────────────

fn op_key(op: &PatchOp) -> &str {
    match op {
        PatchOp::Set { key, .. } => key.as_str(),
        PatchOp::Delete { key } => key.as_str(),
        PatchOp::Increment { key, .. } => key.as_str(),
        PatchOp::Append { key, .. } => key.as_str(),
    }
}

struct DryRunSnapshot<'a> {
    cell_id: &'a CellId,
    module_bytes: &'a [u8],
    initial_state: &'a CellState,
    initial_messages: &'a [azulejos_core::message::Message],
    base_epoch: u64,
}

/// Simulate `steps` consecutive ticks for `cell_id` under `policy` against an
/// isolated state/mailbox snapshot without mutating live state or audit records.
///
/// Returns `(final_status_string, allowed_op_keys, permitted_emitted_count)`.
async fn run_cell_dry(
    state: &Arc<AppState>,
    snap: &DryRunSnapshot<'_>,
    policy: &Policy,
    steps: u64,
) -> Result<(String, Vec<String>, usize), ApiError> {
    let mut sim_state = snap.initial_state.clone();
    let mut pending_messages = snap.initial_messages.to_vec();
    let mut allowed_ops = Vec::new();
    let mut total_emitted_allowed = 0usize;
    let mut last_status = TransitionStatus::Ok;

    for step in 1..=steps {
        let state_before_data = sim_state.data.clone();
        let inbox = std::mem::take(&mut pending_messages);

        let transition_input = TransitionInput {
            cell_id: snap.cell_id.clone(),
            state_revision_expected: sim_state.revision,
            state: sim_state.clone(),
            policy: policy.clone(),
            messages: inbox,
            invocation: None,
            tick: Some(TickPayload {
                epoch: snap.base_epoch.saturating_add(step),
            }),
            context: ExecutionContext {
                trace_id: TraceId::new(),
                parent_transition_id: None,
                triggered_at: Utc::now(),
            },
        };

        let result = state
            .runtime
            .execute(transition_input, snap.module_bytes)
            .await
            .map_err(ApiError::from)?;

        // Count only emitted messages permitted by sender channel policy.
        for msg in &result.emitted {
            let send_ok = state
                .policy_engine
                .check_channel_send(policy, &msg.channel_id)
                .await
                .unwrap_or(false);
            if send_ok {
                total_emitted_allowed += 1;
            }
        }

        if result.status == TransitionStatus::Ok {
            if let Some(reason) = crate::handlers::check_state_write_policy(
                policy,
                &state_before_data,
                &result.state_patch,
            ) {
                last_status = TransitionStatus::Failed { reason };
            } else {
                for op in &result.state_patch.ops {
                    allowed_ops.push(op_key(op).to_owned());
                }
                match result.state_patch.apply_to_data(&state_before_data) {
                    Ok(next_data) => {
                        sim_state.data = next_data;
                        sim_state.revision = sim_state.revision.saturating_add(1);
                        last_status = TransitionStatus::Ok;
                    }
                    Err(e) => {
                        last_status = TransitionStatus::Failed {
                            reason: e.to_string(),
                        };
                    }
                }
            }
        } else {
            last_status = result.status;
        }
    }

    Ok((
        format!("{last_status:?}"),
        allowed_ops,
        total_emitted_allowed,
    ))
}

// ── Handler ───────────────────────────────────────────────────────────────────

/// `POST /simulate`
///
/// Simulate `steps` (1–10) transitions for a single cell under both its current
/// policy (baseline) and a caller-supplied variant policy against the same
/// initial snapshot, then diff the results.
///
/// Read-only: no state is mutated, no audit entries are written, and the
/// cell's mailbox is peeked but not drained.
pub async fn simulate(
    State(state): State<Arc<AppState>>,
    Json(req): Json<SimulateRequest>,
) -> Result<(StatusCode, Json<SimulateResponse>), ApiError> {
    if req.steps == 0 {
        return Err(ApiError::bad_request("steps must be >= 1"));
    }
    if req.steps > 10 {
        return Err(ApiError::bad_request("steps must be <= 10"));
    }

    let cell_id = CellId(req.cell_id);

    // Snapshot cell, module bytes, state, mailbox, and epoch once so baseline
    // and variant observe identical starting conditions.
    let cell = state
        .cell_registry
        .get(&cell_id)
        .await
        .map_err(ApiError::from)?;
    let module_bytes = state
        .module_store
        .load(&cell.module_id)
        .await
        .map_err(ApiError::from)?;
    let initial_state = state
        .state_store
        .load(&cell_id)
        .await
        .map_err(ApiError::from)?;
    let initial_messages = state
        .messaging
        .mailbox_snapshot(&cell_id)
        .await
        .unwrap_or_default();
    let base_epoch = state.epoch.load(Ordering::SeqCst);

    // Build variant policy from the provided spec.
    let variant_policy = Policy::new(req.policy_variant)
        .map_err(|e| ApiError::bad_request(format!("invalid policy spec: {e}")))?;

    let snap = DryRunSnapshot {
        cell_id: &cell_id,
        module_bytes: &module_bytes,
        initial_state: &initial_state,
        initial_messages: &initial_messages,
        base_epoch,
    };

    // Run baseline (cell's current policy).
    let (baseline_status, baseline_ops, baseline_msg_count) =
        run_cell_dry(&state, &snap, &cell.policy, req.steps).await?;

    // Run variant (caller-supplied policy).
    let (variant_status, variant_ops, variant_msg_count) =
        run_cell_dry(&state, &snap, &variant_policy, req.steps).await?;

    // Compute diff.
    let baseline_set: std::collections::HashSet<String> = baseline_ops.into_iter().collect();
    let variant_set: std::collections::HashSet<String> = variant_ops.into_iter().collect();

    let mut dropped_in_variant: Vec<String> =
        baseline_set.difference(&variant_set).cloned().collect();
    dropped_in_variant.sort();

    let mut dropped_in_baseline: Vec<String> =
        variant_set.difference(&baseline_set).cloned().collect();
    dropped_in_baseline.sort();

    let diff = PolicyDiff {
        dropped_in_variant,
        dropped_in_baseline,
        status_differs: baseline_status != variant_status,
        message_count_differs: baseline_msg_count != variant_msg_count,
    };

    Ok((
        StatusCode::OK,
        Json(SimulateResponse {
            cell_id: req.cell_id.to_string(),
            steps: req.steps,
            baseline_status,
            variant_status,
            diff,
        }),
    ))
}
