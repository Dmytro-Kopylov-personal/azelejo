use std::sync::Arc;

use axum::{extract::State, http::StatusCode, Json};
use azulejos_core::ids::{CellId, TraceId};
use azulejos_core::policy::{Policy, PolicySpec, StatePermissions};
use azulejos_core::state::PatchOp;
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
    /// Whether the number of emitted messages differs.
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

/// Execute one tick transition for `cell_id` under the given `policy` without
/// mutating any state, draining any mailbox, or writing to the audit log.
///
/// Returns `(status_string, allowed_op_keys, emitted_count)`.
async fn run_cell_dry(
    state: &Arc<AppState>,
    cell_id: &CellId,
    policy: &Policy,
) -> Result<(String, Vec<String>, usize), ApiError> {
    // Load cell registration (needed for module_id).
    let cell = state
        .cell_registry
        .get(cell_id)
        .await
        .map_err(ApiError::from)?;

    // Load WASM bytes.
    let module_bytes = state
        .module_store
        .load(&cell.module_id)
        .await
        .map_err(ApiError::from)?;

    // Load current state (read-only — no revision claim).
    let current_state = state
        .state_store
        .load(cell_id)
        .await
        .map_err(ApiError::from)?;
    let expected_revision = current_state.revision;

    // Peek mailbox without consuming — non-destructive preview.
    let messages = state
        .messaging
        .mailbox_snapshot(cell_id)
        .await
        .unwrap_or_default();

    let epoch = state.epoch.load(Ordering::SeqCst);

    let transition_input = TransitionInput {
        cell_id: cell_id.clone(),
        state_revision_expected: expected_revision,
        state: current_state,
        policy: policy.clone(),
        messages,
        invocation: None,
        tick: Some(TickPayload { epoch }),
        context: ExecutionContext {
            trace_id: TraceId::new(),
            parent_transition_id: None,
            triggered_at: Utc::now(),
        },
    };

    let result = state
        .runtime
        .execute(transition_input, &module_bytes)
        .await
        .map_err(ApiError::from)?;

    let emitted_count = result.emitted.len();

    // Mirror the policy-filter logic from tick.rs: check whether any state-write
    // op would be blocked by this policy.
    let effective_permission = |key: &str| -> &StatePermissions {
        policy
            .state_key_permissions
            .iter()
            .find(|p| p.key == key)
            .map(|p| &p.permission)
            .unwrap_or(&policy.state_permissions)
    };

    fn op_key(op: &PatchOp) -> &str {
        match op {
            PatchOp::Set { key, .. } => key.as_str(),
            PatchOp::Delete { key } => key.as_str(),
            PatchOp::Increment { key, .. } => key.as_str(),
            PatchOp::Append { key, .. } => key.as_str(),
        }
    }

    let (final_status, allowed_ops) = if result.status == TransitionStatus::Ok {
        let write_blocked = result.state_patch.ops.iter().any(|op| {
            matches!(
                effective_permission(op_key(op)),
                StatePermissions::None | StatePermissions::Read
            )
        });

        if write_blocked {
            let failed = TransitionStatus::Failed {
                reason: "state write forbidden by policy".into(),
            };
            (failed, vec![])
        } else {
            // Collect the keys of ops that would be committed.
            let ops: Vec<String> = result
                .state_patch
                .ops
                .iter()
                .map(|op| op_key(op).to_owned())
                .collect();
            (result.status, ops)
        }
    } else {
        (result.status, vec![])
    };

    Ok((format!("{final_status:?}"), allowed_ops, emitted_count))
}

// ── Handler ───────────────────────────────────────────────────────────────────

/// `POST /simulate`
///
/// Run a single cell's tick under both its current policy (baseline) and a
/// caller-supplied variant policy, then diff the results.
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

    // Verify cell exists and retrieve its current policy.
    let cell = state
        .cell_registry
        .get(&cell_id)
        .await
        .map_err(ApiError::from)?;

    // Build variant policy from the provided spec.
    let variant_policy = Policy::new(req.policy_variant)
        .map_err(|e| ApiError::bad_request(format!("invalid policy spec: {e}")))?;

    // Run baseline (cell's current policy).
    let (baseline_status, baseline_ops, baseline_msg_count) =
        run_cell_dry(&state, &cell_id, &cell.policy).await?;

    // Run variant (caller-supplied policy).
    let (variant_status, variant_ops, variant_msg_count) =
        run_cell_dry(&state, &cell_id, &variant_policy).await?;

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
