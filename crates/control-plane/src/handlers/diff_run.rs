use axum::{extract::State, Json};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use uuid::Uuid;

use azulejos_core::cell::CellStatus;
use azulejos_core::ids::{CellId, TraceId};
use azulejos_core::message::DropReason;
use azulejos_core::policy::PolicySpec;
use azulejos_core::simulation::{
    CellEpochResult, DroppedMessage, FailureScenario, TickEpochRecord,
};
use azulejos_core::snapshot::SnapshotId;
use azulejos_core::transition::{ExecutionContext, TickPayload, TransitionInput, TransitionStatus};
use chrono::Utc;
use graph::GraphStore as _;
use messaging::MessagingLayer as _;
use state_store::{CellRegistry as _, StateStore as _};

use crate::handlers::ApiError;
use crate::state::AppState;

// ── Request / Response types ──────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct DiffRunRequest {
    pub snapshot_id: String,
    /// Number of ticks to run on each branch (1–20).
    pub steps: u32,
    /// Optional variant configuration (omit for a pure baseline vs baseline comparison).
    #[serde(default)]
    pub variant: VariantConfig,
}

#[derive(Debug, Default, Deserialize)]
pub struct VariantConfig {
    /// IDs of registered failure scenarios to activate in the variant branch.
    #[serde(default)]
    pub scenario_ids: Vec<String>,
    /// Per-cell policy overrides for the variant branch.
    #[serde(default)]
    pub policy_overrides: HashMap<String, PolicySpec>,
}

#[derive(Debug, Serialize)]
pub struct DiffRunResult {
    pub baseline_epochs: Vec<TickEpochRecord>,
    pub variant_epochs: Vec<TickEpochRecord>,
    pub epoch_diffs: Vec<EpochDiff>,
}

#[derive(Debug, Serialize)]
pub struct EpochDiff {
    pub epoch: u64,
    /// Cell IDs where baseline and variant had different outcomes.
    pub cells_differing: Vec<String>,
    pub messages_dropped_baseline: u32,
    pub messages_dropped_variant: u32,
}

// ── Handler ───────────────────────────────────────────────────────────────────

/// `POST /diff-run`
pub async fn diff_run(
    State(state): State<Arc<AppState>>,
    Json(req): Json<DiffRunRequest>,
) -> Result<Json<DiffRunResult>, ApiError> {
    if req.steps == 0 || req.steps > 20 {
        return Err(ApiError::bad_request("steps must be between 1 and 20"));
    }

    // Parse snapshot ID (plain UUID string, matching the snapshot handler convention).
    let snap_id = Uuid::parse_str(&req.snapshot_id)
        .map(SnapshotId)
        .map_err(|_| ApiError::bad_request("invalid snapshot_id"))?;

    // Load snapshot.
    let snapshot = state
        .snapshot_store
        .get(&snap_id)
        .await
        .map_err(ApiError::from)?;

    // Resolve variant scenarios from the registered scenario store.
    let variant_scenarios: Vec<FailureScenario> = req
        .variant
        .scenario_ids
        .iter()
        .map(|sid| {
            let id = sid
                .parse::<azulejos_core::simulation::ScenarioId>()
                .map_err(|_| ApiError::bad_request("invalid scenario id in variant"))?;
            state
                .scenario_store
                .get(id)
                .map(|r| r.scenario)
                .ok_or_else(|| ApiError::not_found("scenario not found"))
        })
        .collect::<Result<Vec<_>, _>>()?;

    // Parse per-cell policy overrides (keys are UUID strings).
    let policy_overrides: HashMap<CellId, PolicySpec> = req
        .variant
        .policy_overrides
        .iter()
        .map(|(k, v)| {
            Uuid::parse_str(k)
                .map(|u| (CellId(u), v.clone()))
                .map_err(|_| ApiError::bad_request("invalid cell_id in policy_overrides"))
        })
        .collect::<Result<HashMap<_, _>, _>>()?;

    // Run baseline branch (no injected scenarios or overrides).
    let baseline_epochs = run_branch(
        Arc::clone(&state),
        &snapshot,
        req.steps,
        vec![],
        HashMap::new(),
    )
    .await?;

    // Run variant branch.
    let variant_epochs = run_branch(
        Arc::clone(&state),
        &snapshot,
        req.steps,
        variant_scenarios,
        policy_overrides,
    )
    .await?;

    let epoch_diffs = compute_diffs(&baseline_epochs, &variant_epochs);

    Ok(Json(DiffRunResult {
        baseline_epochs,
        variant_epochs,
        epoch_diffs,
    }))
}

// ── Branch execution ──────────────────────────────────────────────────────────

async fn run_branch(
    state: Arc<AppState>,
    snapshot: &azulejos_core::snapshot::Snapshot,
    steps: u32,
    scenarios: Vec<FailureScenario>,
    policy_overrides: HashMap<CellId, PolicySpec>,
) -> Result<Vec<TickEpochRecord>, ApiError> {
    // Restore snapshot into isolated in-memory stores.
    let branch_state_store = Arc::new(state_store::InMemoryStateStore::new());
    let branch_cell_registry = Arc::new(state_store::InMemoryCellRegistry::new());
    let branch_messaging = Arc::new(messaging::mailbox::InProcessMessaging::new());

    // Create an isolated in-memory SQLite graph for this branch.
    let conn =
        rusqlite::Connection::open_in_memory().map_err(|e| ApiError::internal(e.to_string()))?;
    graph::schema::apply_schema(&conn).map_err(|e| ApiError::internal(e.to_string()))?;
    let branch_graph =
        graph::store::SqlitePetgraphStore::new(Arc::new(std::sync::Mutex::new(conn)))
            .map_err(|e| ApiError::internal(e.to_string()))?;

    // Restore all subsystems from snapshot.
    branch_state_store
        .restore_all(snapshot.cell_states.clone())
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    branch_cell_registry
        .restore_all(snapshot.cells.clone())
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    branch_messaging
        .restore_mailboxes(snapshot.mailboxes.clone())
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    branch_graph
        .restore_all(snapshot.graph_nodes.clone(), snapshot.edges.clone())
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;

    // Apply policy overrides to the branch cell registry.
    for (cell_id, spec) in &policy_overrides {
        let policy = azulejos_core::policy::Policy::new(spec.clone())
            .map_err(|e| ApiError::bad_request(format!("invalid policy spec: {e}")))?;
        branch_cell_registry
            .update_policy(cell_id, policy)
            .await
            .map_err(ApiError::from)?;
    }

    // Compute topological execution order once — graph topology is fixed for all ticks.
    let ordered = branch_graph
        .topological_order()
        .await
        .map_err(|_| ApiError::conflict("graph contains a cycle"))?;
    let cell_order: Vec<CellId> = if ordered.is_empty() {
        branch_cell_registry
            .list()
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?
            .into_iter()
            .map(|c| c.id)
            .collect()
    } else {
        ordered
    };

    // Erase concrete types so they can be passed as trait objects.
    let branch_state_store: Arc<dyn state_store::StateStore> = branch_state_store;
    let branch_cell_registry: Arc<dyn state_store::CellRegistry> = branch_cell_registry;
    let branch_messaging: Arc<dyn messaging::MessagingLayer> = branch_messaging;

    // Epoch counter starts at snapshot epoch; each tick increments it.
    let branch_epoch = Arc::new(AtomicU64::new(snapshot.epoch));

    let mut scenarios = scenarios;
    let mut records = Vec::new();
    for _ in 0..steps {
        let record = run_one_branch_tick(
            Arc::clone(&state),
            Arc::clone(&branch_state_store),
            Arc::clone(&branch_cell_registry),
            Arc::clone(&branch_messaging),
            &cell_order,
            Arc::clone(&branch_epoch),
            &mut scenarios,
        )
        .await?;
        records.push(record);
    }

    Ok(records)
}

async fn run_one_branch_tick(
    state: Arc<AppState>,
    state_store: Arc<dyn state_store::StateStore>,
    cell_registry: Arc<dyn state_store::CellRegistry>,
    messaging: Arc<dyn messaging::MessagingLayer>,
    cell_order: &[CellId],
    epoch_counter: Arc<AtomicU64>,
    scenarios: &mut Vec<FailureScenario>,
) -> Result<TickEpochRecord, ApiError> {
    let epoch = epoch_counter.fetch_add(1, Ordering::SeqCst) + 1;
    let active_scenarios = scenarios.clone();

    let mut cell_results = Vec::new();
    let mut dropped_messages: Vec<DroppedMessage> = Vec::new();

    for cell_id in cell_order {
        // CellSuspend scenarios pause execution for the configured TTL and
        // then restore the cell to Idle once the TTL expires.
        if let Some(suspend_scenario) = active_scenarios.iter().find(|s| {
            matches!(
                s,
                FailureScenario::CellSuspend { cell_id: cid, .. } if *cid == *cell_id
            )
        }) {
            let is_terminated = cell_registry
                .get(cell_id)
                .await
                .is_ok_and(|c| c.status == CellStatus::Terminated);
            let expires_now = matches!(
                suspend_scenario,
                FailureScenario::CellSuspend {
                    remaining_ticks: 1,
                    ..
                }
            );
            if !is_terminated {
                let _ = cell_registry
                    .update_status(cell_id, CellStatus::Suspended)
                    .await;
                if expires_now {
                    let _ = cell_registry.update_status(cell_id, CellStatus::Idle).await;
                }
            }
            cell_results.push(CellEpochResult {
                cell_id: cell_id.0.to_string(),
                skipped: true,
                failed: false,
                transition_id: None,
            });
            continue;
        }

        // Attempt to claim the cell as Running; skip if not Idle.
        if cell_registry.try_claim_running(cell_id).await.is_err() {
            cell_results.push(CellEpochResult {
                cell_id: cell_id.0.to_string(),
                skipped: true,
                failed: false,
                transition_id: None,
            });
            continue;
        }

        // Load cell metadata.
        let cell = match cell_registry.get(cell_id).await {
            Ok(c) => c,
            Err(e) => {
                let _ = cell_registry.update_status(cell_id, CellStatus::Idle).await;
                return Err(ApiError::from(e));
            }
        };

        // Check CellFault scenario — inject failure without running WASM.
        let has_fault = scenarios.iter().any(|s| {
            if let FailureScenario::CellFault { cell_id: cid, .. } = s {
                cid == cell_id
            } else {
                false
            }
        });
        if has_fault {
            let _ = cell_registry.update_status(cell_id, CellStatus::Idle).await;
            cell_results.push(CellEpochResult {
                cell_id: cell_id.0.to_string(),
                skipped: false,
                failed: true,
                transition_id: None,
            });
            continue;
        }

        // Load cell state.
        let cell_state = match state_store.load(cell_id).await {
            Ok(s) => s,
            Err(e) => {
                let _ = cell_registry.update_status(cell_id, CellStatus::Idle).await;
                return Err(ApiError::from(e));
            }
        };
        let expected_revision = cell_state.revision;

        // Drain mailbox.
        let messages = messaging.consume_all(cell_id).await.unwrap_or_default();

        // Load WASM bytes from the shared module store.
        let wasm_bytes = match state.module_store.load(&cell.module_id).await {
            Ok(b) => b,
            Err(e) => {
                let _ = cell_registry.update_status(cell_id, CellStatus::Idle).await;
                return Err(ApiError::from(e));
            }
        };

        // Apply FuelReduction scenario.
        let mut policy = cell.policy.clone();
        if let Some(factor) = scenarios.iter().find_map(|s| {
            if let FailureScenario::FuelReduction {
                cell_id: cid,
                factor,
            } = s
            {
                if cid == cell_id {
                    Some(*factor)
                } else {
                    None
                }
            } else {
                None
            }
        }) {
            policy.fuel_limit = ((policy.fuel_limit as f64) * factor).max(1.0) as u64;
        }

        let input = TransitionInput {
            cell_id: cell_id.clone(),
            state_revision_expected: expected_revision,
            state: cell_state,
            policy,
            messages,
            invocation: None,
            tick: Some(TickPayload { epoch }),
            context: ExecutionContext {
                trace_id: TraceId::new(),
                parent_transition_id: None,
                triggered_at: Utc::now(),
            },
        };

        let exec_result = state.runtime.execute(input, &wasm_bytes).await;

        let failed = match &exec_result {
            Err(_) => true,
            Ok(r) => r.status != TransitionStatus::Ok,
        };

        if let Ok(result) = exec_result {
            // Commit state on success.
            if result.status == TransitionStatus::Ok {
                let _ = state_store
                    .commit(
                        cell_id,
                        result.state_patch,
                        expected_revision,
                        result.transition_id,
                    )
                    .await;
            }

            // Route outgoing messages, applying MessageDrop scenario.
            for msg in &result.emitted {
                let should_drop = scenarios.iter().any(|s| {
                    if let FailureScenario::MessageDrop {
                        cell_id: opt_cid,
                        channel_id: opt_ch,
                    } = s
                    {
                        let cell_match = opt_cid.as_ref().is_none_or(|cid| cid == &msg.from);
                        let chan_match = opt_ch.as_ref().is_none_or(|ch| ch == &msg.channel_id);
                        cell_match && chan_match
                    } else {
                        false
                    }
                });

                if should_drop {
                    dropped_messages.push(DroppedMessage {
                        cell_id: msg.from.clone(),
                        channel_id: msg.channel_id.clone(),
                        reason: DropReason::PolicyDenied,
                    });
                } else {
                    let _ = messaging.publish(msg.clone()).await;
                }
            }
        }

        let _ = cell_registry.update_status(cell_id, CellStatus::Idle).await;

        cell_results.push(CellEpochResult {
            cell_id: cell_id.0.to_string(),
            skipped: false,
            failed,
            transition_id: None,
        });
    }

    scenarios.retain_mut(|scenario| match scenario {
        FailureScenario::CellFault {
            remaining_ticks, ..
        }
        | FailureScenario::CellSuspend {
            remaining_ticks, ..
        } => {
            *remaining_ticks = remaining_ticks.saturating_sub(1);
            *remaining_ticks > 0
        }
        FailureScenario::MailboxFlood { .. } => false,
        FailureScenario::MessageDrop { .. } | FailureScenario::FuelReduction { .. } => true,
    });

    Ok(TickEpochRecord {
        epoch,
        cell_results,
        dropped_messages,
    })
}

// ── Diff computation ──────────────────────────────────────────────────────────

fn compute_diffs(baseline: &[TickEpochRecord], variant: &[TickEpochRecord]) -> Vec<EpochDiff> {
    baseline
        .iter()
        .zip(variant.iter())
        .map(|(b, v)| {
            let mut cells_differing = Vec::new();
            for br in &b.cell_results {
                if let Some(vr) = v.cell_results.iter().find(|r| r.cell_id == br.cell_id) {
                    if br.skipped != vr.skipped || br.failed != vr.failed {
                        cells_differing.push(br.cell_id.clone());
                    }
                }
            }
            EpochDiff {
                epoch: b.epoch,
                cells_differing,
                messages_dropped_baseline: b.dropped_messages.len() as u32,
                messages_dropped_variant: v.dropped_messages.len() as u32,
            }
        })
        .collect()
}
