use axum::{extract::State, Json};
use azulejos_core::cell::CellStatus;
use azulejos_core::graph::{EdgeKind, NodeRole};
use azulejos_core::ids::{ChannelId, ContentDigest, TraceId};
use azulejos_core::message::{DropReason, MessageDeliveryStatus, MessageOutcome};
use azulejos_core::receipt::Receipt;
use azulejos_core::transition::{ExecutionContext, TickPayload, TransitionInput, TransitionStatus};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use crate::handlers::ApiError;
use crate::state::AppState;

// ── Response types ─────────────────────────────────────────────────────────────

/// Per-cell outcome within a tick response.
#[derive(Debug, Serialize, Deserialize)]
pub struct CellTickResult {
    pub cell_id: String,
    /// Null when the cell was skipped (not Idle at tick time).
    pub transition_id: Option<String>,
    pub status: String,
    /// True if the cell was skipped because it was not Idle at tick time.
    pub skipped: bool,
}

/// Response body for `POST /tick`.
#[derive(Debug, Serialize, Deserialize)]
pub struct TickResponse {
    /// The epoch that was just executed.
    pub epoch: u64,
    /// Per-cell results in topological execution order.
    pub results: Vec<CellTickResult>,
}

// ── Handler ───────────────────────────────────────────────────────────────────

/// `POST /tick`
///
/// Advances the global epoch by one and executes all currently-Idle cells in
/// topological order (sources before sinks).
///
/// Cells that are not Idle (Running, Terminated, Suspended) are skipped and
/// recorded in the response with `skipped: true`.
///
/// Returns `409 Conflict` if the graph contains a cycle (tick requires a DAG).
/// Returns `423 Locked` if another tick is already in progress.
pub async fn advance_tick(
    State(state): State<Arc<AppState>>,
) -> Result<Json<TickResponse>, ApiError> {
    // Serialise concurrent ticks: only one epoch may execute at a time.
    // `try_lock` returns an error immediately if another tick holds the lock,
    // which becomes a 423 Locked response rather than queuing up a flood of ticks.
    let _tick_guard = state
        .tick_lock
        .try_lock()
        .map_err(|_| ApiError::locked("another tick is already in progress"))?;
    run_tick_inner(&state, true).await.map(Json)
}

// ── Core tick logic ───────────────────────────────────────────────────────────

/// Executes one tick: increments epoch, runs all Idle cells in topo order.
///
/// `record_audit` — when `false`, transitions are executed but receipts are
/// NOT written to the audit log. Used by the replay engine to avoid polluting
/// the live audit trail with synthetic replay history.
///
/// **Callers must hold `tick_lock` before calling this function.**
pub(crate) async fn run_tick_inner(
    state: &Arc<AppState>,
    record_audit: bool,
) -> Result<TickResponse, ApiError> {
    // Resolve canonical execution order BEFORE incrementing epoch so a cycle
    // (409 Conflict) never leaks an epoch number.
    let ordered_cell_ids = state
        .graph
        .topological_order()
        .await
        .map_err(ApiError::from)?;

    // If the graph has no nodes (e.g., fresh instance), list all registered cells
    // in canonical CellId order as a fallback.
    let cell_ids = if ordered_cell_ids.is_empty() {
        let mut ids: Vec<_> = state
            .cell_registry
            .list()
            .await
            .map_err(ApiError::from)?
            .into_iter()
            .map(|c| c.id)
            .collect();
        ids.sort_by_key(|id| id.0);
        ids
    } else {
        ordered_cell_ids
    };

    // Atomically increment epoch — this is the epoch we are now executing.
    let epoch = state.epoch.fetch_add(1, Ordering::SeqCst) + 1;

    // Snapshot active scenarios for this tick (deterministic — no mid-tick mutations).
    let active_scenarios = state.scenario_store.all_active();
    // Collect dropped messages during this tick for the history record.
    let mut dropped_this_tick: Vec<azulejos_core::simulation::DroppedMessage> = Vec::new();

    let mut results = Vec::with_capacity(cell_ids.len());
    let tick_payload = TickPayload { epoch };

    // Apply MailboxFlood scenarios: inject synthetic messages bounded by recipient capacity.
    const MAX_MAILBOX_FLOOD: u32 = 10_000;
    for scen in &active_scenarios {
        if let azulejos_core::simulation::FailureScenario::MailboxFlood {
            cell_id,
            channel_id,
            count,
        } = &scen.scenario
        {
            if let Ok(target) = state.cell_registry.get(cell_id).await {
                if target.role != NodeRole::Sensor && target.status != CellStatus::Terminated {
                    let bounded_count = (*count).min(MAX_MAILBOX_FLOOD);
                    for _ in 0..bounded_count {
                        let synthetic = azulejos_core::message::Message {
                            id: azulejos_core::ids::MessageId(uuid::Uuid::new_v4()),
                            channel_id: channel_id.clone(),
                            from: cell_id.clone(),
                            to: cell_id.clone(),
                            payload: vec![],
                            headers: std::collections::BTreeMap::new(),
                            trace_id: TraceId(uuid::Uuid::new_v4()),
                            parent_transition_id: None,
                            timestamp: chrono::Utc::now(),
                        };
                        let outcome = state
                            .messaging
                            .publish_bounded(synthetic, target.policy.mailbox_capacity)
                            .await;
                        if matches!(
                            outcome,
                            Ok(MessageOutcome {
                                status: MessageDeliveryStatus::Dropped(DropReason::MailboxFull),
                                ..
                            })
                        ) {
                            break;
                        }
                    }
                }
            }
            state.scenario_store.remove_mailbox_floods(cell_id);
        }
    }

    for cell_id in cell_ids {
        // Apply CellSuspend scenarios before claiming execution:
        // the cell is forced into Suspended for the duration and resumes once
        // the scenario TTL reaches zero.
        if let Some(suspend_scenario) = active_scenarios.iter().find(|s| {
            matches!(
                &s.scenario,
                azulejos_core::simulation::FailureScenario::CellSuspend { cell_id: cid, .. }
                    if cid == &cell_id
            )
        }) {
            let is_terminated = state
                .cell_registry
                .get(&cell_id)
                .await
                .is_ok_and(|c| c.status == CellStatus::Terminated);
            let expires_now = matches!(
                &suspend_scenario.scenario,
                azulejos_core::simulation::FailureScenario::CellSuspend {
                    remaining_ticks: 1,
                    ..
                }
            );
            state
                .scenario_store
                .decrement_cell_suspend(suspend_scenario.id);
            if !is_terminated {
                let _ = state
                    .cell_registry
                    .update_status(&cell_id, CellStatus::Suspended)
                    .await;
                if expires_now {
                    let _ = state
                        .cell_registry
                        .update_status(&cell_id, CellStatus::Idle)
                        .await;
                }
            }
            results.push(CellTickResult {
                cell_id: cell_id.0.to_string(),
                transition_id: None,
                status: "Skipped".into(),
                skipped: true,
            });
            continue;
        }

        // Attempt to claim the cell as Running. If it is not Idle, skip it.
        if state
            .cell_registry
            .try_claim_running(&cell_id)
            .await
            .is_err()
        {
            results.push(CellTickResult {
                cell_id: cell_id.0.to_string(),
                transition_id: None,
                status: "Skipped".into(),
                skipped: true,
            });
            continue;
        }

        // Check CellFault scenarios for this cell.
        let fault_scenario = active_scenarios.iter().find(|s| {
            matches!(&s.scenario, azulejos_core::simulation::FailureScenario::CellFault { cell_id: cid, .. } if cid == &cell_id)
        });
        if let Some(fault) = fault_scenario {
            state.scenario_store.decrement_cell_fault(fault.id);
            let _ = state.cell_registry.release_running(&cell_id).await;
            suspend_lifecycle_coupled_dependents(state, &cell_id).await;
            results.push(CellTickResult {
                cell_id: cell_id.0.to_string(),
                transition_id: None,
                status: "Failed".to_string(),
                skipped: false,
            });
            continue;
        }

        // Load cell and its state.
        let cell = match state.cell_registry.get(&cell_id).await {
            Ok(c) => c,
            Err(e) => {
                let _ = state.cell_registry.release_running(&cell_id).await;
                return Err(ApiError::from(e));
            }
        };

        let current_state = match state.state_store.load(&cell_id).await {
            Ok(s) => s,
            Err(e) => {
                let _ = state.cell_registry.release_running(&cell_id).await;
                return Err(ApiError::from(e));
            }
        };
        let expected_revision = current_state.revision;

        let wasm_bytes = match state.module_store.load(&cell.module_id).await {
            Ok(b) => b,
            Err(e) => {
                let _ = state.cell_registry.release_running(&cell_id).await;
                return Err(ApiError::from(e));
            }
        };

        let state_before_data = current_state.data.clone();

        // Drain all pending messages from this cell's mailbox before execution.
        let inbox = match state.messaging.consume_all(&cell_id).await {
            Ok(msgs) => msgs,
            Err(e) => {
                tracing::warn!(cell_id = %cell_id, error = %e, "failed to drain mailbox before tick");
                vec![]
            }
        };

        let mut transition_input = TransitionInput {
            cell_id: cell_id.clone(),
            state_revision_expected: expected_revision,
            state: current_state,
            policy: cell.policy.clone(),
            messages: inbox,
            invocation: None,
            tick: Some(tick_payload.clone()),
            context: ExecutionContext {
                trace_id: TraceId::new(),
                parent_transition_id: None,
                triggered_at: Utc::now(),
            },
        };

        // Apply FuelReduction scenario if active for this cell.
        let fuel_factor = active_scenarios
            .iter()
            .filter_map(|s| {
                if let azulejos_core::simulation::FailureScenario::FuelReduction {
                    cell_id: cid,
                    factor,
                } = &s.scenario
                {
                    if cid == &cell_id {
                        Some(*factor)
                    } else {
                        None
                    }
                } else {
                    None
                }
            })
            .next();
        if let Some(factor) = fuel_factor {
            transition_input.policy.fuel_limit =
                ((transition_input.policy.fuel_limit as f64) * factor).max(1.0) as u64;
        }

        let exec_result = state.runtime.execute(transition_input, &wasm_bytes).await;

        let mut result = match exec_result {
            Ok(r) => r,
            Err(e) => {
                let _ = state.cell_registry.release_running(&cell_id).await;
                suspend_lifecycle_coupled_dependents(state, &cell_id).await;
                tracing::error!(cell_id = %cell_id, epoch = epoch, error = %e, "tick execution error");
                results.push(CellTickResult {
                    cell_id: cell_id.0.to_string(),
                    transition_id: None,
                    status: format!("Error: {e}"),
                    skipped: false,
                });
                continue;
            }
        };

        if result.status == TransitionStatus::Ok {
            // Enforce state_permissions, per-key state_key_permissions, and StateWriteGuard.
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
                result.state_patch = azulejos_core::state::StatePatch::empty();
                result.status = TransitionStatus::Failed { reason };
            }
        }

        if result.status == TransitionStatus::Ok {
            if let Err(e) = state
                .state_store
                .commit(
                    &cell_id,
                    result.state_patch.clone(),
                    expected_revision,
                    result.transition_id.clone(),
                )
                .await
            {
                let _ = state.cell_registry.release_running(&cell_id).await;
                tracing::warn!(cell_id = %cell_id, epoch = epoch, error = %e, "tick state commit failed");
                results.push(CellTickResult {
                    cell_id: cell_id.0.to_string(),
                    transition_id: Some(result.transition_id.0.to_string()),
                    status: format!("CommitFailed: {e}"),
                    skipped: false,
                });
                continue;
            }

            let new_data = match result.state_patch.apply_to_data(&state_before_data) {
                Ok(d) => d,
                Err(e) => {
                    let _ = state.cell_registry.release_running(&cell_id).await;
                    return Err(ApiError::internal(format!(
                        "tick post-patch digest error: {e}"
                    )));
                }
            };
            result.state_after_digest = match ContentDigest::of_json(&new_data) {
                Ok(d) => d,
                Err(e) => {
                    let _ = state.cell_registry.release_running(&cell_id).await;
                    return Err(ApiError::internal(format!(
                        "tick post-patch digest error: {e}"
                    )));
                }
            };
        }

        let _ = state.cell_registry.release_running(&cell_id).await;

        // Phase 3: route messages emitted by this cell.
        // For each emitted message, validate against the graph and enforce role constraints,
        // then publish or record as Dropped.
        let mut message_outcomes: Vec<MessageOutcome> = Vec::new();
        // Track messages sent per channel this tick for rate limit enforcement.
        let mut messages_this_tick: HashMap<ChannelId, u32> = HashMap::new();
        for msg in result.emitted.iter() {
            // Phase 4: Actuator cells must not emit messages.
            if cell.role == NodeRole::Actuator {
                tracing::warn!(
                    cell_id = %cell_id,
                    "Actuator cell attempted to emit message — dropped"
                );
                message_outcomes.push(MessageOutcome {
                    message_id: msg.id.clone(),
                    to: msg.to.clone(),
                    channel_id: msg.channel_id.clone(),
                    status: MessageDeliveryStatus::Dropped(DropReason::PolicyDenied),
                });
                continue;
            }

            // Fetch recipient metadata once for role, status, capacity, and policy checks.
            let to_cell = state.cell_registry.get(&msg.to).await.ok();
            let to_role = to_cell
                .as_ref()
                .map(|c| c.role.clone())
                .unwrap_or(NodeRole::Worker);
            if to_role == NodeRole::Sensor {
                tracing::warn!(
                    from = %cell_id,
                    to = %msg.to,
                    "attempted to send message to Sensor cell — dropped"
                );
                message_outcomes.push(MessageOutcome {
                    message_id: msg.id.clone(),
                    to: msg.to.clone(),
                    channel_id: msg.channel_id.clone(),
                    status: MessageDeliveryStatus::Dropped(DropReason::RouteRejected),
                });
                continue;
            }
            if to_cell
                .as_ref()
                .is_some_and(|c| c.status == CellStatus::Terminated)
            {
                message_outcomes.push(MessageOutcome {
                    message_id: msg.id.clone(),
                    to: msg.to.clone(),
                    channel_id: msg.channel_id.clone(),
                    status: MessageDeliveryStatus::Dropped(DropReason::CellTerminated),
                });
                continue;
            }

            // Validate graph route.
            let permitted = state
                .graph
                .validate_message_route(&cell_id, &msg.to, &msg.channel_id)
                .await
                .unwrap_or(false);
            if !permitted {
                tracing::debug!(
                    from = %cell_id,
                    to = %msg.to,
                    channel = %msg.channel_id.0,
                    "emitted message has no graph route — dropped"
                );
                message_outcomes.push(MessageOutcome {
                    message_id: msg.id.clone(),
                    to: msg.to.clone(),
                    channel_id: msg.channel_id.clone(),
                    status: MessageDeliveryStatus::Dropped(DropReason::RouteRejected),
                });
                continue;
            }

            // Enforce channel permissions via policy engine.
            let send_ok = state
                .policy_engine
                .check_channel_send(&cell.policy, &msg.channel_id)
                .await
                .unwrap_or(false);
            let recv_ok = if let Some(ref tc) = to_cell {
                state
                    .policy_engine
                    .check_channel_receive(&tc.policy, &msg.channel_id)
                    .await
                    .unwrap_or(false)
            } else {
                false
            };
            if !send_ok || !recv_ok {
                tracing::warn!(
                    cell_id = %cell_id,
                    channel = %msg.channel_id.0,
                    send_ok,
                    recv_ok,
                    "message blocked by policy"
                );
                message_outcomes.push(MessageOutcome {
                    message_id: msg.id.clone(),
                    to: msg.to.clone(),
                    channel_id: msg.channel_id.clone(),
                    status: MessageDeliveryStatus::Dropped(DropReason::PolicyDenied),
                });
                continue;
            }

            // Phase 7: enforce ChannelRateLimit rules before delivery.
            let policy_context = policy::PolicyEvalContext {
                current_state: &state_before_data,
                messages_sent_this_tick: &messages_this_tick,
            };
            let violations = state
                .policy_engine
                .check_rules(&cell.policy, &policy_context);
            let rate_limited = violations.iter().any(|v| {
                matches!(
                    &v.rule,
                    azulejos_core::policy::PolicyRule::ChannelRateLimit { channel, .. }
                        if channel == &msg.channel_id
                )
            });
            if rate_limited {
                tracing::warn!(
                    cell_id = %cell_id,
                    channel = %msg.channel_id.0,
                    "message dropped: channel rate limit exceeded"
                );
                message_outcomes.push(MessageOutcome {
                    message_id: msg.id.clone(),
                    to: msg.to.clone(),
                    channel_id: msg.channel_id.clone(),
                    status: MessageDeliveryStatus::Dropped(DropReason::PolicyDenied),
                });
                continue;
            }
            // Increment per-channel counter after passing the rate limit check.
            *messages_this_tick
                .entry(msg.channel_id.clone())
                .or_insert(0) += 1;

            // Check MessageDrop scenarios before delivery.
            let drop_message = active_scenarios.iter().any(|s| {
                if let azulejos_core::simulation::FailureScenario::MessageDrop {
                    cell_id: cid,
                    channel_id: ch,
                } = &s.scenario
                {
                    let cell_matches = cid.as_ref().is_none_or(|c| c == &msg.from);
                    let chan_matches = ch.as_ref().is_none_or(|c| ch_eq(c, &msg.channel_id));
                    cell_matches && chan_matches
                } else {
                    false
                }
            });
            if drop_message {
                dropped_this_tick.push(azulejos_core::simulation::DroppedMessage {
                    cell_id: msg.from.clone(),
                    channel_id: msg.channel_id.clone(),
                    // DropReason has no PolicyRejection; PolicyDenied is the closest scenario-drop reason.
                    reason: DropReason::PolicyDenied,
                });
                message_outcomes.push(MessageOutcome {
                    message_id: msg.id.clone(),
                    to: msg.to.clone(),
                    channel_id: msg.channel_id.clone(),
                    status: MessageDeliveryStatus::Dropped(DropReason::PolicyDenied),
                });
                continue;
            }

            let capacity = to_cell
                .as_ref()
                .map(|c| c.policy.mailbox_capacity)
                .unwrap_or(0);
            match state.messaging.publish_bounded(msg.clone(), capacity).await {
                Ok(outcome) => {
                    if matches!(
                        outcome.status,
                        MessageDeliveryStatus::Dropped(DropReason::MailboxFull)
                    ) {
                        tracing::warn!(
                            to = %msg.to,
                            capacity,
                            "recipient mailbox full — message dropped"
                        );
                    }
                    message_outcomes.push(outcome);
                }
                Err(e) => {
                    tracing::error!(
                        from = %cell_id,
                        to = %msg.to,
                        error = %e,
                        "failed to publish emitted message"
                    );
                    message_outcomes.push(MessageOutcome {
                        message_id: msg.id.clone(),
                        to: msg.to.clone(),
                        channel_id: msg.channel_id.clone(),
                        status: MessageDeliveryStatus::Dropped(DropReason::RouteRejected),
                    });
                }
            }
        }

        // Phase 6 (DependsOn): if the cell failed, suspend all non-terminated cells
        // with lifecycle-coupled DependsOn edges that list this cell as dependency.
        if matches!(result.status, TransitionStatus::Failed { .. }) {
            suspend_lifecycle_coupled_dependents(state, &cell_id).await;
        }

        let output_digest = azulejos_core::receipt::canonical_emitted_digest(&result.emitted)
            .map_err(|e| ApiError::internal(format!("output digest error: {e}")))?;

        let input_digest = ContentDigest::of_json(&tick_payload)
            .map_err(|e| ApiError::internal(format!("tick input digest error: {e}")))?;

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
            message_outcomes,
            timestamp: Utc::now(),
        };

        if record_audit {
            if let Err(err) = state.audit.record_transition(&result, &receipt).await {
                tracing::error!(
                    transition_id = %result.transition_id.0,
                    epoch = epoch,
                    error = %err,
                    "tick audit record failed"
                );
            }
        }

        let status_str = format!("{:?}", result.status);
        results.push(CellTickResult {
            cell_id: cell_id.0.to_string(),
            transition_id: Some(result.transition_id.0.to_string()),
            status: status_str,
            skipped: false,
        });
    }

    // Write epoch record to tick history.
    {
        let cell_results = results
            .iter()
            .map(|r| azulejos_core::simulation::CellEpochResult {
                cell_id: r.cell_id.clone(),
                skipped: r.skipped,
                failed: !r.skipped && r.status != "Ok",
                transition_id: r.transition_id.clone(),
            })
            .collect();
        let record = azulejos_core::simulation::TickEpochRecord {
            epoch,
            cell_results,
            dropped_messages: dropped_this_tick,
        };
        let mut hist = state.tick_history.lock().await;
        hist.push(record);
    }

    Ok(TickResponse { epoch, results })
}

/// `GET /tick-history?limit=N`
pub async fn get_tick_history(
    State(state): State<Arc<AppState>>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Json<Vec<azulejos_core::simulation::TickEpochRecord>>, ApiError> {
    let limit = params
        .get("limit")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(50)
        .min(500);
    let history = state.tick_history.lock().await;
    Ok(Json(history.latest(limit)))
}

#[inline]
fn ch_eq(a: &ChannelId, b: &ChannelId) -> bool {
    a == b
}

/// Suspend all non-terminated dependent cells connected by an active
/// `DependsOn { lifecycle_coupled: true }` edge from `cell_id`.
async fn suspend_lifecycle_coupled_dependents(
    state: &Arc<AppState>,
    cell_id: &azulejos_core::ids::CellId,
) {
    if let Ok(neighbors) = state.graph.get_neighbors(cell_id).await {
        for edge in neighbors {
            if edge.from == *cell_id {
                if let EdgeKind::DependsOn {
                    lifecycle_coupled: true,
                } = edge.kind
                {
                    if let Ok(target) = state.cell_registry.get(&edge.to).await {
                        if target.status != CellStatus::Terminated {
                            let _ = state
                                .cell_registry
                                .update_status(&edge.to, CellStatus::Suspended)
                                .await;
                            tracing::info!(
                                dependency = %cell_id,
                                dependent = %edge.to,
                                "DependsOn lifecycle_coupled: suspended dependent cell"
                            );
                        }
                    }
                }
            }
        }
    }
}
