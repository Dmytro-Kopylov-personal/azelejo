use std::sync::Arc;

use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use azulejos_core::cell::CellStatus;
use azulejos_core::graph::EdgeKind;
use serde::Deserialize;
use serde_json::json;
use uuid::Uuid;

use azulejos_core::ids::CellId;

use crate::handlers::ApiError;
use crate::state::AppState;

// ── Request types ─────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct SupervisorActionRequest {
    /// Target cell to act upon.
    pub target: String,
    /// Action to perform: "restart", "terminate", or "inspect".
    pub action: String,
}

// ── Handler ───────────────────────────────────────────────────────────────────

/// `POST /cells/:supervisor_id/action`
///
/// Allows a Supervisor cell to act on a target cell it manages.
///
/// Validates:
/// - The supervisor cell exists and has role Supervisor
/// - An active Supervisory edge exists between supervisor → target with the
///   appropriate `can_*` flag set
///
/// Actions:
/// - `restart`: transitions target to Idle (if Suspended or Failed)
/// - `terminate`: transitions target to Terminated
/// - `inspect`: returns current cell status (read-only, always allowed if edge permits)
pub async fn supervisor_action(
    State(state): State<Arc<AppState>>,
    Path(supervisor_id_str): Path<String>,
    Json(req): Json<SupervisorActionRequest>,
) -> Result<(StatusCode, Json<serde_json::Value>), ApiError> {
    let supervisor_id = parse_cell_id(&supervisor_id_str)?;
    let target_id = parse_cell_id(&req.target)?;

    // Verify supervisor exists and has Supervisor role.
    let supervisor = state
        .cell_registry
        .get(&supervisor_id)
        .await
        .map_err(ApiError::from)?;
    if !matches!(supervisor.role, azulejos_core::graph::NodeRole::Supervisor) {
        return Ok((
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "cell is not a Supervisor" })),
        ));
    }
    if matches!(
        supervisor.status,
        CellStatus::Terminated | CellStatus::Suspended
    ) {
        return Ok((
            StatusCode::CONFLICT,
            Json(json!({ "error": "supervisor cell is not active (Terminated or Suspended)" })),
        ));
    }

    // Collect all active Supervisory edges from supervisor → target and OR-merge permissions.
    let neighbors = state
        .graph
        .get_neighbors(&supervisor_id)
        .await
        .map_err(ApiError::from)?;

    let mut found_edge = false;
    let mut can_inspect = false;
    let mut can_restart = false;
    let mut can_terminate = false;

    for e in neighbors {
        if e.from == supervisor_id && e.to == target_id && e.active {
            if let EdgeKind::Supervisory {
                can_inspect: ci,
                can_restart: cr,
                can_terminate: ct,
            } = e.kind
            {
                found_edge = true;
                can_inspect |= ci;
                can_restart |= cr;
                can_terminate |= ct;
            }
        }
    }

    if !found_edge {
        return Err(ApiError::not_found(format!(
            "no active Supervisory edge from {} to {}",
            supervisor_id_str, req.target
        )));
    }

    match req.action.as_str() {
        "inspect" => {
            if !can_inspect {
                return Ok((
                    StatusCode::FORBIDDEN,
                    Json(json!({ "error": "Supervisory edge does not permit inspect" })),
                ));
            }
            let target = state
                .cell_registry
                .get(&target_id)
                .await
                .map_err(ApiError::from)?;
            Ok((
                StatusCode::OK,
                Json(json!({
                    "cell_id": target.id.0.to_string(),
                    "status": format!("{:?}", target.status),
                    "role": format!("{:?}", target.role),
                    "module_id": target.module_id.0.to_string(),
                })),
            ))
        }

        "restart" => {
            if !can_restart {
                return Ok((
                    StatusCode::FORBIDDEN,
                    Json(json!({ "error": "Supervisory edge does not permit restart" })),
                ));
            }
            // Only restart from Suspended or Failed; refuse if Running or Terminated.
            let target = state
                .cell_registry
                .get(&target_id)
                .await
                .map_err(ApiError::from)?;
            match target.status {
                CellStatus::Terminated => {
                    return Ok((
                        StatusCode::CONFLICT,
                        Json(json!({ "error": "cannot restart Terminated cell" })),
                    ));
                }
                CellStatus::Running => {
                    return Ok((
                        StatusCode::CONFLICT,
                        Json(json!({ "error": "cell is Running — wait for it to become Idle" })),
                    ));
                }
                _ => {}
            }
            state
                .cell_registry
                .update_status(&target_id, CellStatus::Idle)
                .await
                .map_err(ApiError::from)?;
            tracing::info!(
                supervisor = %supervisor_id,
                target = %target_id,
                "supervisor restarted target cell"
            );
            Ok((
                StatusCode::OK,
                Json(json!({ "result": "restarted", "target": req.target })),
            ))
        }

        "terminate" => {
            if !can_terminate {
                return Ok((
                    StatusCode::FORBIDDEN,
                    Json(json!({ "error": "Supervisory edge does not permit terminate" })),
                ));
            }
            state
                .cell_registry
                .update_status(&target_id, CellStatus::Terminated)
                .await
                .map_err(ApiError::from)?;
            tracing::info!(
                supervisor = %supervisor_id,
                target = %target_id,
                "supervisor terminated target cell"
            );
            Ok((
                StatusCode::OK,
                Json(json!({ "result": "terminated", "target": req.target })),
            ))
        }

        other => Ok((
            StatusCode::BAD_REQUEST,
            Json(
                json!({ "error": format!("unknown action '{other}'; valid: inspect, restart, terminate") }),
            ),
        )),
    }
}

fn parse_cell_id(s: &str) -> Result<CellId, ApiError> {
    Uuid::parse_str(s)
        .map(CellId)
        .map_err(|_| ApiError::bad_request(format!("invalid cell id: '{s}'")))
}
