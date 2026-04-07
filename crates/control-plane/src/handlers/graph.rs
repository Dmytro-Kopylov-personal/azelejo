use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use azulejos_core::graph::{Edge, EdgeKind};
use azulejos_core::ids::{CellId, EdgeId};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;
use uuid::Uuid;

use crate::handlers::ApiError;
use crate::state::AppState;

// ── Request types ─────────────────────────────────────────────────────────────

#[derive(Deserialize)]
pub struct AddEdgeRequest {
    from: String,
    to: String,
    kind: EdgeKind,
}

// ── Handlers ──────────────────────────────────────────────────────────────────

/// `POST /graph/edges`
pub async fn add_edge(
    State(state): State<Arc<AppState>>,
    Json(req): Json<AddEdgeRequest>,
) -> Result<(StatusCode, Json<serde_json::Value>), ApiError> {
    let from = parse_cell_id(&req.from)?;
    let to = parse_cell_id(&req.to)?;

    let edge_id = state
        .graph
        .add_edge(from, to, req.kind)
        .await
        .map_err(ApiError::from)?;

    Ok((StatusCode::CREATED, Json(json!({ "edge_id": edge_id.0 }))))
}

/// `GET /graph/edges`
pub async fn list_edges(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<Edge>>, ApiError> {
    let edges = state.graph.list_edges().await.map_err(ApiError::from)?;
    Ok(Json(edges))
}

/// `DELETE /graph/edges/:id`
pub async fn delete_edge(
    State(state): State<Arc<AppState>>,
    Path(id_str): Path<String>,
) -> Result<StatusCode, ApiError> {
    let edge_id = parse_edge_id(&id_str)?;
    state
        .graph
        .remove_edge(&edge_id)
        .await
        .map_err(ApiError::from)?;
    Ok(StatusCode::NO_CONTENT)
}

/// `GET /graph/cells/:id/neighbors`
pub async fn get_neighbors(
    State(state): State<Arc<AppState>>,
    Path(id_str): Path<String>,
) -> Result<Json<Vec<Edge>>, ApiError> {
    let cell_id = parse_cell_id(&id_str)?;
    let edges = state
        .graph
        .get_neighbors(&cell_id)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(edges))
}

// ── Helpers ───────────────────────────────────────────────────────────────────

fn parse_cell_id(s: &str) -> Result<CellId, ApiError> {
    Uuid::parse_str(s)
        .map(CellId)
        .map_err(|_| ApiError::bad_request(format!("invalid cell id: '{s}'")))
}

fn parse_edge_id(s: &str) -> Result<EdgeId, ApiError> {
    Uuid::parse_str(s)
        .map(EdgeId)
        .map_err(|_| ApiError::bad_request(format!("invalid edge id: '{s}'")))
}
