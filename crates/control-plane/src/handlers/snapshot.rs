use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use azulejos_core::snapshot::{Snapshot, SnapshotId};
use chrono::Utc;
use serde::Serialize;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use crate::handlers::ApiError;
use crate::state::AppState;

/// Response body for `POST /snapshots` and `GET /snapshots/:id`.
pub type SnapshotMetaResponse = azulejos_core::snapshot::SnapshotMeta;

/// Response body for `POST /snapshots/:id/fork`.
#[derive(Debug, Serialize)]
pub struct ForkSnapshotResponse {
    pub source_snapshot_id: SnapshotId,
    pub fork: SnapshotMetaResponse,
}

/// `POST /snapshots`
///
/// Takes a point-in-time snapshot of the full runtime state:
/// all cells, cell states, graph topology, mailboxes, and the current epoch.
///
/// The tick lock is acquired so no tick executes mid-snapshot.
/// Returns lightweight snapshot metadata (not the full payload).
pub async fn take_snapshot(
    State(state): State<Arc<AppState>>,
) -> Result<(StatusCode, Json<SnapshotMetaResponse>), ApiError> {
    let _tick_guard = state.tick_lock.lock().await;

    let epoch = state.epoch.load(Ordering::SeqCst);
    let cells = state.cell_registry.list().await.map_err(ApiError::from)?;
    let cell_states = state.state_store.dump_all().await.map_err(ApiError::from)?;
    let graph_nodes = state.graph.list_nodes().await.map_err(ApiError::from)?;
    let edges = state.graph.list_edges().await.map_err(ApiError::from)?;
    let mailboxes = state
        .messaging
        .dump_all_mailboxes()
        .await
        .map_err(ApiError::from)?;

    let snapshot = Snapshot {
        id: SnapshotId::new(),
        epoch,
        taken_at: Utc::now(),
        cells,
        cell_states,
        graph_nodes,
        edges,
        mailboxes,
    };

    let meta = snapshot.meta();
    state
        .snapshot_store
        .save(snapshot)
        .await
        .map_err(ApiError::from)?;

    tracing::info!(
        snapshot_id = %meta.id,
        epoch = meta.epoch,
        cells = meta.cell_count,
        "snapshot taken"
    );

    Ok((StatusCode::CREATED, Json(meta)))
}

/// `GET /snapshots`
///
/// Lists all stored snapshots, newest first.
pub async fn list_snapshots(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<SnapshotMetaResponse>>, ApiError> {
    let metas = state.snapshot_store.list().await.map_err(ApiError::from)?;
    Ok(Json(metas))
}

/// `GET /snapshots/:id`
///
/// Retrieves a full snapshot by ID (includes all cell states and mailboxes).
pub async fn get_snapshot(
    State(state): State<Arc<AppState>>,
    Path(id_str): Path<String>,
) -> Result<Json<Snapshot>, ApiError> {
    let id = parse_snapshot_id(&id_str)?;
    let snapshot = state
        .snapshot_store
        .get(&id)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(snapshot))
}

/// `POST /snapshots/:id/restore`
///
/// Restores the full runtime to the exact state captured in the snapshot.
pub async fn restore_snapshot(
    State(state): State<Arc<AppState>>,
    Path(id_str): Path<String>,
) -> Result<Json<SnapshotMetaResponse>, ApiError> {
    let id = parse_snapshot_id(&id_str)?;
    let _tick_guard = state.tick_lock.lock().await;

    let snapshot = state
        .snapshot_store
        .get(&id)
        .await
        .map_err(ApiError::from)?;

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

    let meta = snapshot.meta();
    tracing::info!(
        snapshot_id = %meta.id,
        epoch = meta.epoch,
        cells = meta.cell_count,
        "snapshot restored"
    );

    Ok(Json(meta))
}

/// `POST /snapshots/:id/fork`
///
/// Creates a new snapshot by cloning an existing snapshot payload, assigning a
/// fresh snapshot ID and `taken_at` timestamp.
pub async fn fork_snapshot(
    State(state): State<Arc<AppState>>,
    Path(id_str): Path<String>,
) -> Result<(StatusCode, Json<ForkSnapshotResponse>), ApiError> {
    let source_id = parse_snapshot_id(&id_str)?;
    let mut forked = state
        .snapshot_store
        .get(&source_id)
        .await
        .map_err(ApiError::from)?;

    forked.id = SnapshotId::new();
    forked.taken_at = Utc::now();

    let meta = forked.meta();
    state
        .snapshot_store
        .save(forked)
        .await
        .map_err(ApiError::from)?;

    tracing::info!(
        source_snapshot_id = %source_id,
        fork_snapshot_id = %meta.id,
        epoch = meta.epoch,
        "snapshot forked"
    );

    Ok((
        StatusCode::CREATED,
        Json(ForkSnapshotResponse {
            source_snapshot_id: source_id,
            fork: meta,
        }),
    ))
}

fn parse_snapshot_id(s: &str) -> Result<SnapshotId, ApiError> {
    uuid::Uuid::parse_str(s)
        .map(SnapshotId)
        .map_err(|_| ApiError::not_found(format!("invalid snapshot id: {s}")))
}
