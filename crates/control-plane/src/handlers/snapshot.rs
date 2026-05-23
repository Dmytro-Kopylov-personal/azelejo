use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use azulejos_core::snapshot::{Snapshot, SnapshotId};
use chrono::Utc;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use crate::handlers::ApiError;
use crate::state::AppState;

// ── Response types ─────────────────────────────────────────────────────────────

/// Response body for `POST /snapshots` and `GET /snapshots/:id`.
pub type SnapshotMetaResponse = azulejos_core::snapshot::SnapshotMeta;

// ── Handlers ───────────────────────────────────────────────────────────────────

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
    // Hold the tick lock for the duration to get a consistent capture.
    let _tick_guard = state.tick_lock.lock().await;

    let epoch = state.epoch.load(Ordering::SeqCst);

    // Collect cells.
    let cells = state.cell_registry.list().await.map_err(ApiError::from)?;

    // Collect cell states.
    let cell_states = state.state_store.dump_all().await.map_err(ApiError::from)?;

    // Collect graph.
    let graph_nodes = state.graph.list_nodes().await.map_err(ApiError::from)?;
    let edges = state.graph.list_edges().await.map_err(ApiError::from)?;

    // Collect mailboxes.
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
/// Restores the full runtime to the exact state captured in the snapshot:
/// - resets epoch counter to `snapshot.epoch`
/// - replaces all cells in the registry
/// - replaces all cell states
/// - replaces graph nodes and edges
/// - replaces all mailboxes
///
/// The tick lock is acquired to prevent any tick from executing mid-restore.
/// Returns the snapshot metadata of the restored snapshot.
pub async fn restore_snapshot(
    State(state): State<Arc<AppState>>,
    Path(id_str): Path<String>,
) -> Result<Json<SnapshotMetaResponse>, ApiError> {
    let id = parse_snapshot_id(&id_str)?;

    // Acquire tick lock first — no tick may execute during restore.
    let _tick_guard = state.tick_lock.lock().await;

    let snapshot = state
        .snapshot_store
        .get(&id)
        .await
        .map_err(ApiError::from)?;

    // Restore each subsystem.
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

    // Reset epoch last, after all data is in place.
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
/// Creates a **new** snapshot record that duplicates the frozen payload of an
/// existing snapshot under a fresh ID and timestamp. Useful for branching
/// checkpoints without mutating runtime state (contrast `restore`).
///
/// Does not acquire the tick lock — this is archive-only bookkeeping.
pub async fn fork_snapshot(
    State(state): State<Arc<AppState>>,
    Path(id_str): Path<String>,
) -> Result<(StatusCode, Json<SnapshotMetaResponse>), ApiError> {
    let id = parse_snapshot_id(&id_str)?;
    let mut forked = state
        .snapshot_store
        .get(&id)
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

    tracing::info!(snapshot_id = %meta.id, parent = %id_str, epoch = meta.epoch, "snapshot fork created");

    Ok((StatusCode::CREATED, Json(meta)))
}

// ── helpers ───────────────────────────────────────────────────────────────────

fn parse_snapshot_id(s: &str) -> Result<SnapshotId, ApiError> {
    uuid::Uuid::parse_str(s)
        .map(SnapshotId)
        .map_err(|_| ApiError::not_found(format!("invalid snapshot id: {s}")))
}
