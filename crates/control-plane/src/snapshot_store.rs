use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::RwLock;

use azulejos_core::error::{AzulejosError, Result};
use azulejos_core::snapshot::{Snapshot, SnapshotId, SnapshotMeta};
use chrono::{DateTime, Utc};
use uuid::Uuid;

/// Store for point-in-time runtime snapshots.
#[async_trait::async_trait]
pub trait SnapshotStore: Send + Sync {
    /// Persist a snapshot. Overwrites any existing snapshot with the same ID.
    async fn save(&self, snapshot: Snapshot) -> Result<()>;

    /// Retrieve a snapshot by ID.
    async fn get(&self, id: &SnapshotId) -> Result<Snapshot>;

    /// List lightweight metadata for all stored snapshots, newest first.
    async fn list(&self) -> Result<Vec<SnapshotMeta>>;
}

/// In-memory `SnapshotStore`. Snapshots are lost on process restart.
///
/// Sufficient for Phase I replay and experimentation. A SQLite-backed
/// implementation can be added later for durable snapshot archives.
pub struct InMemorySnapshotStore {
    snapshots: Arc<RwLock<HashMap<SnapshotId, Snapshot>>>,
}

impl InMemorySnapshotStore {
    pub fn new() -> Self {
        Self {
            snapshots: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}

impl Default for InMemorySnapshotStore {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl SnapshotStore for InMemorySnapshotStore {
    async fn save(&self, snapshot: Snapshot) -> Result<()> {
        self.snapshots
            .write()
            .await
            .insert(snapshot.id.clone(), snapshot);
        Ok(())
    }

    async fn get(&self, id: &SnapshotId) -> Result<Snapshot> {
        self.snapshots
            .read()
            .await
            .get(id)
            .cloned()
            .ok_or_else(|| AzulejosError::SnapshotNotFound(id.to_string()))
    }

    async fn list(&self) -> Result<Vec<SnapshotMeta>> {
        let mut metas: Vec<SnapshotMeta> = self
            .snapshots
            .read()
            .await
            .values()
            .map(|s| s.meta())
            .collect();
        // Newest first.
        metas.sort_by_key(|m| std::cmp::Reverse(m.taken_at));
        Ok(metas)
    }
}

/// SQLite-backed `SnapshotStore`; shares the same `Connection` as the control-plane catalog.
///
/// Survives process restarts when the DB file is persisted (e.g. MCP durable sandboxes).
pub struct SqliteSnapshotStore {
    conn: Arc<Mutex<rusqlite::Connection>>,
}

impl SqliteSnapshotStore {
    pub fn new(conn: Arc<Mutex<rusqlite::Connection>>) -> Result<Self> {
        {
            let db = conn
                .lock()
                .map_err(|_| AzulejosError::Internal("sqlite lock poisoned".into()))?;
            db.execute_batch(
                r"
                CREATE TABLE IF NOT EXISTS runtime_snapshots (
                  id         TEXT PRIMARY KEY,
                  epoch      INTEGER NOT NULL,
                  taken_at   TEXT NOT NULL,
                  cell_count INTEGER NOT NULL,
                  json       BLOB NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_runtime_snapshots_taken_at
                  ON runtime_snapshots (taken_at DESC);
                ",
            )
            .map_err(|e| AzulejosError::Storage(format!("runtime_snapshots schema: {e}")))?;
        }
        Ok(Self { conn })
    }
}

#[async_trait::async_trait]
impl SnapshotStore for SqliteSnapshotStore {
    async fn save(&self, snapshot: Snapshot) -> Result<()> {
        let conn = Arc::clone(&self.conn);
        let id_str = snapshot.id.0.to_string();
        let epoch_i = i64::try_from(snapshot.epoch).unwrap_or(i64::MAX);
        let taken_at = snapshot.taken_at.to_rfc3339();
        let cell_count_i = i64::try_from(snapshot.cells.len()).unwrap_or(i64::MAX);
        let json = serde_json::to_vec(&snapshot)?;
        tokio::task::spawn_blocking(move || {
            let db = conn
                .lock()
                .map_err(|_| AzulejosError::Internal("sqlite lock poisoned".into()))?;
            db.execute(
                r"INSERT OR REPLACE INTO runtime_snapshots (id, epoch, taken_at, cell_count, json)
                   VALUES (?1, ?2, ?3, ?4, ?5)",
                rusqlite::params![id_str, epoch_i, taken_at, cell_count_i, json],
            )
            .map_err(|e| AzulejosError::Storage(format!("snapshot insert: {e}")))?;
            Ok(())
        })
        .await
        .map_err(|e| AzulejosError::Internal(format!("spawn_blocking: {e}")))?
    }

    async fn get(&self, id: &SnapshotId) -> Result<Snapshot> {
        let conn = Arc::clone(&self.conn);
        let id_str = id.0.to_string();
        tokio::task::spawn_blocking(move || {
            let db = conn
                .lock()
                .map_err(|_| AzulejosError::Internal("sqlite lock poisoned".into()))?;
            let blob: Vec<u8> = db
                .query_row(
                    r"SELECT json FROM runtime_snapshots WHERE id = ?1",
                    rusqlite::params![&id_str],
                    |row| row.get(0),
                )
                .map_err(|e| match e {
                    rusqlite::Error::QueryReturnedNoRows => {
                        AzulejosError::SnapshotNotFound(id_str.clone())
                    }
                    _ => AzulejosError::Storage(format!("snapshot get: {e}")),
                })?;
            serde_json::from_slice(&blob).map_err(AzulejosError::from)
        })
        .await
        .map_err(|e| AzulejosError::Internal(format!("spawn_blocking: {e}")))?
    }

    async fn list(&self) -> Result<Vec<SnapshotMeta>> {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let db = conn
                .lock()
                .map_err(|_| AzulejosError::Internal("sqlite lock poisoned".into()))?;
            let mut stmt = db
                .prepare(
                    r"SELECT id, epoch, taken_at, cell_count FROM runtime_snapshots
                       ORDER BY taken_at DESC",
                )
                .map_err(|e| AzulejosError::Storage(format!("snapshot list stmt: {e}")))?;

            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, i64>(3)?,
                    ))
                })
                .map_err(|e| AzulejosError::Storage(format!("snapshot list: {e}")))?;

            let mut out = Vec::new();
            for r in rows {
                let (id_s, epoch, taken_s, cell_count) =
                    r.map_err(|e| AzulejosError::Storage(format!("snapshot row: {e}")))?;
                let uuid = Uuid::parse_str(&id_s).map_err(|_| {
                    AzulejosError::Internal(format!("corrupt snapshot id in DB: {id_s:?}"))
                })?;
                let taken_at = DateTime::parse_from_rfc3339(&taken_s)
                    .map_err(|e| {
                        AzulejosError::Internal(format!(
                            "corrupt snapshot taken_at {taken_s:?}: {e}"
                        ))
                    })?
                    .with_timezone(&Utc);
                out.push(SnapshotMeta {
                    id: SnapshotId(uuid),
                    epoch: u64::try_from(epoch).unwrap_or(0),
                    taken_at,
                    cell_count: usize::try_from(cell_count).unwrap_or(0),
                });
            }
            Ok(out)
        })
        .await
        .map_err(|e| AzulejosError::Internal(format!("spawn_blocking: {e}")))?
    }
}
