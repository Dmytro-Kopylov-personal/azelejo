use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

use azulejos_core::error::{AzulejosError, Result};
use azulejos_core::snapshot::{Snapshot, SnapshotId, SnapshotMeta};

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
        metas.sort_by(|a, b| b.taken_at.cmp(&a.taken_at));
        Ok(metas)
    }
}
