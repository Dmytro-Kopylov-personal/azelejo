use azulejos_core::error::{AzulejosError, Result};
use azulejos_core::ids::{CellId, ContentDigest, TransitionId};
use azulejos_core::state::{CellState, StatePatch, StateRevision};
use chrono::Utc;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use tokio::sync::RwLock;

/// In-memory `StateStore` backed by a `RwLock<HashMap<CellId, CellState>>`.
///
/// Semantics:
/// - `load`: returns revision 0 with an empty data document if the cell has no stored state.
/// - `commit`: applies patch ops atomically, checks the expected revision for optimistic
///   concurrency, bumps the revision, and recomputes the content digest.
/// - `history`: not tracked in-memory; always returns an empty vec.
///
/// Suitable for M1/testing. Not persistent across restarts.
pub struct InMemoryStateStore {
    states: Arc<RwLock<HashMap<CellId, CellState>>>,
}

impl InMemoryStateStore {
    pub fn new() -> Self {
        Self {
            states: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}

impl Default for InMemoryStateStore {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl crate::StateStore for InMemoryStateStore {
    async fn load(&self, cell_id: &CellId) -> Result<CellState> {
        let map = self.states.read().await;
        match map.get(cell_id) {
            Some(state) => Ok(state.clone()),
            None => Ok(CellState {
                cell_id: cell_id.clone(),
                revision: 0,
                data: BTreeMap::new(),
                digest: ContentDigest::of(b"{}"),
                updated_at: Utc::now(),
                updated_by: TransitionId::new(),
            }),
        }
    }

    async fn commit(
        &self,
        cell_id: &CellId,
        patch: StatePatch,
        expected_revision: u64,
        transition_id: TransitionId,
    ) -> Result<u64> {
        let mut map = self.states.write().await;

        let (current_rev, current_data) = match map.get(cell_id) {
            Some(state) => (state.revision, state.data.clone()),
            None => (0, BTreeMap::new()),
        };

        if current_rev != expected_revision {
            return Err(AzulejosError::RevisionConflict {
                expected: expected_revision,
                actual: current_rev,
            });
        }

        let new_data = patch.apply_to_data(&current_data)?;
        let new_revision = current_rev
            .checked_add(1)
            .ok_or_else(|| AzulejosError::Internal("state revision overflow".into()))?;
        let new_digest = ContentDigest::of_json(&new_data).map_err(AzulejosError::Serialization)?;

        map.insert(
            cell_id.clone(),
            CellState {
                cell_id: cell_id.clone(),
                revision: new_revision,
                data: new_data,
                digest: new_digest,
                updated_at: Utc::now(),
                updated_by: transition_id,
            },
        );

        Ok(new_revision)
    }

    async fn history(&self, _cell_id: &CellId) -> Result<Vec<StateRevision>> {
        // History is not tracked in-memory in M1.
        Ok(vec![])
    }

    async fn dump_all(&self) -> Result<Vec<CellState>> {
        let mut states: Vec<CellState> = self.states.read().await.values().cloned().collect();
        states.sort_by_key(|s| s.cell_id.0);
        Ok(states)
    }

    async fn restore_all(&self, states: Vec<CellState>) -> Result<()> {
        let mut map = self.states.write().await;
        map.clear();
        for state in states {
            map.insert(state.cell_id.clone(), state);
        }
        Ok(())
    }
}
