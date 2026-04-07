use azulejos_core::error::{AzulejosError, Result};
use azulejos_core::ids::{CellId, ContentDigest, TransitionId};
use azulejos_core::state::{CellState, StatePatch, StateRevision, StateValue};
use std::collections::BTreeMap;
use tracing::debug;

/// SQLite-backed state store. Full implementation in M2.
pub struct SqliteStateStore;

#[async_trait::async_trait]
impl crate::StateStore for SqliteStateStore {
    async fn load(&self, cell_id: &CellId) -> Result<CellState> {
        debug!(cell_id = %cell_id, "loading state (stub)");
        Ok(CellState {
            cell_id: cell_id.clone(),
            revision: 0,
            data: BTreeMap::new(),
            digest: ContentDigest::of(b"{}"),
            updated_at: chrono::Utc::now(),
            updated_by: TransitionId::new(),
        })
    }

    async fn commit(
        &self,
        cell_id: &CellId,
        _patch: StatePatch,
        _expected_revision: u64,
        _transition_id: TransitionId,
    ) -> Result<u64> {
        debug!(cell_id = %cell_id, "committing state patch (stub)");
        Ok(1)
    }

    async fn history(&self, cell_id: &CellId) -> Result<Vec<StateRevision>> {
        debug!(cell_id = %cell_id, "fetching state history (stub)");
        Ok(vec![])
    }
}
