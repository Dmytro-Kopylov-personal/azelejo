use azulejos_core::error::{AzulejosError, Result};
use azulejos_core::ids::{CellId, ContentDigest, TransitionId};
use azulejos_core::state::{CellState, PatchOp, StatePatch, StateRevision, StateValue};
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

        let state = map.entry(cell_id.clone()).or_insert_with(|| CellState {
            cell_id: cell_id.clone(),
            revision: 0,
            data: BTreeMap::new(),
            digest: ContentDigest::of(b"{}"),
            updated_at: Utc::now(),
            updated_by: TransitionId::new(),
        });

        if state.revision != expected_revision {
            return Err(AzulejosError::RevisionConflict {
                expected: expected_revision,
                actual: state.revision,
            });
        }

        for op in patch.ops {
            apply_op(&mut state.data, op)?;
        }

        state.revision += 1;
        state.digest = ContentDigest::of_json(&state.data).map_err(AzulejosError::Serialization)?;
        state.updated_at = Utc::now();
        state.updated_by = transition_id;

        Ok(state.revision)
    }

    async fn history(&self, _cell_id: &CellId) -> Result<Vec<StateRevision>> {
        // History is not tracked in-memory in M1.
        Ok(vec![])
    }

    async fn dump_all(&self) -> Result<Vec<CellState>> {
        Ok(self.states.read().await.values().cloned().collect())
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

/// Apply a single `PatchOp` to the state data map.
fn apply_op(data: &mut BTreeMap<String, StateValue>, op: PatchOp) -> Result<()> {
    match op {
        PatchOp::Set { key, value } => {
            data.insert(key, value);
        }
        PatchOp::Delete { key } => {
            data.remove(&key);
        }
        PatchOp::Increment { key, delta } => {
            let current = match data.get(&key) {
                None => 0i64,
                Some(StateValue::Int(n)) => *n,
                Some(other) => {
                    return Err(AzulejosError::Internal(format!(
                        "Increment: key '{key}' has non-Int value ({other:?})"
                    )));
                }
            };
            data.insert(key, StateValue::Int(current + delta));
        }
        PatchOp::Append { key, value } => {
            let entry = data
                .entry(key.clone())
                .or_insert_with(|| StateValue::List(vec![]));
            match entry {
                StateValue::List(v) => v.push(value),
                other => {
                    return Err(AzulejosError::Internal(format!(
                        "Append: key '{key}' has non-List value ({other:?})"
                    )));
                }
            }
        }
    }
    Ok(())
}
