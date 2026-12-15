use crate::ids::{CellId, ContentDigest, TransitionId};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The typed value type for cell state documents.
///
/// All map variants use `BTreeMap` — not `HashMap`. This guarantees deterministic
/// key iteration order, which is required for reproducible SHA-256 digests.
/// Two logically identical state documents must always produce the same digest.
///
/// `#[serde(untagged)]` variant order matters for JSON deserialization:
/// serde tries variants in declaration order and picks the first that succeeds.
/// Bool must precede Int/Float (JSON `true`/`false` would otherwise match Int),
/// Int must precede Float (integers would otherwise be widened to f64).
/// Use `PatchOp::Delete` instead of a Null value.
/// Use base64-encoded `Text` if raw bytes are needed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum StateValue {
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(String),
    List(Vec<StateValue>),
    Map(BTreeMap<String, StateValue>),
}

/// The current persisted state of a cell.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CellState {
    pub cell_id: CellId,
    /// Monotonically increasing; bumped on every successful patch commit.
    pub revision: u64,
    /// The state document. BTreeMap for canonical serialization.
    pub data: BTreeMap<String, StateValue>,
    /// SHA-256 of the canonical JSON serialization of `data`.
    pub digest: ContentDigest,
    pub updated_at: DateTime<Utc>,
    pub updated_by: TransitionId,
}

/// A patch proposed by a WASM transition. Never the full state.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatePatch {
    pub ops: Vec<PatchOp>,
}

impl StatePatch {
    pub fn empty() -> Self {
        Self { ops: vec![] }
    }

    /// Apply this patch to a copy of the given state data map and return the result.
    ///
    /// Used by the control-plane handler to compute `state_after_digest` before
    /// (or instead of) reloading from the state store.
    pub fn apply_to_data(
        &self,
        data: &BTreeMap<String, StateValue>,
    ) -> crate::error::Result<BTreeMap<String, StateValue>> {
        let mut result = data.clone();
        for op in &self.ops {
            match op {
                PatchOp::Set { key, value } => {
                    result.insert(key.clone(), value.clone());
                }
                PatchOp::Delete { key } => {
                    result.remove(key);
                }
                PatchOp::Increment { key, delta } => {
                    let current = match result.get(key) {
                        None => 0i64,
                        Some(StateValue::Int(n)) => *n,
                        Some(other) => {
                            return Err(crate::error::AzulejosError::Internal(format!(
                                "Increment: key '{key}' has non-Int value ({other:?})"
                            )));
                        }
                    };
                    let new_int = current.checked_add(*delta).ok_or_else(|| {
                        crate::error::AzulejosError::Internal(format!(
                            "Increment overflow on key '{key}'"
                        ))
                    })?;
                    result.insert(key.clone(), StateValue::Int(new_int));
                }
                PatchOp::Append { key, value } => {
                    let entry = result
                        .entry(key.clone())
                        .or_insert_with(|| StateValue::List(vec![]));
                    match entry {
                        StateValue::List(v) => v.push(value.clone()),
                        other => {
                            return Err(crate::error::AzulejosError::Internal(format!(
                                "Append: key '{key}' has non-List value ({other:?})"
                            )));
                        }
                    }
                }
            }
        }
        Ok(result)
    }
}

/// A single operation in a state patch.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum PatchOp {
    Set {
        key: String,
        value: StateValue,
    },
    Delete {
        key: String,
    },
    Increment {
        key: String,
        delta: i64,
    },
    /// Appends a value to a List field. Creates the list if absent.
    Append {
        key: String,
        value: StateValue,
    },
}

/// A historical snapshot entry linking a revision to its patch and digests.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StateRevision {
    pub cell_id: CellId,
    pub revision: u64,
    pub patch: StatePatch,
    pub transition_id: TransitionId,
    pub digest_before: ContentDigest,
    pub digest_after: ContentDigest,
    pub created_at: DateTime<Utc>,
}
