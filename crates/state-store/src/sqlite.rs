use azulejos_core::error::{AzulejosError, Result};
use azulejos_core::ids::{CellId, ContentDigest, TransitionId};
use azulejos_core::state::{CellState, PatchOp, StatePatch, StateRevision, StateValue};
use chrono::Utc;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tracing::debug;
use uuid::Uuid;

// ── Integer helpers ──────────────────────────────────────────────────────────

/// Convert a SQLite i64 revision to our u64. Negative values indicate DB
/// corruption; we surface them as a storage error rather than wrapping silently.
fn rev_from_db(v: i64) -> Result<u64> {
    u64::try_from(v).map_err(|_| AzulejosError::Storage(format!("negative revision {v} in DB")))
}

/// Convert a u64 revision for storage in SQLite (i64). Revisions above
/// i64::MAX (9.2×10¹⁸ commits) are an internal error, not a user error.
fn rev_to_db(v: u64) -> Result<i64> {
    i64::try_from(v).map_err(|_| AzulejosError::Internal(format!("revision {v} exceeds i64::MAX")))
}

/// SQLite-backed state store.
///
/// The `rusqlite::Connection` is wrapped in `Arc<Mutex<…>>` because rusqlite
/// connections are not `Send` on their own and are not async-aware.
/// The mutex is held only for the duration of each individual DB operation,
/// so contention is minimal.
pub struct SqliteStateStore {
    conn: Arc<Mutex<rusqlite::Connection>>,
}

impl SqliteStateStore {
    pub fn new(conn: Arc<Mutex<rusqlite::Connection>>) -> Self {
        Self { conn }
    }
}

// ── helpers ──────────────────────────────────────────────────────────────────

fn cell_id_str(id: &CellId) -> String {
    id.0.to_string()
}

fn parse_transition_id(s: &str) -> Result<TransitionId> {
    Uuid::parse_str(s)
        .map(TransitionId)
        .map_err(|e| AzulejosError::Storage(format!("invalid transition_id '{s}': {e}")))
}

/// Load all key-value pairs for a cell into a `BTreeMap`.
///
/// Accepts anything that derefs to `rusqlite::Connection` (e.g. `Transaction`).
fn load_kv(conn: &rusqlite::Connection, cell_id: &str) -> Result<BTreeMap<String, StateValue>> {
    let mut stmt = conn
        .prepare("SELECT key, value_json FROM state_kv WHERE cell_id = ?")
        .map_err(|e| AzulejosError::Storage(e.to_string()))?;

    let rows: Vec<(String, String)> = stmt
        .query_map([cell_id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(|e| AzulejosError::Storage(e.to_string()))?
        .collect::<std::result::Result<_, _>>()
        .map_err(|e| AzulejosError::Storage(e.to_string()))?;

    let mut data = BTreeMap::new();
    for (key, value_json) in rows {
        let value: StateValue = serde_json::from_str(&value_json)?;
        data.insert(key, value);
    }
    Ok(data)
}

/// Load a single KV value; returns `None` if the key is absent.
fn load_kv_one(
    conn: &rusqlite::Connection,
    cell_id: &str,
    key: &str,
) -> Result<Option<StateValue>> {
    match conn.query_row(
        "SELECT value_json FROM state_kv WHERE cell_id = ? AND key = ?",
        rusqlite::params![cell_id, key],
        |row| row.get::<_, String>(0),
    ) {
        Ok(json) => Ok(Some(serde_json::from_str(&json)?)),
        Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
        Err(e) => Err(AzulejosError::Storage(e.to_string())),
    }
}

/// Apply a single `PatchOp` to `state_kv` within an open transaction.
fn apply_op_db(tx: &rusqlite::Transaction<'_>, cell_id: &str, op: &PatchOp) -> Result<()> {
    match op {
        PatchOp::Set { key, value } => {
            let mut normalized = value.clone();
            normalized.validate_and_normalize()?;
            let value_json = serde_json::to_string(&normalized)?;
            tx.execute(
                "INSERT OR REPLACE INTO state_kv (cell_id, key, value_json) VALUES (?, ?, ?)",
                rusqlite::params![cell_id, key, &value_json],
            )
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;
        }

        PatchOp::Delete { key } => {
            tx.execute(
                "DELETE FROM state_kv WHERE cell_id = ? AND key = ?",
                rusqlite::params![cell_id, key],
            )
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;
        }

        PatchOp::Increment { key, delta } => {
            let current = match load_kv_one(tx, cell_id, key)? {
                None => 0i64,
                Some(StateValue::Int(n)) => n,
                Some(other) => {
                    return Err(AzulejosError::Internal(format!(
                        "Increment: key '{key}' has non-Int value ({other:?})"
                    )))
                }
            };
            let new_int = current.checked_add(*delta).ok_or_else(|| {
                AzulejosError::Internal(format!("Increment overflow on key '{key}'"))
            })?;
            let new_val = serde_json::to_string(&StateValue::Int(new_int))?;
            tx.execute(
                "INSERT OR REPLACE INTO state_kv (cell_id, key, value_json) VALUES (?, ?, ?)",
                rusqlite::params![cell_id, key, &new_val],
            )
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;
        }

        PatchOp::Append { key, value } => {
            let mut normalized = value.clone();
            normalized.validate_and_normalize()?;
            let mut list = match load_kv_one(tx, cell_id, key)? {
                None => vec![],
                Some(StateValue::List(v)) => v,
                Some(other) => {
                    return Err(AzulejosError::Internal(format!(
                        "Append: key '{key}' has non-List value ({other:?})"
                    )))
                }
            };
            list.push(normalized);
            let new_val = serde_json::to_string(&StateValue::List(list))?;
            tx.execute(
                "INSERT OR REPLACE INTO state_kv (cell_id, key, value_json) VALUES (?, ?, ?)",
                rusqlite::params![cell_id, key, &new_val],
            )
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;
        }
    }
    Ok(())
}

// ── trait impl ───────────────────────────────────────────────────────────────

#[async_trait::async_trait]
impl crate::StateStore for SqliteStateStore {
    async fn load(&self, cell_id: &CellId) -> Result<CellState> {
        debug!(cell_id = %cell_id, "loading state from SQLite");
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?;
        let tx = conn
            .transaction()
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;
        let cid = cell_id_str(cell_id);

        let data = load_kv(&tx, &cid)?;

        let revision: u64 = tx
            .query_row(
                "SELECT COALESCE(MAX(revision), 0) FROM state_revisions WHERE cell_id = ?",
                [&cid],
                |row| row.get::<_, i64>(0),
            )
            .map_err(|e| AzulejosError::Storage(e.to_string()))
            .and_then(rev_from_db)?;

        let (updated_by, updated_at) = if revision > 0 {
            let (tid_str, committed_at): (String, String) = tx
                .query_row(
                    "SELECT transition_id, committed_at \
                     FROM state_revisions WHERE cell_id = ? AND revision = ?",
                    rusqlite::params![&cid, rev_to_db(revision)?],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(|e| AzulejosError::Storage(e.to_string()))?;
            let tid = parse_transition_id(&tid_str)?;
            let ts = chrono::DateTime::parse_from_rfc3339(&committed_at)
                .map(|dt| dt.with_timezone(&Utc))
                .map_err(|e| {
                    AzulejosError::Storage(format!(
                        "invalid timestamp '{committed_at}' in state_revisions: {e}"
                    ))
                })?;
            (tid, ts)
        } else {
            (TransitionId::new(), Utc::now())
        };

        let digest = ContentDigest::of_json(&data).map_err(AzulejosError::Serialization)?;

        Ok(CellState {
            cell_id: cell_id.clone(),
            revision,
            data,
            digest,
            updated_at,
            updated_by,
        })
    }

    async fn commit(
        &self,
        cell_id: &CellId,
        patch: StatePatch,
        expected_revision: u64,
        transition_id: TransitionId,
    ) -> Result<u64> {
        debug!(cell_id = %cell_id, "committing state patch to SQLite");
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?;
        let cid = cell_id_str(cell_id);

        // BEGIN IMMEDIATE gives us a write lock upfront, preventing TOCTOU.
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        let current_rev: u64 = tx
            .query_row(
                "SELECT COALESCE(MAX(revision), 0) FROM state_revisions WHERE cell_id = ?",
                [&cid],
                |row| row.get::<_, i64>(0),
            )
            .map_err(|e| AzulejosError::Storage(e.to_string()))
            .and_then(rev_from_db)?;

        if current_rev != expected_revision {
            // tx is dropped here, auto-rolling back.
            return Err(AzulejosError::RevisionConflict {
                expected: expected_revision,
                actual: current_rev,
            });
        }

        // Snapshot digest before the patch.
        let data_before = load_kv(&tx, &cid)?;
        let digest_before =
            ContentDigest::of_json(&data_before).map_err(AzulejosError::Serialization)?;

        // Apply every operation.
        for op in &patch.ops {
            apply_op_db(&tx, &cid, op)?;
        }

        // Snapshot digest after the patch.
        let data_after = load_kv(&tx, &cid)?;
        let digest_after =
            ContentDigest::of_json(&data_after).map_err(AzulejosError::Serialization)?;

        let new_revision = current_rev
            .checked_add(1)
            .ok_or_else(|| AzulejosError::Internal("state revision overflow".into()))?;
        let patch_json = serde_json::to_string(&patch)?;
        let now = Utc::now().to_rfc3339();
        let tid_str = transition_id.0.to_string();

        tx.execute(
            "INSERT INTO state_revisions \
             (cell_id, revision, transition_id, patch_json, digest_before, digest_after, committed_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?)",
            rusqlite::params![
                &cid,
                rev_to_db(new_revision)?,
                &tid_str,
                &patch_json,
                &digest_before.0,
                &digest_after.0,
                &now
            ],
        )
        .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        tx.commit()
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        Ok(new_revision)
    }

    async fn history(&self, cell_id: &CellId) -> Result<Vec<StateRevision>> {
        debug!(cell_id = %cell_id, "fetching state history from SQLite");
        let conn = self
            .conn
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?;
        let cid = cell_id_str(cell_id);

        let mut stmt = conn
            .prepare(
                "SELECT revision, transition_id, patch_json, \
                        digest_before, digest_after, committed_at \
                 FROM state_revisions WHERE cell_id = ? ORDER BY revision ASC",
            )
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        let rows: Vec<(i64, String, String, String, String, String)> = stmt
            .query_map([&cid], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                ))
            })
            .map_err(|e| AzulejosError::Storage(e.to_string()))?
            .collect::<std::result::Result<_, _>>()
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        let mut revisions = Vec::with_capacity(rows.len());
        for (revision, tid_str, patch_json, digest_before, digest_after, committed_at) in rows {
            let patch: StatePatch = serde_json::from_str(&patch_json)?;
            let transition_id = parse_transition_id(&tid_str)?;
            let created_at = chrono::DateTime::parse_from_rfc3339(&committed_at)
                .map(|dt| dt.with_timezone(&Utc))
                .map_err(|e| {
                    AzulejosError::Storage(format!("invalid timestamp '{committed_at}': {e}"))
                })?;

            revisions.push(StateRevision {
                cell_id: cell_id.clone(),
                revision: rev_from_db(revision)?,
                patch,
                transition_id,
                digest_before: ContentDigest(digest_before),
                digest_after: ContentDigest(digest_after),
                created_at,
            });
        }

        Ok(revisions)
    }

    async fn dump_all(&self) -> Result<Vec<CellState>> {
        debug!("dumping all cell states from SQLite");
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?;
        let tx = conn
            .transaction()
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        // Get all distinct cell_ids that have state in canonical order.
        let cell_ids: Vec<String> = {
            let mut stmt = tx
                .prepare("SELECT DISTINCT cell_id FROM state_kv UNION SELECT DISTINCT cell_id FROM state_revisions ORDER BY cell_id ASC")
                .map_err(|e| AzulejosError::Storage(e.to_string()))?;
            let rows = stmt
                .query_map([], |row| row.get(0))
                .map_err(|e| AzulejosError::Storage(e.to_string()))?
                .collect::<std::result::Result<_, _>>()
                .map_err(|e| AzulejosError::Storage(e.to_string()))?;
            rows
        };

        let mut states = Vec::with_capacity(cell_ids.len());
        for cid in cell_ids {
            let cell_id = Uuid::parse_str(&cid)
                .map(azulejos_core::ids::CellId)
                .map_err(|e| AzulejosError::Storage(format!("invalid cell_id '{cid}': {e}")))?;

            let data = load_kv(&tx, &cid)?;

            let revision: u64 = tx
                .query_row(
                    "SELECT COALESCE(MAX(revision), 0) FROM state_revisions WHERE cell_id = ?",
                    [&cid],
                    |row| row.get::<_, i64>(0),
                )
                .map_err(|e| AzulejosError::Storage(e.to_string()))
                .and_then(rev_from_db)?;

            let (updated_by, updated_at) = if revision > 0 {
                let (tid_str, committed_at): (String, String) = tx
                    .query_row(
                        "SELECT transition_id, committed_at \
                         FROM state_revisions WHERE cell_id = ? AND revision = ?",
                        rusqlite::params![&cid, rev_to_db(revision)?],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .map_err(|e| AzulejosError::Storage(e.to_string()))?;
                let tid = parse_transition_id(&tid_str)?;
                let ts = chrono::DateTime::parse_from_rfc3339(&committed_at)
                    .map(|dt| dt.with_timezone(&Utc))
                    .map_err(|e| {
                        AzulejosError::Storage(format!("invalid timestamp '{committed_at}': {e}"))
                    })?;
                (tid, ts)
            } else {
                (TransitionId::new(), Utc::now())
            };

            let digest = ContentDigest::of_json(&data).map_err(AzulejosError::Serialization)?;

            states.push(CellState {
                cell_id,
                revision,
                data,
                digest,
                updated_at,
                updated_by,
            });
        }

        Ok(states)
    }

    async fn restore_all(&self, states: Vec<CellState>) -> Result<()> {
        debug!(count = states.len(), "restoring all cell states to SQLite");
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?;

        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        // Clear existing state.
        tx.execute_batch("DELETE FROM state_kv; DELETE FROM state_revisions;")
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        // Re-insert from snapshot after verifying content digests.
        for state in &states {
            let computed =
                ContentDigest::of_json(&state.data).map_err(AzulejosError::Serialization)?;
            if computed != state.digest {
                return Err(AzulejosError::Storage(format!(
                    "snapshot digest mismatch for cell {}: expected {}, computed {}",
                    state.cell_id, state.digest.0, computed.0
                )));
            }
            let cid = state.cell_id.0.to_string();
            for (key, value) in &state.data {
                let value_json = serde_json::to_string(value)?;
                tx.execute(
                    "INSERT INTO state_kv (cell_id, key, value_json) VALUES (?, ?, ?)",
                    rusqlite::params![&cid, key, &value_json],
                )
                .map_err(|e| AzulejosError::Storage(e.to_string()))?;
            }

            if state.revision > 0 {
                let now = state.updated_at.to_rfc3339();
                let tid_str = state.updated_by.0.to_string();
                let digest_str = state.digest.0.clone();
                let empty_patch_json = serde_json::to_string(&StatePatch::empty())?;
                // Store a single synthetic revision entry capturing current state.
                tx.execute(
                    "INSERT INTO state_revisions \
                     (cell_id, revision, transition_id, patch_json, digest_before, digest_after, committed_at) \
                     VALUES (?, ?, ?, ?, ?, ?, ?)",
                    rusqlite::params![
                        &cid,
                        rev_to_db(state.revision)?,
                        &tid_str,
                        &empty_patch_json,
                        &digest_str,
                        &digest_str,
                        &now
                    ],
                )
                .map_err(|e| AzulejosError::Storage(e.to_string()))?;
            }
        }

        tx.commit()
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        Ok(())
    }
}
