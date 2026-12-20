use azulejos_core::cell::{Cell, CellStatus};
use azulejos_core::error::{AzulejosError, Result};
use azulejos_core::ids::CellId;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use uuid::Uuid;

/// Registry of deployed cells, keyed by `CellId`.
///
/// Provides lifecycle management: register new cells, look them up,
/// list all cells, and update status as cells transition through their
/// lifecycle state machine.
#[async_trait::async_trait]
pub trait CellRegistry: Send + Sync {
    /// Register a newly created cell.
    async fn register(&self, cell: Cell) -> Result<()>;

    /// Retrieve a cell by ID. Returns `CellNotFound` if absent.
    async fn get(&self, id: &CellId) -> Result<Cell>;

    /// List all registered cells.
    async fn list(&self) -> Result<Vec<Cell>>;

    /// Update the lifecycle status of a cell in place.
    async fn update_status(&self, id: &CellId, status: CellStatus) -> Result<()>;

    /// Atomically check that the cell is `Idle` and set it to `Running`.
    ///
    /// Returns `Ok(())` if the claim succeeded, or an error if the cell is not
    /// idle (status conflict) or not found. This prevents the TOCTOU race where
    /// two concurrent invoke requests both observe `Idle` before either sets `Running`.
    async fn try_claim_running(&self, id: &CellId) -> Result<()>;

    /// Atomically transition `Running -> Idle` only if the cell is currently `Running`.
    ///
    /// Prevents completion handlers from overwriting a concurrent `Terminated`
    /// or `Suspended` status back to `Idle`.
    async fn release_running(&self, id: &CellId) -> Result<()>;

    /// Replace all cells with the provided snapshot data.
    ///
    /// Clears all existing cells then re-registers the provided cells verbatim.
    /// Called exclusively by the snapshot restore path while the tick lock is held.
    async fn restore_all(&self, cells: Vec<Cell>) -> Result<()>;

    /// Update the policy for a cell (creates a new policy digest; old audit receipts remain valid).
    async fn update_policy(&self, id: &CellId, policy: azulejos_core::policy::Policy)
        -> Result<()>;
}

/// In-memory `CellRegistry` backed by a `RwLock<HashMap>`.
///
/// Suitable for M1/testing. Not persistent across restarts.
pub struct InMemoryCellRegistry {
    cells: Arc<RwLock<HashMap<CellId, Cell>>>,
}

impl InMemoryCellRegistry {
    pub fn new() -> Self {
        Self {
            cells: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}

impl Default for InMemoryCellRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl CellRegistry for InMemoryCellRegistry {
    async fn register(&self, cell: Cell) -> Result<()> {
        self.cells.write().await.insert(cell.id.clone(), cell);
        Ok(())
    }

    async fn get(&self, id: &CellId) -> Result<Cell> {
        self.cells
            .read()
            .await
            .get(id)
            .cloned()
            .ok_or_else(|| AzulejosError::CellNotFound(id.to_string()))
    }

    async fn list(&self) -> Result<Vec<Cell>> {
        let mut cells: Vec<Cell> = self.cells.read().await.values().cloned().collect();
        cells.sort_by_key(|c| c.id.0);
        Ok(cells)
    }

    async fn update_status(&self, id: &CellId, status: CellStatus) -> Result<()> {
        let mut map = self.cells.write().await;
        match map.get_mut(id) {
            Some(cell) => {
                if cell.status == CellStatus::Terminated && status != CellStatus::Terminated {
                    return Err(AzulejosError::InvalidLifecycleTransition(format!(
                        "cannot transition terminated cell {id} to {status:?}"
                    )));
                }
                cell.status = status;
                Ok(())
            }
            None => Err(AzulejosError::CellNotFound(id.to_string())),
        }
    }

    async fn try_claim_running(&self, id: &CellId) -> Result<()> {
        let mut map = self.cells.write().await;
        match map.get_mut(id) {
            None => Err(AzulejosError::CellNotFound(id.to_string())),
            Some(cell) if cell.status != CellStatus::Idle => {
                Err(AzulejosError::CellNotIdle(format!("{:?}", cell.status)))
            }
            Some(cell) => {
                cell.status = CellStatus::Running;
                Ok(())
            }
        }
    }

    async fn release_running(&self, id: &CellId) -> Result<()> {
        let mut map = self.cells.write().await;
        if let Some(cell) = map.get_mut(id) {
            if cell.status == CellStatus::Running {
                cell.status = CellStatus::Idle;
            }
        }
        Ok(())
    }

    async fn restore_all(&self, cells: Vec<Cell>) -> Result<()> {
        let mut map = self.cells.write().await;
        map.clear();
        for cell in cells {
            map.insert(cell.id.clone(), cell);
        }
        Ok(())
    }

    async fn update_policy(
        &self,
        id: &CellId,
        policy: azulejos_core::policy::Policy,
    ) -> Result<()> {
        let mut map = self.cells.write().await;
        match map.get_mut(id) {
            Some(cell) => {
                cell.policy = policy;
                Ok(())
            }
            None => Err(AzulejosError::CellNotFound(id.to_string())),
        }
    }
}

// ── SQLite-backed registry ────────────────────────────────────────────────────

/// SQLite-backed `CellRegistry`.
///
/// Uses `BEGIN IMMEDIATE` in `try_claim_running` to obtain an exclusive write
/// lock before the check-and-set, which is the SQLite equivalent of the
/// `RwLock` write-lock atomic compare-and-swap used by the in-memory version.
pub struct SqliteCellRegistry {
    conn: Arc<std::sync::Mutex<rusqlite::Connection>>,
}

impl SqliteCellRegistry {
    pub fn new(conn: Arc<std::sync::Mutex<rusqlite::Connection>>) -> Self {
        Self { conn }
    }
}

// ── private helpers ───────────────────────────────────────────────────────────

fn cid_str(id: &CellId) -> String {
    id.0.to_string()
}

fn parse_cid(s: &str) -> Result<CellId> {
    Uuid::parse_str(s)
        .map(CellId)
        .map_err(|e| AzulejosError::Storage(format!("invalid cell_id '{s}': {e}")))
}

fn deserialize_cell(
    id: &str,
    module_id_json: &str,
    policy_json: &str,
    role_json: &str,
    status_json: &str,
) -> Result<Cell> {
    Ok(Cell {
        id: parse_cid(id)?,
        module_id: serde_json::from_str(module_id_json)?,
        policy: serde_json::from_str(policy_json)?,
        role: serde_json::from_str(role_json)?,
        status: serde_json::from_str(status_json)?,
    })
}

// ── trait impl ────────────────────────────────────────────────────────────────

#[async_trait::async_trait]
impl CellRegistry for SqliteCellRegistry {
    async fn register(&self, cell: Cell) -> Result<()> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?;
        let id = cid_str(&cell.id);
        let module_id = serde_json::to_string(&cell.module_id)?;
        let policy_json = serde_json::to_string(&cell.policy)?;
        let role = serde_json::to_string(&cell.role)?;
        let status = serde_json::to_string(&cell.status)?;

        conn.execute(
            // Idempotent upsert: registering the same cell_id twice (e.g. on retry after
            // a partial failure) overwrites with the latest data rather than silently ignoring.
            "INSERT OR REPLACE INTO cells (id, module_id, policy_json, role, status) \
             VALUES (?, ?, ?, ?, ?)",
            rusqlite::params![&id, &module_id, &policy_json, &role, &status],
        )
        .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        Ok(())
    }

    async fn get(&self, id: &CellId) -> Result<Cell> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?;
        let id_str = cid_str(id);

        match conn.query_row(
            "SELECT id, module_id, policy_json, role, status FROM cells WHERE id = ?",
            [&id_str],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                ))
            },
        ) {
            Ok((id, mid, policy, role, status)) => {
                deserialize_cell(&id, &mid, &policy, &role, &status)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Err(AzulejosError::CellNotFound(id_str)),
            Err(e) => Err(AzulejosError::Storage(e.to_string())),
        }
    }

    async fn list(&self) -> Result<Vec<Cell>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?;

        let mut stmt = conn
            .prepare("SELECT id, module_id, policy_json, role, status FROM cells ORDER BY id ASC")
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        let rows: Vec<(String, String, String, String, String)> = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                ))
            })
            .map_err(|e| AzulejosError::Storage(e.to_string()))?
            .collect::<std::result::Result<_, _>>()
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        rows.into_iter()
            .map(|(id, mid, policy, role, status)| {
                deserialize_cell(&id, &mid, &policy, &role, &status)
            })
            .collect()
    }

    async fn update_status(&self, id: &CellId, status: CellStatus) -> Result<()> {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?;
        let id_str = cid_str(id);

        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        let current_json: String =
            match tx.query_row("SELECT status FROM cells WHERE id = ?", [&id_str], |row| {
                row.get(0)
            }) {
                Ok(s) => s,
                Err(rusqlite::Error::QueryReturnedNoRows) => {
                    return Err(AzulejosError::CellNotFound(id_str));
                }
                Err(e) => return Err(AzulejosError::Storage(e.to_string())),
            };

        let current: CellStatus = serde_json::from_str(&current_json)?;
        if current == CellStatus::Terminated && status != CellStatus::Terminated {
            return Err(AzulejosError::InvalidLifecycleTransition(format!(
                "cannot transition terminated cell {id_str} to {status:?}"
            )));
        }

        let status_json = serde_json::to_string(&status)?;
        tx.execute(
            "UPDATE cells SET status = ? WHERE id = ?",
            rusqlite::params![&status_json, &id_str],
        )
        .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        tx.commit()
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;
        Ok(())
    }

    async fn try_claim_running(&self, id: &CellId) -> Result<()> {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?;
        let id_str = cid_str(id);

        // BEGIN IMMEDIATE acquires the write lock upfront, so no other writer
        // can sneak in between the status check and the UPDATE.
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        let status_json: String =
            match tx.query_row("SELECT status FROM cells WHERE id = ?", [&id_str], |row| {
                row.get(0)
            }) {
                Ok(s) => s,
                Err(rusqlite::Error::QueryReturnedNoRows) => {
                    return Err(AzulejosError::CellNotFound(id_str));
                }
                Err(e) => return Err(AzulejosError::Storage(e.to_string())),
            };

        let status: CellStatus = serde_json::from_str(&status_json)?;
        if status != CellStatus::Idle {
            return Err(AzulejosError::CellNotIdle(format!("{status:?}")));
        }

        let running_json = serde_json::to_string(&CellStatus::Running)?;
        tx.execute(
            "UPDATE cells SET status = ? WHERE id = ?",
            rusqlite::params![&running_json, &id_str],
        )
        .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        tx.commit()
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        Ok(())
    }

    async fn restore_all(&self, cells: Vec<Cell>) -> Result<()> {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?;

        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        tx.execute("DELETE FROM cells", [])
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        for cell in cells {
            let id = cid_str(&cell.id);
            let module_id = serde_json::to_string(&cell.module_id)?;
            let policy_json = serde_json::to_string(&cell.policy)?;
            let role = serde_json::to_string(&cell.role)?;
            let status = serde_json::to_string(&cell.status)?;
            tx.execute(
                "INSERT INTO cells (id, module_id, policy_json, role, status) VALUES (?, ?, ?, ?, ?)",
                rusqlite::params![&id, &module_id, &policy_json, &role, &status],
            )
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;
        }

        tx.commit()
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        Ok(())
    }

    async fn release_running(&self, id: &CellId) -> Result<()> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?;
        let id_str = cid_str(id);
        let running_json = serde_json::to_string(&CellStatus::Running)?;
        let idle_json = serde_json::to_string(&CellStatus::Idle)?;

        conn.execute(
            "UPDATE cells SET status = ? WHERE id = ? AND status = ?",
            rusqlite::params![&idle_json, &id_str, &running_json],
        )
        .map_err(|e| AzulejosError::Storage(e.to_string()))?;
        Ok(())
    }

    async fn update_policy(
        &self,
        id: &CellId,
        policy: azulejos_core::policy::Policy,
    ) -> Result<()> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?;
        let id_str = cid_str(id);
        let policy_json = serde_json::to_string(&policy)?;

        let affected = conn
            .execute(
                "UPDATE cells SET policy_json = ? WHERE id = ?",
                rusqlite::params![&policy_json, &id_str],
            )
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        if affected == 0 {
            Err(AzulejosError::CellNotFound(id_str))
        } else {
            Ok(())
        }
    }
}
