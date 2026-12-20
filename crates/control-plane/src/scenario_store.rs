use azulejos_core::simulation::{FailureScenario, RegisteredScenario, ScenarioId};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

pub trait ScenarioStore: Send + Sync {
    fn register(
        &self,
        scenario: FailureScenario,
        created_epoch: u64,
    ) -> azulejos_core::error::Result<RegisteredScenario>;
    fn list(&self) -> Vec<RegisteredScenario>;
    fn get(&self, id: ScenarioId) -> Option<RegisteredScenario>;
    fn remove(&self, id: ScenarioId) -> bool;
    /// Returns all currently registered scenarios (for tick enforcement).
    fn all_active(&self) -> Vec<RegisteredScenario>;
    /// Update a CellFault's remaining_ticks in-place (decrement).
    /// Removes the scenario if remaining_ticks reaches 0.
    fn decrement_cell_fault(&self, id: ScenarioId);
    /// Update a CellSuspend's remaining_ticks in-place (decrement).
    /// Removes the scenario if remaining_ticks reaches 0.
    fn decrement_cell_suspend(&self, id: ScenarioId);
    /// Remove all MailboxFlood scenarios for a given cell after they are applied (one-shot).
    fn remove_mailbox_floods(&self, cell_id: &azulejos_core::ids::CellId);
}

pub struct InMemoryScenarioStore {
    inner: Arc<Mutex<HashMap<ScenarioId, RegisteredScenario>>>,
}

impl InMemoryScenarioStore {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

impl Default for InMemoryScenarioStore {
    fn default() -> Self {
        Self::new()
    }
}

impl ScenarioStore for InMemoryScenarioStore {
    fn register(
        &self,
        scenario: FailureScenario,
        created_epoch: u64,
    ) -> azulejos_core::error::Result<RegisteredScenario> {
        let id = ScenarioId::new();
        let reg = RegisteredScenario {
            id,
            scenario,
            created_epoch,
        };
        let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        map.insert(id, reg.clone());
        Ok(reg)
    }

    fn list(&self) -> Vec<RegisteredScenario> {
        let map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut list: Vec<RegisteredScenario> = map.values().cloned().collect();
        list.sort_by_key(|s| (s.created_epoch, s.id.0));
        list
    }

    fn get(&self, id: ScenarioId) -> Option<RegisteredScenario> {
        let map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        map.get(&id).cloned()
    }

    fn remove(&self, id: ScenarioId) -> bool {
        let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        map.remove(&id).is_some()
    }

    fn all_active(&self) -> Vec<RegisteredScenario> {
        self.list()
    }

    fn decrement_cell_fault(&self, id: ScenarioId) {
        let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let remove = if let Some(reg) = map.get_mut(&id) {
            if let FailureScenario::CellFault {
                remaining_ticks, ..
            } = &mut reg.scenario
            {
                *remaining_ticks = remaining_ticks.saturating_sub(1);
                *remaining_ticks == 0
            } else {
                false
            }
        } else {
            false
        };
        if remove {
            map.remove(&id);
        }
    }

    fn decrement_cell_suspend(&self, id: ScenarioId) {
        let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let remove = if let Some(reg) = map.get_mut(&id) {
            if let FailureScenario::CellSuspend {
                remaining_ticks, ..
            } = &mut reg.scenario
            {
                *remaining_ticks = remaining_ticks.saturating_sub(1);
                *remaining_ticks == 0
            } else {
                false
            }
        } else {
            false
        };
        if remove {
            map.remove(&id);
        }
    }

    fn remove_mailbox_floods(&self, cell_id: &azulejos_core::ids::CellId) {
        let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        map.retain(|_, reg| {
            !matches!(&reg.scenario, FailureScenario::MailboxFlood { cell_id: cid, .. } if cid == cell_id)
        });
    }
}

/// SQLite-backed [`ScenarioStore`] (shared catalog DB).
pub struct SqliteScenarioStore {
    conn: Arc<Mutex<rusqlite::Connection>>,
}

impl SqliteScenarioStore {
    pub fn new(conn: Arc<Mutex<rusqlite::Connection>>) -> azulejos_core::error::Result<Self> {
        {
            let db = conn.lock().map_err(|_| {
                azulejos_core::error::AzulejosError::Internal("sqlite mutex poisoned".into())
            })?;
            db.execute_batch(
                "CREATE TABLE IF NOT EXISTS failure_scenarios (id TEXT PRIMARY KEY NOT NULL, payload BLOB NOT NULL);\n",
            )
            .map_err(|e| {
                azulejos_core::error::AzulejosError::Storage(format!("failure_scenarios schema: {e}"))
            })?;
        }
        Ok(Self { conn })
    }

    fn load_all_locked(
        db: &rusqlite::Connection,
    ) -> azulejos_core::error::Result<Vec<RegisteredScenario>> {
        let mut stmt = db
            .prepare("SELECT id, payload FROM failure_scenarios")
            .map_err(|e| {
                azulejos_core::error::AzulejosError::Storage(format!("failure_scenarios stmt: {e}"))
            })?;
        let rows = stmt
            .query_map([], |row| {
                let id_s: String = row.get(0)?;
                let payload: Vec<u8> = row.get(1)?;
                Ok((id_s, payload))
            })
            .map_err(|e| {
                azulejos_core::error::AzulejosError::Storage(format!("failure_scenarios q: {e}"))
            })?;
        let mut out = Vec::new();
        for row in rows {
            let (id_s, blob) =
                row.map_err(|e| azulejos_core::error::AzulejosError::Storage(e.to_string()))?;
            let reg: RegisteredScenario =
                serde_json::from_slice(&blob).map_err(azulejos_core::error::AzulejosError::from)?;
            if reg.id.0.to_string() != id_s {
                return Err(azulejos_core::error::AzulejosError::Internal(
                    "scenario id mismatch in DB".into(),
                ));
            }
            out.push(reg);
        }
        out.sort_by_key(|s| (s.created_epoch, s.id.0));
        Ok(out)
    }

    fn mutate_one(&self, id: ScenarioId, f: impl FnOnce(&mut RegisteredScenario) -> bool) {
        let mut db = match self.conn.lock() {
            Ok(g) => g,
            Err(_) => {
                tracing::error!("scenario_store sqlite mutex poisoned");
                return;
            }
        };
        let tx = match db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate) {
            Ok(t) => t,
            Err(e) => {
                tracing::error!(error = %e, "scenario_store tx begin failed");
                return;
            }
        };
        let id_str = id.0.to_string();
        let row: std::result::Result<Vec<u8>, _> = tx.query_row(
            "SELECT payload FROM failure_scenarios WHERE id = ?1",
            rusqlite::params![&id_str],
            |r| r.get(0),
        );
        let blob = match row {
            Ok(b) => b,
            Err(rusqlite::Error::QueryReturnedNoRows) => return,
            Err(e) => {
                tracing::error!(error = %e, "scenario_store select failed");
                return;
            }
        };
        let mut reg: RegisteredScenario = match serde_json::from_slice(&blob) {
            Ok(r) => r,
            Err(e) => {
                tracing::error!(error = %e, "scenario_store deserialize failed");
                return;
            }
        };
        let should_remove = f(&mut reg);
        let res = if should_remove {
            tx.execute(
                "DELETE FROM failure_scenarios WHERE id = ?1",
                rusqlite::params![&id_str],
            )
            .map(|_| ())
        } else {
            match serde_json::to_vec(&reg) {
                Ok(new_blob) => tx
                    .execute(
                        "UPDATE failure_scenarios SET payload = ?2 WHERE id = ?1",
                        rusqlite::params![&id_str, new_blob],
                    )
                    .map(|_| ()),
                Err(e) => {
                    tracing::error!(error = %e, "scenario_store serialize failed");
                    return;
                }
            }
        };
        if let Err(e) = res.and_then(|()| tx.commit()) {
            tracing::error!(error = %e, "scenario_store mutate commit failed");
        }
    }
}

impl ScenarioStore for SqliteScenarioStore {
    fn register(
        &self,
        scenario: FailureScenario,
        created_epoch: u64,
    ) -> azulejos_core::error::Result<RegisteredScenario> {
        let id = ScenarioId::new();
        let reg = RegisteredScenario {
            id,
            scenario,
            created_epoch,
        };
        let blob = serde_json::to_vec(&reg)?;
        let db = self.conn.lock().map_err(|_| {
            azulejos_core::error::AzulejosError::Storage("sqlite mutex poisoned".into())
        })?;
        db.execute(
            "INSERT OR REPLACE INTO failure_scenarios (id, payload) VALUES (?1, ?2)",
            rusqlite::params![id.0.to_string(), blob],
        )
        .map_err(|e| {
            azulejos_core::error::AzulejosError::Storage(format!("scenario register failed: {e}"))
        })?;
        Ok(reg)
    }

    fn list(&self) -> Vec<RegisteredScenario> {
        let Ok(db) = self.conn.lock() else {
            return Vec::new();
        };
        Self::load_all_locked(&db).unwrap_or_default()
    }

    fn get(&self, id: ScenarioId) -> Option<RegisteredScenario> {
        let db = self.conn.lock().ok()?;
        let blob: Vec<u8> = db
            .query_row(
                "SELECT payload FROM failure_scenarios WHERE id = ?1",
                rusqlite::params![id.0.to_string()],
                |r| r.get(0),
            )
            .ok()?;
        serde_json::from_slice(&blob).ok()
    }

    fn remove(&self, id: ScenarioId) -> bool {
        let Ok(db) = self.conn.lock() else {
            return false;
        };
        match db.execute(
            "DELETE FROM failure_scenarios WHERE id = ?1",
            rusqlite::params![id.0.to_string()],
        ) {
            Ok(n) => n > 0,
            Err(e) => {
                tracing::error!(error = %e, "scenario_store remove failed");
                false
            }
        }
    }

    fn all_active(&self) -> Vec<RegisteredScenario> {
        self.list()
    }

    fn decrement_cell_fault(&self, id: ScenarioId) {
        self.mutate_one(id, |reg| {
            if let FailureScenario::CellFault {
                remaining_ticks, ..
            } = &mut reg.scenario
            {
                *remaining_ticks = remaining_ticks.saturating_sub(1);
                *remaining_ticks == 0
            } else {
                false
            }
        });
    }

    fn decrement_cell_suspend(&self, id: ScenarioId) {
        self.mutate_one(id, |reg| {
            if let FailureScenario::CellSuspend {
                remaining_ticks, ..
            } = &mut reg.scenario
            {
                *remaining_ticks = remaining_ticks.saturating_sub(1);
                *remaining_ticks == 0
            } else {
                false
            }
        });
    }

    fn remove_mailbox_floods(&self, cell_id: &azulejos_core::ids::CellId) {
        let mut db = match self.conn.lock() {
            Ok(g) => g,
            Err(_) => return,
        };
        let tx = match db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate) {
            Ok(t) => t,
            Err(_) => return,
        };
        let Ok(all) = Self::load_all_locked(&tx) else {
            return;
        };
        for reg in all {
            if matches!(&reg.scenario, FailureScenario::MailboxFlood { cell_id: cid, .. } if cid == cell_id)
            {
                let _ = tx.execute(
                    "DELETE FROM failure_scenarios WHERE id = ?1",
                    rusqlite::params![reg.id.0.to_string()],
                );
            }
        }
        let _ = tx.commit();
    }
}
