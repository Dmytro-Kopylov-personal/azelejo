use azulejos_core::simulation::{FailureScenario, RegisteredScenario, ScenarioId};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

pub trait ScenarioStore: Send + Sync {
    fn register(&self, scenario: FailureScenario, created_epoch: u64) -> RegisteredScenario;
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
    fn register(&self, scenario: FailureScenario, created_epoch: u64) -> RegisteredScenario {
        let id = ScenarioId::new();
        let reg = RegisteredScenario {
            id,
            scenario,
            created_epoch,
        };
        self.inner.lock().unwrap().insert(id, reg.clone());
        reg
    }

    fn list(&self) -> Vec<RegisteredScenario> {
        self.inner.lock().unwrap().values().cloned().collect()
    }

    fn get(&self, id: ScenarioId) -> Option<RegisteredScenario> {
        self.inner.lock().unwrap().get(&id).cloned()
    }

    fn remove(&self, id: ScenarioId) -> bool {
        self.inner.lock().unwrap().remove(&id).is_some()
    }

    fn all_active(&self) -> Vec<RegisteredScenario> {
        self.inner.lock().unwrap().values().cloned().collect()
    }

    fn decrement_cell_fault(&self, id: ScenarioId) {
        let mut map = self.inner.lock().unwrap();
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
        let mut map = self.inner.lock().unwrap();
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
        let mut map = self.inner.lock().unwrap();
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

    fn load_all(&self) -> azulejos_core::error::Result<HashMap<ScenarioId, RegisteredScenario>> {
        let db = self.conn.lock().map_err(|_| {
            azulejos_core::error::AzulejosError::Internal("sqlite mutex poisoned".into())
        })?;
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
        let mut out = HashMap::new();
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
            out.insert(reg.id, reg);
        }
        Ok(out)
    }

    fn persist_map(
        &self,
        map: &HashMap<ScenarioId, RegisteredScenario>,
    ) -> azulejos_core::error::Result<()> {
        let db = self.conn.lock().map_err(|_| {
            azulejos_core::error::AzulejosError::Internal("sqlite mutex poisoned".into())
        })?;
        let tx = db
            .unchecked_transaction()
            .map_err(|e| azulejos_core::error::AzulejosError::Storage(e.to_string()))?;
        tx.execute_batch("DELETE FROM failure_scenarios;")
            .map_err(|e| azulejos_core::error::AzulejosError::Storage(e.to_string()))?;
        for reg in map.values() {
            let blob =
                serde_json::to_vec(reg).map_err(azulejos_core::error::AzulejosError::from)?;
            let id = reg.id.0.to_string();
            tx.execute(
                "INSERT INTO failure_scenarios (id, payload) VALUES (?1, ?2)",
                rusqlite::params![id, blob],
            )
            .map_err(|e| azulejos_core::error::AzulejosError::Storage(e.to_string()))?;
        }
        tx.commit()
            .map_err(|e| azulejos_core::error::AzulejosError::Storage(e.to_string()))?;
        Ok(())
    }
}

impl ScenarioStore for SqliteScenarioStore {
    fn register(&self, scenario: FailureScenario, created_epoch: u64) -> RegisteredScenario {
        let id = ScenarioId::new();
        let reg = RegisteredScenario {
            id,
            scenario,
            created_epoch,
        };
        if let Err(e) = self.load_all().and_then(|mut m| {
            m.insert(reg.id, reg.clone());
            self.persist_map(&m)
        }) {
            tracing::error!(error = %e, "scenario_store register sqlite failed");
        }
        reg
    }

    fn list(&self) -> Vec<RegisteredScenario> {
        self.load_all()
            .map(|m| m.into_values().collect())
            .unwrap_or_default()
    }

    fn get(&self, id: ScenarioId) -> Option<RegisteredScenario> {
        self.load_all().ok()?.get(&id).cloned()
    }

    fn remove(&self, id: ScenarioId) -> bool {
        let Ok(mut map) = self.load_all() else {
            return false;
        };
        let ok = map.remove(&id).is_some();
        if ok && self.persist_map(&map).is_err() {
            tracing::error!("scenario_store remove persist failed");
        }
        ok
    }

    fn all_active(&self) -> Vec<RegisteredScenario> {
        self.list()
    }

    fn decrement_cell_fault(&self, id: ScenarioId) {
        let Ok(mut map) = self.load_all() else {
            return;
        };
        let mut remove = false;
        if let Some(reg) = map.get_mut(&id) {
            if let FailureScenario::CellFault {
                remaining_ticks, ..
            } = &mut reg.scenario
            {
                *remaining_ticks = remaining_ticks.saturating_sub(1);
                remove = *remaining_ticks == 0;
            }
        }
        if remove {
            map.remove(&id);
        }
        let _ = self.persist_map(&map);
    }

    fn decrement_cell_suspend(&self, id: ScenarioId) {
        let Ok(mut map) = self.load_all() else {
            return;
        };
        let mut remove = false;
        if let Some(reg) = map.get_mut(&id) {
            if let FailureScenario::CellSuspend {
                remaining_ticks, ..
            } = &mut reg.scenario
            {
                *remaining_ticks = remaining_ticks.saturating_sub(1);
                remove = *remaining_ticks == 0;
            }
        }
        if remove {
            map.remove(&id);
        }
        let _ = self.persist_map(&map);
    }

    fn remove_mailbox_floods(&self, cell_id: &azulejos_core::ids::CellId) {
        let Ok(mut map) = self.load_all() else {
            return;
        };
        map.retain(|_, reg| {
            !matches!(&reg.scenario, FailureScenario::MailboxFlood { cell_id: cid, .. } if cid == cell_id)
        });
        let _ = self.persist_map(&map);
    }
}
