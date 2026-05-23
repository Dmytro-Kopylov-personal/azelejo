use azulejos_core::simulation::{InvariantId, InvariantKind, RegisteredInvariant};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

pub trait InvariantStore: Send + Sync {
    fn register(
        &self,
        name: String,
        kind: InvariantKind,
        created_epoch: u64,
    ) -> RegisteredInvariant;
    fn list(&self) -> Vec<RegisteredInvariant>;
    fn get(&self, id: InvariantId) -> Option<RegisteredInvariant>;
    fn remove(&self, id: InvariantId) -> bool;
}

pub struct InMemoryInvariantStore {
    inner: Arc<Mutex<HashMap<InvariantId, RegisteredInvariant>>>,
}

impl InMemoryInvariantStore {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

impl Default for InMemoryInvariantStore {
    fn default() -> Self {
        Self::new()
    }
}

impl InvariantStore for InMemoryInvariantStore {
    fn register(
        &self,
        name: String,
        kind: InvariantKind,
        created_epoch: u64,
    ) -> RegisteredInvariant {
        let id = InvariantId::new();
        let reg = RegisteredInvariant {
            id,
            name,
            kind,
            created_epoch,
        };
        self.inner.lock().unwrap().insert(id, reg.clone());
        reg
    }

    fn list(&self) -> Vec<RegisteredInvariant> {
        self.inner.lock().unwrap().values().cloned().collect()
    }

    fn get(&self, id: InvariantId) -> Option<RegisteredInvariant> {
        self.inner.lock().unwrap().get(&id).cloned()
    }

    fn remove(&self, id: InvariantId) -> bool {
        self.inner.lock().unwrap().remove(&id).is_some()
    }
}

/// SQLite-backed [`InvariantStore`] (shared catalog DB).
pub struct SqliteInvariantStore {
    conn: Arc<Mutex<rusqlite::Connection>>,
}

impl SqliteInvariantStore {
    pub fn new(conn: Arc<Mutex<rusqlite::Connection>>) -> azulejos_core::error::Result<Self> {
        {
            let db = conn.lock().map_err(|_| {
                azulejos_core::error::AzulejosError::Internal("sqlite mutex poisoned".into())
            })?;
            db.execute_batch(
                "CREATE TABLE IF NOT EXISTS invariants (id TEXT PRIMARY KEY NOT NULL, payload BLOB NOT NULL);\n",
            )
            .map_err(|e| azulejos_core::error::AzulejosError::Storage(format!("invariants schema: {e}")))?;
        }
        Ok(Self { conn })
    }

    fn load_all(&self) -> azulejos_core::error::Result<HashMap<InvariantId, RegisteredInvariant>> {
        let db = self.conn.lock().map_err(|_| {
            azulejos_core::error::AzulejosError::Internal("sqlite mutex poisoned".into())
        })?;
        let mut stmt = db
            .prepare("SELECT id, payload FROM invariants")
            .map_err(|e| {
                azulejos_core::error::AzulejosError::Storage(format!("invariants stmt: {e}"))
            })?;
        let rows = stmt
            .query_map([], |row| {
                let id_s: String = row.get(0)?;
                let payload: Vec<u8> = row.get(1)?;
                Ok((id_s, payload))
            })
            .map_err(|e| {
                azulejos_core::error::AzulejosError::Storage(format!("invariants q: {e}"))
            })?;
        let mut out = HashMap::new();
        for row in rows {
            let (id_s, blob) =
                row.map_err(|e| azulejos_core::error::AzulejosError::Storage(e.to_string()))?;
            let reg: RegisteredInvariant =
                serde_json::from_slice(&blob).map_err(azulejos_core::error::AzulejosError::from)?;
            if reg.id.0.to_string() != id_s {
                return Err(azulejos_core::error::AzulejosError::Internal(
                    "invariant id mismatch in DB".into(),
                ));
            }
            out.insert(reg.id, reg);
        }
        Ok(out)
    }

    fn persist_map(
        &self,
        map: &HashMap<InvariantId, RegisteredInvariant>,
    ) -> azulejos_core::error::Result<()> {
        let db = self.conn.lock().map_err(|_| {
            azulejos_core::error::AzulejosError::Internal("sqlite mutex poisoned".into())
        })?;
        let tx = db
            .unchecked_transaction()
            .map_err(|e| azulejos_core::error::AzulejosError::Storage(e.to_string()))?;
        tx.execute_batch("DELETE FROM invariants;")
            .map_err(|e| azulejos_core::error::AzulejosError::Storage(e.to_string()))?;
        for reg in map.values() {
            let blob =
                serde_json::to_vec(reg).map_err(azulejos_core::error::AzulejosError::from)?;
            let id = reg.id.0.to_string();
            tx.execute(
                "INSERT INTO invariants (id, payload) VALUES (?1, ?2)",
                rusqlite::params![id, blob],
            )
            .map_err(|e| azulejos_core::error::AzulejosError::Storage(e.to_string()))?;
        }
        tx.commit()
            .map_err(|e| azulejos_core::error::AzulejosError::Storage(e.to_string()))?;
        Ok(())
    }
}

impl InvariantStore for SqliteInvariantStore {
    fn register(
        &self,
        name: String,
        kind: InvariantKind,
        created_epoch: u64,
    ) -> RegisteredInvariant {
        let id = InvariantId::new();
        let reg = RegisteredInvariant {
            id,
            name,
            kind,
            created_epoch,
        };
        if let Err(e) = self.load_all().and_then(|mut m| {
            m.insert(reg.id, reg.clone());
            self.persist_map(&m)
        }) {
            tracing::error!(error = %e, "invariant_store register sqlite failed");
        }
        reg
    }

    fn list(&self) -> Vec<RegisteredInvariant> {
        self.load_all()
            .map(|m| m.into_values().collect())
            .unwrap_or_default()
    }

    fn get(&self, id: InvariantId) -> Option<RegisteredInvariant> {
        self.load_all().ok()?.get(&id).cloned()
    }

    fn remove(&self, id: InvariantId) -> bool {
        let Ok(mut map) = self.load_all() else {
            return false;
        };
        let ok = map.remove(&id).is_some();
        if ok && self.persist_map(&map).is_err() {
            tracing::error!("invariant_store remove persist failed");
        }
        ok
    }
}
