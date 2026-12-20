use azulejos_core::simulation::{InvariantId, InvariantKind, RegisteredInvariant};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

pub trait InvariantStore: Send + Sync {
    fn register(
        &self,
        name: String,
        kind: InvariantKind,
        created_epoch: u64,
    ) -> azulejos_core::error::Result<RegisteredInvariant>;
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
    ) -> azulejos_core::error::Result<RegisteredInvariant> {
        let id = InvariantId::new();
        let reg = RegisteredInvariant {
            id,
            name,
            kind,
            created_epoch,
        };
        let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        map.insert(id, reg.clone());
        Ok(reg)
    }

    fn list(&self) -> Vec<RegisteredInvariant> {
        let map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut list: Vec<RegisteredInvariant> = map.values().cloned().collect();
        list.sort_by_key(|i| (i.created_epoch, i.id.0));
        list
    }

    fn get(&self, id: InvariantId) -> Option<RegisteredInvariant> {
        let map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        map.get(&id).cloned()
    }

    fn remove(&self, id: InvariantId) -> bool {
        let mut map = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        map.remove(&id).is_some()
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
}

impl InvariantStore for SqliteInvariantStore {
    fn register(
        &self,
        name: String,
        kind: InvariantKind,
        created_epoch: u64,
    ) -> azulejos_core::error::Result<RegisteredInvariant> {
        let id = InvariantId::new();
        let reg = RegisteredInvariant {
            id,
            name,
            kind,
            created_epoch,
        };
        let blob = serde_json::to_vec(&reg)?;
        let db = self.conn.lock().map_err(|_| {
            azulejos_core::error::AzulejosError::Storage("sqlite mutex poisoned".into())
        })?;
        db.execute(
            "INSERT OR REPLACE INTO invariants (id, payload) VALUES (?1, ?2)",
            rusqlite::params![id.0.to_string(), blob],
        )
        .map_err(|e| {
            azulejos_core::error::AzulejosError::Storage(format!("invariant register failed: {e}"))
        })?;
        Ok(reg)
    }

    fn list(&self) -> Vec<RegisteredInvariant> {
        let Ok(db) = self.conn.lock() else {
            return Vec::new();
        };
        let Ok(mut stmt) = db.prepare("SELECT id, payload FROM invariants") else {
            return Vec::new();
        };
        let Ok(rows) = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
        }) else {
            return Vec::new();
        };
        let mut list: Vec<RegisteredInvariant> = rows
            .filter_map(|r| r.ok())
            .filter_map(|(id_s, blob)| {
                let reg: RegisteredInvariant = serde_json::from_slice(&blob).ok()?;
                (reg.id.0.to_string() == id_s).then_some(reg)
            })
            .collect();
        list.sort_by_key(|i| (i.created_epoch, i.id.0));
        list
    }

    fn get(&self, id: InvariantId) -> Option<RegisteredInvariant> {
        let db = self.conn.lock().ok()?;
        let blob: Vec<u8> = db
            .query_row(
                "SELECT payload FROM invariants WHERE id = ?1",
                rusqlite::params![id.0.to_string()],
                |r| r.get(0),
            )
            .ok()?;
        serde_json::from_slice(&blob).ok()
    }

    fn remove(&self, id: InvariantId) -> bool {
        let Ok(db) = self.conn.lock() else {
            return false;
        };
        match db.execute(
            "DELETE FROM invariants WHERE id = ?1",
            rusqlite::params![id.0.to_string()],
        ) {
            Ok(n) => n > 0,
            Err(e) => {
                tracing::error!(error = %e, "invariant_store remove failed");
                false
            }
        }
    }
}
