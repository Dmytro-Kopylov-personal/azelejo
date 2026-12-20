use azulejos_core::error::{AzulejosError, Result};
use azulejos_core::ids::ModuleId;
use rusqlite::OptionalExtension as _;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

/// Persistent store for raw WASM module bytes, keyed by content-addressed `ModuleId`.
///
/// The module store is separate from the wasmtime compilation cache: it holds the raw
/// bytes so that new runtime instances can compile modules on demand. The compiled
/// `wasmtime::Module` cache lives in `WasmtimeEngine` and is keyed by the same `ModuleId`.
#[async_trait::async_trait]
pub trait ModuleStore: Send + Sync {
    /// Persist WASM bytes under the given `ModuleId`.
    async fn store(&self, id: &ModuleId, bytes: Vec<u8>) -> Result<()>;

    /// Load raw WASM bytes for the given `ModuleId`.
    async fn load(&self, id: &ModuleId) -> Result<Vec<u8>>;

    /// Check whether a module with the given `ModuleId` exists.
    async fn exists(&self, id: &ModuleId) -> Result<bool>;
}

/// In-memory `ModuleStore` backed by a `RwLock<HashMap>`.
///
/// Suitable for testing only. Loses all modules on restart.
pub struct InMemoryModuleStore {
    modules: Arc<RwLock<HashMap<ModuleId, Vec<u8>>>>,
}

impl InMemoryModuleStore {
    pub fn new() -> Self {
        Self {
            modules: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}

impl Default for InMemoryModuleStore {
    fn default() -> Self {
        Self::new()
    }
}

fn verify_module_digest(id: &ModuleId, bytes: &[u8]) -> Result<()> {
    let actual = ModuleId::from_wasm_bytes(bytes);
    if actual != *id {
        return Err(AzulejosError::Wasm(
            "module_id does not match SHA-256 of wasm bytes".into(),
        ));
    }
    Ok(())
}

#[async_trait::async_trait]
impl ModuleStore for InMemoryModuleStore {
    async fn store(&self, id: &ModuleId, bytes: Vec<u8>) -> Result<()> {
        verify_module_digest(id, &bytes)?;
        self.modules.write().await.insert(id.clone(), bytes);
        Ok(())
    }

    async fn load(&self, id: &ModuleId) -> Result<Vec<u8>> {
        self.modules
            .read()
            .await
            .get(id)
            .cloned()
            .ok_or_else(|| AzulejosError::ModuleNotFound(id.0.clone()))
    }

    async fn exists(&self, id: &ModuleId) -> Result<bool> {
        Ok(self.modules.read().await.contains_key(id))
    }
}

// ── SQLite-backed module store ────────────────────────────────────────────────

/// SQLite-backed `ModuleStore`.
///
/// Stores raw WASM bytes in the `wasm_modules` table (BLOB column).
/// Survives restarts; modules are deduplicated by content-addressed `ModuleId`.
pub struct SqliteModuleStore {
    conn: Arc<std::sync::Mutex<rusqlite::Connection>>,
}

impl SqliteModuleStore {
    pub fn new(conn: Arc<std::sync::Mutex<rusqlite::Connection>>) -> Result<Self> {
        {
            let db = conn
                .lock()
                .map_err(|_| AzulejosError::Storage("sqlite lock poisoned".into()))?;
            db.execute_batch(
                "CREATE TABLE IF NOT EXISTS wasm_modules (
                    id    TEXT PRIMARY KEY,
                    bytes BLOB NOT NULL
                );",
            )
            .map_err(|e| AzulejosError::Storage(format!("wasm_modules schema: {e}")))?;
        }
        Ok(Self { conn })
    }
}

#[async_trait::async_trait]
impl ModuleStore for SqliteModuleStore {
    async fn store(&self, id: &ModuleId, bytes: Vec<u8>) -> Result<()> {
        verify_module_digest(id, &bytes)?;
        let conn = Arc::clone(&self.conn);
        let id_str = id.0.clone();
        tokio::task::spawn_blocking(move || {
            let db = conn
                .lock()
                .map_err(|_| AzulejosError::Storage("sqlite lock poisoned".into()))?;
            db.execute(
                "INSERT OR IGNORE INTO wasm_modules (id, bytes) VALUES (?1, ?2)",
                rusqlite::params![id_str, bytes],
            )
            .map_err(|e| AzulejosError::Storage(format!("module store insert: {e}")))?;
            Ok(())
        })
        .await
        .map_err(|e| AzulejosError::Internal(format!("spawn_blocking: {e}")))?
    }

    async fn load(&self, id: &ModuleId) -> Result<Vec<u8>> {
        let conn = Arc::clone(&self.conn);
        let id_str = id.0.clone();
        tokio::task::spawn_blocking(move || {
            let db = conn
                .lock()
                .map_err(|_| AzulejosError::Storage("sqlite lock poisoned".into()))?;
            let bytes: Option<Vec<u8>> = db
                .query_row(
                    "SELECT bytes FROM wasm_modules WHERE id = ?1",
                    rusqlite::params![id_str],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|e| AzulejosError::Storage(format!("module load: {e}")))?;
            bytes.ok_or(AzulejosError::ModuleNotFound(id_str))
        })
        .await
        .map_err(|e| AzulejosError::Internal(format!("spawn_blocking: {e}")))?
    }

    async fn exists(&self, id: &ModuleId) -> Result<bool> {
        let conn = Arc::clone(&self.conn);
        let id_str = id.0.clone();
        tokio::task::spawn_blocking(move || {
            let db = conn
                .lock()
                .map_err(|_| AzulejosError::Storage("sqlite lock poisoned".into()))?;
            let count: i64 = db
                .query_row(
                    "SELECT COUNT(*) FROM wasm_modules WHERE id = ?1",
                    rusqlite::params![id_str],
                    |row| row.get(0),
                )
                .map_err(|e| AzulejosError::Storage(format!("module exists: {e}")))?;
            Ok(count > 0)
        })
        .await
        .map_err(|e| AzulejosError::Internal(format!("spawn_blocking: {e}")))?
    }
}
