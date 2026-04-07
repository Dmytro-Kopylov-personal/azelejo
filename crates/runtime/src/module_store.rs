use azulejos_core::error::{AzulejosError, Result};
use azulejos_core::ids::ModuleId;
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
/// Suitable for M1/testing. Not persistent across restarts.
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

#[async_trait::async_trait]
impl ModuleStore for InMemoryModuleStore {
    async fn store(&self, id: &ModuleId, bytes: Vec<u8>) -> Result<()> {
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
