use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use azulejos_core::simulation::{InvariantId, InvariantKind, RegisteredInvariant};

pub trait InvariantStore: Send + Sync {
    fn register(&self, name: String, kind: InvariantKind, created_epoch: u64) -> RegisteredInvariant;
    fn list(&self) -> Vec<RegisteredInvariant>;
    fn get(&self, id: InvariantId) -> Option<RegisteredInvariant>;
    fn remove(&self, id: InvariantId) -> bool;
}

pub struct InMemoryInvariantStore {
    inner: Arc<Mutex<HashMap<InvariantId, RegisteredInvariant>>>,
}

impl InMemoryInvariantStore {
    pub fn new() -> Self {
        Self { inner: Arc::new(Mutex::new(HashMap::new())) }
    }
}

impl Default for InMemoryInvariantStore {
    fn default() -> Self { Self::new() }
}

impl InvariantStore for InMemoryInvariantStore {
    fn register(&self, name: String, kind: InvariantKind, created_epoch: u64) -> RegisteredInvariant {
        let id = InvariantId::new();
        let reg = RegisteredInvariant { id, name, kind, created_epoch };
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
