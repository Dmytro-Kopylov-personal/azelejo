use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use azulejos_core::simulation::{FailureScenario, RegisteredScenario, ScenarioId};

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
    /// Remove all MailboxFlood scenarios for a given cell after they are applied (one-shot).
    fn remove_mailbox_floods(&self, cell_id: &azulejos_core::ids::CellId);
}

pub struct InMemoryScenarioStore {
    inner: Arc<Mutex<HashMap<ScenarioId, RegisteredScenario>>>,
}

impl InMemoryScenarioStore {
    pub fn new() -> Self {
        Self { inner: Arc::new(Mutex::new(HashMap::new())) }
    }
}

impl Default for InMemoryScenarioStore {
    fn default() -> Self { Self::new() }
}

impl ScenarioStore for InMemoryScenarioStore {
    fn register(&self, scenario: FailureScenario, created_epoch: u64) -> RegisteredScenario {
        let id = ScenarioId::new();
        let reg = RegisteredScenario { id, scenario, created_epoch };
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
            if let FailureScenario::CellFault { remaining_ticks, .. } = &mut reg.scenario {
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
        map.retain(|_, reg| !matches!(&reg.scenario, FailureScenario::MailboxFlood { cell_id: cid, .. } if cid == cell_id));
    }
}
