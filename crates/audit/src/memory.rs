use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use azulejos_core::error::{AzulejosError, Result};
use azulejos_core::ids::{AuditId, TraceId, TransitionId};
use azulejos_core::receipt::Receipt;
use azulejos_core::transition::TransitionResult;

use crate::AuditRecord;

/// In-memory audit log for testing.
///
/// Stores receipts keyed by `TransitionId`. Provides `get_stored_sync` for
/// direct access in tests without going through the async trait.
pub struct InMemoryAuditLog {
    receipts: Arc<Mutex<HashMap<TransitionId, Receipt>>>,
}

impl InMemoryAuditLog {
    pub fn new() -> Self {
        Self {
            receipts: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Synchronous receipt lookup for use in test assertions.
    pub fn get_stored_sync(&self, transition_id: &TransitionId) -> Option<Receipt> {
        self.receipts
            .lock()
            .unwrap()
            .get(transition_id)
            .cloned()
    }
}

impl Default for InMemoryAuditLog {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl crate::AuditLog for InMemoryAuditLog {
    async fn record_transition(
        &self,
        _result: &TransitionResult,
        receipt: &Receipt,
    ) -> Result<AuditId> {
        let id = AuditId::new();
        self.receipts
            .lock()
            .unwrap()
            .insert(receipt.transition_id.clone(), receipt.clone());
        Ok(id)
    }

    async fn get_trace(&self, _trace_id: &TraceId) -> Result<Vec<AuditRecord>> {
        Ok(vec![])
    }

    async fn get_receipt(&self, transition_id: &TransitionId) -> Result<Receipt> {
        self.receipts
            .lock()
            .unwrap()
            .get(transition_id)
            .cloned()
            .ok_or_else(|| {
                AzulejosError::Internal(format!(
                    "receipt not found for transition {:?}",
                    transition_id
                ))
            })
    }
}
