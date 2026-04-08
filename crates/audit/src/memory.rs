use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use azulejos_core::error::{AzulejosError, Result};
use azulejos_core::ids::{AuditId, CellId, ContentDigest, TraceId, TransitionId};
use azulejos_core::receipt::Receipt;
use azulejos_core::transition::TransitionResult;

use crate::{transition_status_to_event_type, AuditRecord};

/// In-memory audit log for testing.
///
/// Stores receipts and audit records keyed by `TransitionId`. Provides `get_stored_sync` for
/// direct access in tests without going through the async trait.
pub struct InMemoryAuditLog {
    receipts: Arc<Mutex<HashMap<TransitionId, Receipt>>>,
    records: Arc<Mutex<HashMap<TransitionId, AuditRecord>>>,
    last_record_per_cell: Arc<Mutex<HashMap<CellId, AuditRecord>>>,
}

impl InMemoryAuditLog {
    pub fn new() -> Self {
        Self {
            receipts: Arc::new(Mutex::new(HashMap::new())),
            records: Arc::new(Mutex::new(HashMap::new())),
            last_record_per_cell: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Synchronous receipt lookup for use in test assertions.
    pub fn get_stored_sync(&self, transition_id: &TransitionId) -> Option<Receipt> {
        self.receipts
            .lock()
            .ok()?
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
        result: &TransitionResult,
        receipt: &Receipt,
    ) -> Result<AuditId> {
        let id = AuditId::new();

        // Compute prev_record_digest from the last record for this cell.
        let prev_record_digest = {
            let last = self
                .last_record_per_cell
                .lock()
                .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?;
            match last.get(&result.cell_id) {
                None => None,
                Some(prev) => {
                    let digest = ContentDigest::of_json(prev)
                        .map_err(|e| AzulejosError::Storage(format!("chain digest error: {e}")))?;
                    Some(digest)
                }
            }
        };

        let record = AuditRecord {
            id: id.clone(),
            cell_id: result.cell_id.clone(),
            transition_id: result.transition_id.clone(),
            trace_id: result.trace_id.clone(),
            event_type: transition_status_to_event_type(&result.status).to_string(),
            created_at: chrono::Utc::now(),
            prev_record_digest,
        };

        self.last_record_per_cell
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?
            .insert(result.cell_id.clone(), record.clone());

        self.records
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?
            .insert(receipt.transition_id.clone(), record);

        self.receipts
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?
            .insert(receipt.transition_id.clone(), receipt.clone());

        Ok(id)
    }

    async fn get_trace(&self, trace_id: &TraceId) -> Result<Vec<AuditRecord>> {
        // Filter records by trace_id from the in-memory store.
        let records = self
            .records
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?;
        let mut matching: Vec<AuditRecord> = records
            .values()
            .filter(|r| r.trace_id == *trace_id)
            .cloned()
            .collect();
        matching.sort_by_key(|r| r.created_at);
        Ok(matching)
    }

    async fn get_receipt(&self, transition_id: &TransitionId) -> Result<Receipt> {
        self.receipts
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?
            .get(transition_id)
            .cloned()
            .ok_or_else(|| {
                AzulejosError::ReceiptNotFound(format!(
                    "receipt not found for transition {:?}",
                    transition_id
                ))
            })
    }

    async fn get_audit_record(&self, transition_id: &TransitionId) -> Result<AuditRecord> {
        self.records
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?
            .get(transition_id)
            .cloned()
            .ok_or_else(|| {
                AzulejosError::AuditRecordNotFound(format!(
                    "audit record not found for transition {:?}",
                    transition_id
                ))
            })
    }
}
