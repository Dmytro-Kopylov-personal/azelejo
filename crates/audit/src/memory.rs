use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use azulejos_core::error::{AzulejosError, Result};
use azulejos_core::ids::{AuditId, CellId, ContentDigest, TraceId, TransitionId};
use azulejos_core::receipt::Receipt;
use azulejos_core::transition::TransitionResult;

use crate::{transition_status_to_event_type, AuditRecord};

#[derive(Default)]
struct InMemoryAuditData {
    receipts: HashMap<TransitionId, Receipt>,
    records: HashMap<TransitionId, AuditRecord>,
    last_record_per_cell: HashMap<CellId, AuditRecord>,
}

/// In-memory audit log for testing.
///
/// Stores receipts and audit records keyed by `TransitionId`. Provides `get_stored_sync` for
/// direct access in tests without going through the async trait.
pub struct InMemoryAuditLog {
    data: Arc<Mutex<InMemoryAuditData>>,
}

impl InMemoryAuditLog {
    pub fn new() -> Self {
        Self {
            data: Arc::new(Mutex::new(InMemoryAuditData::default())),
        }
    }

    /// Synchronous receipt lookup for use in test assertions.
    pub fn get_stored_sync(&self, transition_id: &TransitionId) -> Option<Receipt> {
        self.data.lock().ok()?.receipts.get(transition_id).cloned()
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
        if result.transition_id != receipt.transition_id || result.cell_id != receipt.cell_id {
            return Err(AzulejosError::Internal(
                "audit record_transition mismatch between result and receipt IDs".into(),
            ));
        }

        let receipt_digest =
            ContentDigest::of_json(receipt).map_err(AzulejosError::Serialization)?;
        let id = AuditId::new();
        let mut data = self
            .data
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?;

        // Idempotency guard: avoid overwriting existing records or breaking the chain.
        if let Some(existing) = data.records.get(&receipt.transition_id) {
            return Ok(existing.id.clone());
        }

        // Compute prev_record_digest atomically under the same lock so concurrent
        // transitions for the same cell cannot fork the Merkle chain.
        let prev_record_digest = match data.last_record_per_cell.get(&result.cell_id) {
            None => None,
            Some(prev) => {
                let digest = ContentDigest::of_json(prev)
                    .map_err(|e| AzulejosError::Storage(format!("chain digest error: {e}")))?;
                Some(digest)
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
            receipt_digest: Some(receipt_digest),
        };

        data.last_record_per_cell
            .insert(result.cell_id.clone(), record.clone());
        data.records.insert(receipt.transition_id.clone(), record);
        data.receipts
            .insert(receipt.transition_id.clone(), receipt.clone());

        Ok(id)
    }

    async fn get_trace(&self, trace_id: &TraceId) -> Result<Vec<AuditRecord>> {
        let data = self
            .data
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?;
        let mut matching: Vec<AuditRecord> = data
            .records
            .values()
            .filter(|r| r.trace_id == *trace_id)
            .cloned()
            .collect();
        matching.sort_by(|a, b| {
            a.created_at
                .cmp(&b.created_at)
                .then_with(|| a.id.0.cmp(&b.id.0))
        });
        Ok(matching)
    }

    async fn get_receipt(&self, transition_id: &TransitionId) -> Result<Receipt> {
        self.data
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?
            .receipts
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
        self.data
            .lock()
            .map_err(|_| AzulejosError::Storage("mutex poisoned".to_string()))?
            .records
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
