use azulejos_core::error::{AzulejosError, Result};
use azulejos_core::ids::{AuditId, ContentDigest, TransitionId};
use azulejos_core::receipt::Receipt;
use azulejos_core::transition::TransitionResult;
use tracing::debug;

/// SQLite-backed audit log. Full implementation in M3.
pub struct SqliteAuditLog;

#[async_trait::async_trait]
impl crate::AuditLog for SqliteAuditLog {
    async fn record(&self, result: &TransitionResult) -> Result<AuditId> {
        debug!(
            transition_id = ?result.transition_id,
            cell_id = %result.cell_id,
            "recording transition (stub)"
        );
        Ok(AuditId::new())
    }

    async fn receipt(&self, transition_id: &TransitionId) -> Result<Receipt> {
        Err(AzulejosError::Internal(format!(
            "receipt not implemented yet for transition {:?}",
            transition_id
        )))
    }
}
