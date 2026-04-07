use azulejos_core::error::Result;
use azulejos_core::ids::{AuditId, TransitionId};
use azulejos_core::receipt::Receipt;
use azulejos_core::transition::TransitionResult;

/// Trait for the audit/trace layer.
///
/// Backend: SQLite (append-only). Every execution event is recorded.
/// There is no opt-out. Receipts are generated from recorded transition data.
#[async_trait::async_trait]
pub trait AuditLog: Send + Sync {
    /// Record a completed transition result.
    async fn record(&self, result: &TransitionResult) -> Result<AuditId>;

    /// Generate a Receipt from a previously recorded transition.
    async fn receipt(&self, transition_id: &TransitionId) -> Result<Receipt>;
}

pub mod sqlite;
