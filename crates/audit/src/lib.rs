use azulejos_core::error::Result;
use azulejos_core::ids::{AuditId, CellId, ContentDigest, TraceId, TransitionId};
use azulejos_core::receipt::Receipt;
use azulejos_core::transition::{TransitionResult, TransitionStatus};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// A single audit event row, as stored in `audit_records`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditRecord {
    pub id: AuditId,
    pub cell_id: CellId,
    pub transition_id: TransitionId,
    pub trace_id: TraceId,
    pub event_type: String,
    pub created_at: DateTime<Utc>,
    /// SHA-256 of the previous AuditRecord's canonical JSON for this cell.
    /// `None` for the first record of a cell (genesis).
    pub prev_record_digest: Option<ContentDigest>,
    /// SHA-256 of the associated `Receipt` JSON, binding the receipt into the
    /// per-cell Merkle audit chain. `None` only for legacy rows migrated from
    /// older databases.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receipt_digest: Option<ContentDigest>,
}

/// Map a `TransitionStatus` to its string event type stored in `audit_records`.
pub(crate) fn transition_status_to_event_type(status: &TransitionStatus) -> &'static str {
    match status {
        TransitionStatus::Ok => "TransitionOk",
        TransitionStatus::Failed { .. } => "TransitionFailed",
        TransitionStatus::Panicked { .. } => "TransitionPanicked",
        TransitionStatus::LimitExceeded { .. } => "LimitExceeded",
        TransitionStatus::Conflict { .. } => "Conflict",
    }
}

/// Trait for the audit/trace layer.
///
/// Backend: SQLite (append-only). Every execution event is recorded.
/// There is no opt-out. Receipts are generated from recorded transition data.
#[async_trait::async_trait]
pub trait AuditLog: Send + Sync {
    /// Record a completed transition and persist its receipt atomically.
    async fn record_transition(
        &self,
        result: &TransitionResult,
        receipt: &Receipt,
    ) -> Result<AuditId>;

    /// Retrieve all audit records for a trace, ordered by creation time.
    async fn get_trace(&self, trace_id: &TraceId) -> Result<Vec<AuditRecord>>;

    /// Retrieve a receipt by transition_id.
    async fn get_receipt(&self, transition_id: &TransitionId) -> Result<Receipt>;

    /// Retrieve a single audit record by transition_id.
    async fn get_audit_record(&self, transition_id: &TransitionId) -> Result<AuditRecord>;
}

pub mod memory;
pub mod schema;
pub mod sqlite;
