use azulejos_core::error::Result;
use azulejos_core::ids::{AuditId, CellId, TraceId, TransitionId};
use azulejos_core::receipt::Receipt;
use azulejos_core::transition::TransitionResult;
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
}

/// Trait for the audit/trace layer.
///
/// Backend: SQLite (append-only). Every execution event is recorded.
/// There is no opt-out. Receipts are generated from recorded transition data.
#[async_trait::async_trait]
pub trait AuditLog: Send + Sync {
    /// Record a completed transition and persist its receipt atomically.
    async fn record_transition(&self, result: &TransitionResult, receipt: &Receipt) -> Result<AuditId>;

    /// Retrieve all audit records for a trace, ordered by creation time.
    async fn get_trace(&self, trace_id: &TraceId) -> Result<Vec<AuditRecord>>;

    /// Retrieve a receipt by transition_id.
    async fn get_receipt(&self, transition_id: &TransitionId) -> Result<Receipt>;
}

pub mod schema;
pub mod sqlite;
pub mod memory;
