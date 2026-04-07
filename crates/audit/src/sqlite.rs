use azulejos_core::error::{AzulejosError, Result};
use azulejos_core::ids::{AuditId, CellId, ContentDigest, ModuleId, TraceId, TransitionId};
use azulejos_core::receipt::Receipt;
use azulejos_core::transition::{TransitionResult, TransitionStatus};
use chrono::Utc;
use std::sync::{Arc, Mutex};
use tracing::debug;
use uuid::Uuid;

use crate::AuditRecord;

/// SQLite-backed audit log.
///
/// The `rusqlite::Connection` is shared with the state-store (same file).
/// The mutex is held only for the duration of each individual DB operation.
pub struct SqliteAuditLog {
    conn: Arc<Mutex<rusqlite::Connection>>,
}

impl SqliteAuditLog {
    pub fn new(conn: Arc<Mutex<rusqlite::Connection>>) -> Self {
        Self { conn }
    }
}

// ── helpers ──────────────────────────────────────────────────────────────────

fn transition_status_to_event_type(status: &TransitionStatus) -> &'static str {
    match status {
        TransitionStatus::Ok => "TransitionOk",
        TransitionStatus::Failed { .. } => "TransitionFailed",
        TransitionStatus::Panicked { .. } => "TransitionPanicked",
        TransitionStatus::LimitExceeded { .. } => "LimitExceeded",
        TransitionStatus::Conflict { .. } => "Conflict",
    }
}

fn parse_cell_id(s: &str) -> Result<CellId> {
    Uuid::parse_str(s)
        .map(CellId)
        .map_err(|e| AzulejosError::Storage(format!("invalid cell_id '{s}': {e}")))
}

fn parse_transition_id(s: &str) -> Result<TransitionId> {
    Uuid::parse_str(s)
        .map(TransitionId)
        .map_err(|e| AzulejosError::Storage(format!("invalid transition_id '{s}': {e}")))
}

fn parse_trace_id(s: &str) -> Result<TraceId> {
    Uuid::parse_str(s)
        .map(TraceId)
        .map_err(|e| AzulejosError::Storage(format!("invalid trace_id '{s}': {e}")))
}

fn parse_audit_id(s: &str) -> Result<AuditId> {
    Uuid::parse_str(s)
        .map(AuditId)
        .map_err(|e| AzulejosError::Storage(format!("invalid audit_id '{s}': {e}")))
}

fn parse_timestamp(s: &str) -> Result<chrono::DateTime<Utc>> {
    chrono::DateTime::parse_from_rfc3339(s)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|e| AzulejosError::Storage(format!("invalid timestamp '{s}': {e}")))
}

// ── trait impl ────────────────────────────────────────────────────────────────

#[async_trait::async_trait]
impl crate::AuditLog for SqliteAuditLog {
    async fn record_transition(&self, result: &TransitionResult, receipt: &Receipt) -> Result<AuditId> {
        let audit_id = AuditId::new();
        debug!(
            audit_id = %audit_id.0,
            transition_id = %result.transition_id.0,
            cell_id = %result.cell_id.0,
            "recording transition and receipt"
        );

        let audit_id_str = audit_id.0.to_string();
        let cell_id_str = result.cell_id.0.to_string();
        let transition_id_str = result.transition_id.0.to_string();
        let trace_id_str = result.trace_id.0.to_string();
        let event_type = transition_status_to_event_type(&result.status);
        let payload_json = serde_json::to_string(result)?;
        let created_at = Utc::now().to_rfc3339();

        // Receipt fields
        let r_module_id = receipt.module_id.0.clone();
        let r_policy_digest = receipt.policy_digest.0.clone();
        let r_input_digest = receipt.input_digest.0.clone();
        let r_output_digest = receipt.output_digest.0.clone();
        let r_state_before = receipt.state_before_digest.0.clone();
        let r_state_after = receipt.state_after_digest.0.clone();
        let r_status = serde_json::to_string(&receipt.status)?;
        let r_timestamp = receipt.timestamp.to_rfc3339();

        let conn = self
            .conn
            .lock()
            .map_err(|_| AzulejosError::Storage("audit mutex poisoned".to_string()))?;

        conn.execute(
            "INSERT INTO audit_records \
             (id, cell_id, transition_id, trace_id, event_type, payload_json, created_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?)",
            rusqlite::params![
                &audit_id_str,
                &cell_id_str,
                &transition_id_str,
                &trace_id_str,
                event_type,
                &payload_json,
                &created_at,
            ],
        )
        .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        // INSERT OR IGNORE so a duplicate receipt (e.g. on retry) doesn't error.
        conn.execute(
            "INSERT OR IGNORE INTO receipts \
             (transition_id, cell_id, module_id, policy_digest, input_digest, \
              output_digest, state_before_digest, state_after_digest, status, timestamp) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            rusqlite::params![
                &transition_id_str,
                &cell_id_str,
                &r_module_id,
                &r_policy_digest,
                &r_input_digest,
                &r_output_digest,
                &r_state_before,
                &r_state_after,
                &r_status,
                &r_timestamp,
            ],
        )
        .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        Ok(audit_id)
    }

    async fn get_trace(&self, trace_id: &TraceId) -> Result<Vec<AuditRecord>> {
        let trace_id_str = trace_id.0.to_string();
        let conn = self
            .conn
            .lock()
            .map_err(|_| AzulejosError::Storage("audit mutex poisoned".to_string()))?;

        let mut stmt = conn
            .prepare(
                "SELECT id, cell_id, transition_id, trace_id, event_type, created_at \
                 FROM audit_records WHERE trace_id = ? ORDER BY created_at ASC",
            )
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        let rows: Vec<(String, String, String, String, String, String)> = stmt
            .query_map([&trace_id_str], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                ))
            })
            .map_err(|e| AzulejosError::Storage(e.to_string()))?
            .collect::<std::result::Result<_, _>>()
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        let mut records = Vec::with_capacity(rows.len());
        for (id_str, cell_id_str, tid_str, trid_str, event_type, created_at_str) in rows {
            records.push(AuditRecord {
                id: parse_audit_id(&id_str)?,
                cell_id: parse_cell_id(&cell_id_str)?,
                transition_id: parse_transition_id(&tid_str)?,
                trace_id: parse_trace_id(&trid_str)?,
                event_type,
                created_at: parse_timestamp(&created_at_str)?,
            });
        }

        Ok(records)
    }

    async fn get_receipt(&self, transition_id: &TransitionId) -> Result<Receipt> {
        let transition_id_str = transition_id.0.to_string();
        let conn = self
            .conn
            .lock()
            .map_err(|_| AzulejosError::Storage("audit mutex poisoned".to_string()))?;

        let row: (String, String, String, String, String, String, String, String, String, String) = conn
            .query_row(
                "SELECT transition_id, cell_id, module_id, policy_digest, input_digest, \
                        output_digest, state_before_digest, state_after_digest, status, timestamp \
                 FROM receipts WHERE transition_id = ?",
                [&transition_id_str],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, String>(5)?,
                        row.get::<_, String>(6)?,
                        row.get::<_, String>(7)?,
                        row.get::<_, String>(8)?,
                        row.get::<_, String>(9)?,
                    ))
                },
            )
            .map_err(|e| match e {
                rusqlite::Error::QueryReturnedNoRows => AzulejosError::Internal(format!(
                    "receipt not found for transition {}",
                    transition_id_str
                )),
                other => AzulejosError::Storage(other.to_string()),
            })?;

        let (tid_str, cid_str, mod_str, pol_str, in_str, out_str, sb_str, sa_str, st_str, ts_str) = row;

        let status: TransitionStatus = serde_json::from_str(&st_str)?;
        let timestamp = parse_timestamp(&ts_str)?;

        Ok(Receipt {
            transition_id: parse_transition_id(&tid_str)?,
            cell_id: parse_cell_id(&cid_str)?,
            module_id: ModuleId(mod_str),
            policy_digest: ContentDigest(pol_str),
            input_digest: ContentDigest(in_str),
            output_digest: ContentDigest(out_str),
            state_before_digest: ContentDigest(sb_str),
            state_after_digest: ContentDigest(sa_str),
            status,
            message_outcomes: vec![],
            timestamp,
        })
    }
}
