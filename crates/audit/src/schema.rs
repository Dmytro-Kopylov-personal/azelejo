use azulejos_core::error::{AzulejosError, Result};

/// Apply the audit DB schema to an open connection.
///
/// All statements use `CREATE TABLE IF NOT EXISTS` so this is safe to call
/// on every startup — it is a no-op when the tables already exist.
pub fn apply_schema(conn: &rusqlite::Connection) -> Result<()> {
    conn.execute_batch(
        "
        CREATE TABLE IF NOT EXISTS audit_records (
            id                  TEXT PRIMARY KEY,
            cell_id             TEXT NOT NULL,
            transition_id       TEXT NOT NULL,
            trace_id            TEXT NOT NULL,
            event_type          TEXT NOT NULL,
            payload_json        TEXT NOT NULL,
            prev_record_digest  TEXT,
            created_at          TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS receipts (
            transition_id       TEXT PRIMARY KEY,
            cell_id             TEXT NOT NULL,
            module_id           TEXT NOT NULL,
            policy_digest       TEXT NOT NULL,
            input_digest        TEXT NOT NULL,
            output_digest       TEXT NOT NULL,
            state_before_digest TEXT NOT NULL,
            state_after_digest  TEXT NOT NULL,
            status              TEXT NOT NULL,
            timestamp           TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_audit_trace   ON audit_records(trace_id);
        CREATE INDEX IF NOT EXISTS idx_audit_cell    ON audit_records(cell_id);
        CREATE INDEX IF NOT EXISTS idx_receipts_cell ON receipts(cell_id);
        ",
    )
    .map_err(|e| AzulejosError::Storage(e.to_string()))
}
