use azulejos_core::error::{AzulejosError, Result};

/// Apply the audit DB schema to an open connection.
///
/// All statements use `CREATE TABLE IF NOT EXISTS` so this is safe to call
/// on every startup — it is a no-op when the tables already exist.
///
/// Also runs idempotent `ALTER TABLE` migrations so that databases created
/// before M7 (which lack `prev_record_digest`) are upgraded automatically.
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
            receipt_digest      TEXT,
            created_at          TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS receipts (
            transition_id         TEXT PRIMARY KEY,
            cell_id               TEXT NOT NULL,
            module_id             TEXT NOT NULL,
            policy_digest         TEXT NOT NULL,
            input_digest          TEXT NOT NULL,
            output_digest         TEXT NOT NULL,
            state_before_digest   TEXT NOT NULL,
            state_after_digest    TEXT NOT NULL,
            status                TEXT NOT NULL,
            message_outcomes_json TEXT NOT NULL DEFAULT '[]',
            timestamp             TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_audit_trace      ON audit_records(trace_id);
        CREATE INDEX IF NOT EXISTS idx_audit_cell       ON audit_records(cell_id);
        CREATE UNIQUE INDEX IF NOT EXISTS idx_audit_transition ON audit_records(transition_id);
        CREATE INDEX IF NOT EXISTS idx_receipts_cell    ON receipts(cell_id);
        ",
    )
    .map_err(|e| AzulejosError::Storage(e.to_string()))?;

    // Idempotent column migrations for databases created with older schemas.
    add_column_if_missing(conn, "audit_records", "prev_record_digest", "TEXT")?;
    add_column_if_missing(conn, "audit_records", "receipt_digest", "TEXT")?;
    add_column_if_missing(
        conn,
        "receipts",
        "message_outcomes_json",
        "TEXT NOT NULL DEFAULT '[]'",
    )?;

    Ok(())
}

fn add_column_if_missing(
    conn: &rusqlite::Connection,
    table: &str,
    column: &str,
    column_def: &str,
) -> Result<()> {
    let pragma_sql = format!("PRAGMA table_info({table})");
    let mut stmt = conn
        .prepare(&pragma_sql)
        .map_err(|e| AzulejosError::Storage(e.to_string()))?;
    let existing: Vec<String> = stmt
        .query_map([], |row| row.get::<_, String>(1))
        .map_err(|e| AzulejosError::Storage(e.to_string()))?
        .collect::<std::result::Result<_, _>>()
        .map_err(|e| AzulejosError::Storage(e.to_string()))?;

    if existing.iter().any(|name| name == column) {
        return Ok(());
    }

    let alter_sql = format!("ALTER TABLE {table} ADD COLUMN {column} {column_def}");
    conn.execute(&alter_sql, [])
        .map_err(|e| AzulejosError::Storage(e.to_string()))?;
    Ok(())
}
