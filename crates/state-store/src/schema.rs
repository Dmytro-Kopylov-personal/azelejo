use azulejos_core::error::{AzulejosError, Result};

/// Apply the full DB schema to an open connection.
///
/// All statements use `CREATE TABLE IF NOT EXISTS` so this is safe to call
/// on every startup — it is a no-op when the tables already exist.
pub fn apply_schema(conn: &rusqlite::Connection) -> Result<()> {
    conn.execute_batch(
        "
        CREATE TABLE IF NOT EXISTS cells (
            id          TEXT PRIMARY KEY,
            module_id   TEXT NOT NULL,
            policy_json TEXT NOT NULL,
            role        TEXT NOT NULL,
            status      TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS state_revisions (
            cell_id          TEXT NOT NULL,
            revision         INTEGER NOT NULL,
            transition_id    TEXT NOT NULL,
            patch_json       TEXT NOT NULL,
            digest_before    TEXT NOT NULL,
            digest_after     TEXT NOT NULL,
            committed_at     TEXT NOT NULL,
            PRIMARY KEY (cell_id, revision)
        );

        CREATE TABLE IF NOT EXISTS state_kv (
            cell_id    TEXT NOT NULL,
            key        TEXT NOT NULL,
            value_json TEXT NOT NULL,
            PRIMARY KEY (cell_id, key)
        );
        ",
    )
    .map_err(|e| AzulejosError::Storage(e.to_string()))
}
