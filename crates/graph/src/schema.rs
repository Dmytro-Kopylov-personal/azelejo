use azulejos_core::error::{AzulejosError, Result};

/// Apply the graph DB schema to an open connection.
///
/// Uses `CREATE TABLE IF NOT EXISTS`, so safe to call on every startup.
pub fn apply_schema(conn: &rusqlite::Connection) -> Result<()> {
    conn.execute_batch(
        "
        CREATE TABLE IF NOT EXISTS graph_nodes (
            cell_id   TEXT PRIMARY KEY,
            role      TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS graph_edges (
            id        TEXT PRIMARY KEY,
            from_cell TEXT NOT NULL,
            to_cell   TEXT NOT NULL,
            kind_json TEXT NOT NULL,
            active    INTEGER NOT NULL DEFAULT 1
        );

        CREATE INDEX IF NOT EXISTS idx_edges_from   ON graph_edges(from_cell) WHERE active = 1;
        CREATE INDEX IF NOT EXISTS idx_edges_to     ON graph_edges(to_cell)   WHERE active = 1;
        CREATE INDEX IF NOT EXISTS idx_edges_active ON graph_edges(active);
        ",
    )
    .map_err(|e| AzulejosError::Storage(e.to_string()))
}
