//! Optional file-backed SQLite audit trail for MCP JSON-RPC exchanges (not sandbox cell state).

use std::sync::{Arc, Mutex};

use anyhow::Context;
use chrono::Utc;
use rusqlite::Connection;
use serde_json::Value;

const PREVIEW_MAX: usize = 16_384;

/// When `AZULEJOS_MCP_AUDIT_DB` is set to a filesystem path, each completed JSON-RPC request
/// (with a response) is appended as one row. This survives process restarts. Ephemeral
/// `:memory:` sandbox state does not survive restarts; durable sandboxes configured via
/// `AZULEJOS_MCP_SANDBOX_DATA` persist SQLite state across restarts (excluding in-memory mailboxes).
pub struct McpAuditLog {
    conn: Mutex<Connection>,
}

impl McpAuditLog {
    pub fn open_from_env() -> anyhow::Result<Option<Arc<Self>>> {
        let path = match std::env::var("AZULEJOS_MCP_AUDIT_DB") {
            Ok(p) if !p.trim().is_empty() => p,
            _ => return Ok(None),
        };
        let conn =
            Connection::open(&path).with_context(|| format!("open MCP audit database {path:?}"))?;
        conn.pragma_update(None, "journal_mode", "WAL")
            .context("set WAL mode on MCP audit database")?;
        conn.pragma_update(None, "synchronous", "NORMAL")
            .context("set synchronous=NORMAL on MCP audit database")?;
        conn.busy_timeout(std::time::Duration::from_secs(5))
            .context("set busy_timeout on MCP audit database")?;
        conn.execute_batch(
            r"
            CREATE TABLE IF NOT EXISTS mcp_exchange (
                id            INTEGER PRIMARY KEY AUTOINCREMENT,
                ts            TEXT NOT NULL,
                rpc_json_id   TEXT NOT NULL,
                method        TEXT NOT NULL,
                tool_name     TEXT,
                session_id    TEXT,
                request_line  TEXT NOT NULL,
                response_json TEXT NOT NULL,
                jsonrpc_error INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS idx_mcp_exchange_ts ON mcp_exchange(ts);
            ",
        )?;
        tracing::info!(path = %path, "MCP audit log enabled (JSON-RPC exchanges)");
        Ok(Some(Arc::new(Self {
            conn: Mutex::new(conn),
        })))
    }

    pub fn record_request_response(
        &self,
        method: &str,
        rpc_id: &Value,
        params: &Value,
        request_line: &str,
        response_json: &str,
        jsonrpc_error: bool,
    ) -> anyhow::Result<()> {
        let ts = Utc::now().to_rfc3339();
        let rpc_json_id = rpc_id.to_string();
        let tool_name = if method == "tools/call" {
            params
                .get("name")
                .and_then(|v| v.as_str())
                .map(str::to_string)
        } else {
            None
        };
        let session_id = params
            .get("arguments")
            .and_then(|a| a.get("session_id"))
            .and_then(|v| v.as_str())
            .map(str::to_string);

        let g = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("audit mutex poisoned"))?;
        g.execute(
            r"INSERT INTO mcp_exchange (ts, rpc_json_id, method, tool_name, session_id, request_line, response_json, jsonrpc_error)
              VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            rusqlite::params![
                ts,
                rpc_json_id,
                method,
                tool_name,
                session_id,
                truncate(request_line, PREVIEW_MAX),
                truncate(response_json, PREVIEW_MAX),
                jsonrpc_error as i32,
            ],
        )?;
        Ok(())
    }
}

fn truncate(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_string();
    }
    let cut = (0..=max)
        .rev()
        .find(|&i| s.is_char_boundary(i))
        .unwrap_or(0);
    format!("{}… [truncated {} bytes]", &s[..cut], s.len() - cut)
}
