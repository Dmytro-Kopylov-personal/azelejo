//! MCP over newline-delimited JSON-RPC on stdio (no rmcp — stays on stable rustc without darling 1.88).

use std::sync::Arc;

use serde::Serialize;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

/// Maximum JSON-RPC request line length accepted on stdio (4 MiB, enough for
/// base64-encoded 2 MiB WASM modules plus JSON framing).
const MAX_MCP_LINE_BYTES: usize = 4 * 1024 * 1024;

async fn read_bounded_line(
    reader: &mut BufReader<tokio::io::Stdin>,
    out: &mut Vec<u8>,
) -> std::io::Result<Option<bool>> {
    out.clear();
    let mut exceeded = false;
    loop {
        let buf = reader.fill_buf().await?;
        if buf.is_empty() {
            return if out.is_empty() && !exceeded {
                Ok(None)
            } else {
                Ok(Some(exceeded))
            };
        }
        if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
            let chunk = &buf[..=pos];
            if !exceeded {
                if out.len().saturating_add(chunk.len()) > MAX_MCP_LINE_BYTES {
                    exceeded = true;
                    out.clear();
                } else {
                    out.extend_from_slice(chunk);
                }
            }
            let consumed = pos + 1;
            reader.consume(consumed);
            return Ok(Some(exceeded));
        }
        let consumed = buf.len();
        if !exceeded {
            if out.len().saturating_add(consumed) > MAX_MCP_LINE_BYTES {
                exceeded = true;
                out.clear();
            } else {
                out.extend_from_slice(buf);
            }
        }
        reader.consume(consumed);
    }
}

#[derive(Clone)]
pub struct StdioServe {
    svc: Arc<crate::AzulejosMcp>,
    audit: Option<Arc<crate::mcp_audit::McpAuditLog>>,
}

impl StdioServe {
    pub fn new(svc: Arc<crate::AzulejosMcp>) -> Self {
        let audit = match crate::mcp_audit::McpAuditLog::open_from_env() {
            Ok(a) => a,
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "AZULEJOS_MCP_AUDIT_DB set but database could not be opened; continuing without file audit"
                );
                None
            }
        };
        Self { svc, audit }
    }

    /// Read JSON-RPC from stdin one line at a time; write responses to stdout. Logs on stderr only.
    pub async fn run(&self) -> anyhow::Result<()> {
        let mut stdin = BufReader::new(tokio::io::stdin());
        let mut stdout = tokio::io::stdout();
        let mut raw_buf = Vec::new();

        loop {
            let exceeded = match read_bounded_line(&mut stdin, &mut raw_buf).await? {
                None => break,
                Some(ex) => ex,
            };
            if exceeded {
                tracing::warn!(
                    max_bytes = MAX_MCP_LINE_BYTES,
                    "JSON-RPC line exceeded maximum length"
                );
                reply_error(
                    &mut stdout,
                    Value::Null,
                    -32600,
                    format!("Invalid Request: line exceeds {MAX_MCP_LINE_BYTES} bytes"),
                )
                .await?;
                continue;
            }
            let line = match std::str::from_utf8(&raw_buf) {
                Ok(s) => s.trim(),
                Err(e) => {
                    reply_error(
                        &mut stdout,
                        Value::Null,
                        -32700,
                        format!("Parse error: invalid UTF-8: {e}"),
                    )
                    .await?;
                    continue;
                }
            };
            if line.is_empty() {
                continue;
            }

            let raw_val: Value = match serde_json::from_str(line) {
                Ok(v) => v,
                Err(e) => {
                    tracing::warn!(error = %e, "bad JSON-RPC line");
                    reply_error(
                        &mut stdout,
                        Value::Null,
                        -32700,
                        format!("Parse error: {e}"),
                    )
                    .await?;
                    continue;
                }
            };

            let Some(obj) = raw_val.as_object() else {
                reply_error(&mut stdout, Value::Null, -32600, "Invalid Request").await?;
                continue;
            };

            let id_opt = obj.get("id").cloned();
            let version_ok = obj.get("jsonrpc").and_then(|v| v.as_str()) == Some("2.0");
            let method_opt = obj.get("method").and_then(|v| v.as_str());

            if !version_ok || method_opt.is_none() {
                let err_id = id_opt.unwrap_or(Value::Null);
                reply_error(&mut stdout, err_id, -32600, "Invalid Request").await?;
                continue;
            }
            let method = method_opt.unwrap_or_default().to_string();
            let params = obj.get("params").cloned().unwrap_or(Value::Null);

            // Absent "id" key => JSON-RPC notification. Explicit "id": null => request.
            let Some(id) = id_opt else {
                Self::maybe_log_notification(&method);
                continue;
            };

            let result = dispatch_request(&self.svc, &method, &params).await;

            if let Some(audit) = self.audit.as_ref().map(Arc::clone) {
                let method = method.clone();
                let rpc_id = id.clone();
                let params = params.clone();
                let request_line = line.to_string();
                let response_for_audit = match &result {
                    Ok(ref v) => {
                        json!({"jsonrpc": "2.0", "id": rpc_id.clone(), "result": v}).to_string()
                    }
                    Err(ref e) => json!({
                        "jsonrpc": "2.0",
                        "id": rpc_id.clone(),
                        "error": { "code": e.code, "message": e.message }
                    })
                    .to_string(),
                };
                let is_jsonrpc_error = result.is_err();
                let audit_task = tokio::task::spawn_blocking(move || {
                    audit.record_request_response(
                        &method,
                        &rpc_id,
                        &params,
                        &request_line,
                        &response_for_audit,
                        is_jsonrpc_error,
                    )
                });
                match audit_task.await {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => tracing::warn!(error = %e, "mcp audit insert failed"),
                    Err(e) => tracing::warn!(error = %e, "mcp audit task failed"),
                }
            }

            match result {
                Ok(v) => reply_ok(&mut stdout, id.clone(), v).await?,
                Err(e) => reply_error(&mut stdout, id, e.code, e.message).await?,
            }
        }
        Ok(())
    }

    fn maybe_log_notification(method: &str) {
        if method != "notifications/initialized" && method != "initialized" {
            tracing::debug!(method = %method, "ignored notification");
        }
    }
}

#[derive(Debug)]
struct RpcError {
    code: i32,
    message: String,
}

async fn reply_ok(stdout: &mut tokio::io::Stdout, id: Value, result: Value) -> std::io::Result<()> {
    let resp = serde_json::json!({ "jsonrpc": "2.0", "id": id, "result": result });
    let mut line = serde_json::to_string(&resp)?;
    line.push('\n');
    stdout.write_all(line.as_bytes()).await?;
    stdout.flush().await?;
    Ok(())
}

async fn reply_error(
    stdout: &mut tokio::io::Stdout,
    id: Value,
    code: i32,
    message: impl Into<String>,
) -> std::io::Result<()> {
    let msg = message.into();
    let resp = serde_json::json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": msg }
    });
    let mut line = serde_json::to_string(&resp)?;
    line.push('\n');
    stdout.write_all(line.as_bytes()).await?;
    stdout.flush().await?;
    Ok(())
}

#[derive(Debug, Clone, Serialize)]
struct ToolMeta {
    name: String,
    description: String,
    #[serde(rename = "inputSchema")]
    input_schema: Value,
}

fn tool(name: &'static str, description: &'static str, input_schema: Value) -> ToolMeta {
    ToolMeta {
        name: name.to_string(),
        description: description.to_string(),
        input_schema,
    }
}

fn tool_catalog() -> Vec<ToolMeta> {
    let session_only = json!({
        "type": "object",
        "properties": {
            "session_id": {
                "type": "string",
                "description": "Returned by sandbox_create"
            }
        },
        "required": ["session_id"]
    });

    vec![
        tool(
            "sandbox_create",
            "Create a new isolated Azulejos sandbox (in-memory SQLite by default, or durable WAL SQLite when AZULEJOS_MCP_SANDBOX_DATA is set). Returns session_id.",
            json!({
                "type": "object",
                "properties": {
                    "label": {
                        "type": "string",
                        "description": "Optional label for audit lists only"
                    }
                }
            }),
        ),
        tool(
            "sandbox_destroy",
            "Destroy a sandbox (drop all state for that session_id).",
            session_only.clone(),
        ),
        tool(
            "sandbox_list",
            "List sandboxes with ids and metadata.",
            json!({ "type": "object", "properties": {} }),
        ),
        tool(
            "module_upload_base64",
            "Upload WASM (base64). Returns module_id. WASI imports rejected (determinism contract).",
            json!({
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "wasm_base64": {
                        "type": "string",
                        "description": "Standard base64 (no data: URL prefix)"
                    }
                },
                "required": ["session_id", "wasm_base64"]
            }),
        ),
        tool(
            "cell_create",
            "Create a cell. Policy is chosen from role automatically.",
            json!({
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "module_id": {
                        "type": "string",
                        "description": "64-char hex module_id from upload response"
                    },
                    "role": {
                        "type": "string",
                        "description": "Worker, Supervisor, Gateway, Sensor, or Actuator"
                    }
                },
                "required": ["session_id", "module_id", "role"]
            }),
        ),
        tool("cell_list", "List cells in the sandbox.", session_only.clone()),
        tool(
            "cell_get",
            "GET /cells/:id",
            json!({
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "cell_id": { "type": "string" }
                },
                "required": ["session_id", "cell_id"]
            }),
        ),
        tool(
            "cell_get_state",
            "GET /cells/:id/state — revision and data digests.",
            json!({
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "cell_id": { "type": "string" }
                },
                "required": ["session_id", "cell_id"]
            }),
        ),
        tool(
            "cell_get_state_history",
            "GET /cells/:id/state/history",
            json!({
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "cell_id": { "type": "string" }
                },
                "required": ["session_id", "cell_id"]
            }),
        ),
        tool(
            "cell_invoke",
            "POST /cells/:id/invoke — direct transition (+ optional receipt in body).",
            json!({
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "cell_id": { "type": "string" },
                    "payload_base64": { "type": "string" }
                },
                "required": ["session_id", "cell_id"]
            }),
        ),
        tool(
            "tick_once",
            "POST /tick — one global epoch; Idle cells in topo order.",
            session_only.clone(),
        ),
        tool(
            "tick_history_get",
            "GET /tick-history?limit=50",
            session_only.clone(),
        ),
        tool(
            "snapshot_take",
            "POST /snapshots — checkpoint metadata.",
            session_only.clone(),
        ),
        tool("snapshot_list", "GET /snapshots", session_only.clone()),
        tool(
            "snapshot_get",
            "GET /snapshots/:id full JSON",
            json!({
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "snapshot_id": { "type": "string" }
                },
                "required": ["session_id", "snapshot_id"]
            }),
        ),
        tool(
            "transition_get",
            "GET /transitions/:id",
            json!({
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "transition_id": { "type": "string" }
                },
                "required": ["session_id", "transition_id"]
            }),
        ),
        tool(
            "transition_receipt",
            "GET /transitions/:id/receipt — audit digests for calculations",
            json!({
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "transition_id": { "type": "string" }
                },
                "required": ["session_id", "transition_id"]
            }),
        ),
        tool(
            "docs_get",
            "Load docs excerpt: quickstart | wasm_modules | determinism (truncated).",
            json!({
                "type": "object",
                "properties": {
                    "topic": {
                        "type": "string",
                        "description": "quickstart | wasm_modules | determinism",
                        "enum": ["quickstart", "wasm_modules", "determinism"]
                    }
                },
                "required": ["topic"]
            }),
        ),
    ]
}

fn wrap_tool_text(text: String, is_error: bool) -> Value {
    serde_json::json!({
        "content": [{"type":"text","text": text}],
        "isError": is_error
    })
}

async fn dispatch_request(
    svc: &Arc<crate::AzulejosMcp>,
    method: &str,
    params: &Value,
) -> Result<Value, RpcError> {
    match method {
        "initialize" => Ok(initialize_result(params)),
        "tools/list" => Ok(tools_list_value()),
        "tools/call" => {
            let name = params
                .get("name")
                .and_then(|v| v.as_str())
                .ok_or_else(|| RpcError {
                    code: -32602,
                    message: "tools/call: missing name".into(),
                })?;
            let args = params.get("arguments").cloned().unwrap_or(json!({}));
            let raw = svc.handle_tool(name, args).await;
            let is_error = serde_json::from_str::<serde_json::Value>(&raw)
                .ok()
                .is_some_and(|v| {
                    v.get("error")
                        .is_some_and(|e| e.as_str().is_some() || e.is_object())
                        || v.get("http_status")
                            .and_then(|s| s.as_u64())
                            .is_some_and(|code| code >= 400)
                });
            Ok(wrap_tool_text(raw, is_error))
        }
        "ping" => Ok(json!({})),
        _ => Err(RpcError {
            code: -32601,
            message: format!("Method not found: {method}"),
        }),
    }
}

fn initialize_result(params: &Value) -> Value {
    let pv = params
        .get("protocolVersion")
        .and_then(|v| v.as_str())
        .unwrap_or("2024-11-05");

    tracing::debug!(client_protocol_version = %pv, "initialize");

    json!({
        "protocolVersion": "2024-11-05",
        "capabilities": { "tools": { "listChanged": false } },
        "serverInfo": {
            "name": "azulejos-mcp",
            "version": env!("CARGO_PKG_VERSION"),
        },
    })
}

fn tools_list_value() -> Value {
    json!({"tools": tool_catalog()})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn dispatch_request_sets_is_error_on_http_4xx_and_false_on_200() {
        let svc = Arc::new(crate::AzulejosMcp::new());

        let create_resp = dispatch_request(
            &svc,
            "tools/call",
            &json!({ "name": "sandbox_create", "arguments": {} }),
        )
        .await
        .expect("sandbox_create succeeds");
        assert_eq!(create_resp["isError"], false);
        let created: Value =
            serde_json::from_str(create_resp["content"][0]["text"].as_str().unwrap()).unwrap();
        let session_id = created["session_id"].as_str().unwrap();

        let list_resp = dispatch_request(
            &svc,
            "tools/call",
            &json!({
                "name": "cell_list",
                "arguments": { "session_id": session_id }
            }),
        )
        .await
        .expect("cell_list dispatches");
        assert_eq!(list_resp["isError"], false);

        let missing_resp = dispatch_request(
            &svc,
            "tools/call",
            &json!({
                "name": "cell_get",
                "arguments": {
                    "session_id": session_id,
                    "cell_id": uuid::Uuid::new_v4().to_string()
                }
            }),
        )
        .await
        .expect("cell_get dispatches");
        assert_eq!(missing_resp["isError"], true);
    }
}
