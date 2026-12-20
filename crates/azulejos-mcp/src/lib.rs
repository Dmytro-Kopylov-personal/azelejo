//! Model Context Protocol server: isolated Azulejos sandboxes (SQLite catalog + control-plane).

mod http;
mod mcp_audit;
pub mod mcp_stdio;
mod sandbox;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use azulejos_core::graph::NodeRole;
use azulejos_core::{CreateCellRequest, Policy};
use base64::Engine as _;
use chrono::Utc;
use serde::Deserialize;

use crate::http::call_json_response;
use crate::sandbox::{
    acquire_sandbox_create_lock, build_file_sandbox_router, build_memory_sandbox_router,
    durable_db_path, sandbox_data_dir_from_env, sandbox_lock_path, sandbox_meta_path,
    scan_durable_sandboxes, write_sandbox_meta, SandboxMeta, ENV_SANDBOX_DATA, MAX_WASM_BYTES,
};

struct SandboxEntry {
    router: axum::Router,
    label: Option<String>,
    created_at: String,
    /// Present for durable sandboxes — DB + sidecars removed on `sandbox_destroy`.
    db_path: Option<PathBuf>,
    /// Held until `sandbox_destroy` removes the entry (drop releases the flock).
    #[allow(dead_code)]
    lock_file: Option<std::fs::File>,
}

#[derive(Clone)]
pub struct AzulejosMcp {
    sandboxes: Arc<tokio::sync::RwLock<HashMap<String, SandboxEntry>>>,
    /// When set at construction, creates file-backed sessions and scans for `*.db` on startup.
    sandbox_data_root: Option<PathBuf>,
}

impl Default for AzulejosMcp {
    fn default() -> Self {
        Self::new()
    }
}

impl AzulejosMcp {
    pub fn new() -> Self {
        let sandbox_data_root = sandbox_data_dir_from_env();
        let mut map = HashMap::new();
        if let Some(ref root) = sandbox_data_root {
            match scan_durable_sandboxes(root) {
                Ok(entries) => {
                    for (session_id, router, path, created_at, label, lock_file) in entries {
                        tracing::info!(session_id = %session_id, ?path, "reopened durable sandbox");
                        map.insert(
                            session_id,
                            SandboxEntry {
                                router,
                                label,
                                created_at,
                                db_path: Some(path),
                                lock_file: Some(lock_file),
                            },
                        );
                    }
                }
                Err(e) => tracing::warn!(
                    error = %e,
                    ?root,
                    "failed to scan durable sandbox directory ({ENV_SANDBOX_DATA}); starting empty"
                ),
            }
        }

        Self {
            sandboxes: Arc::new(tokio::sync::RwLock::new(map)),
            sandbox_data_root,
        }
    }

    /// Dispatch a tool by MCP `name` from `tools/call` with JSON `arguments`.
    pub async fn handle_tool(&self, name: &str, arguments: serde_json::Value) -> String {
        match name {
            "sandbox_create" => match serde_json::from_value(arguments) {
                Ok(a) => self.sandbox_create(a).await,
                Err(e) => Self::pack_err(e.to_string()),
            },
            "sandbox_destroy" => match serde_json::from_value(arguments) {
                Ok(a) => self.sandbox_destroy(a).await,
                Err(e) => Self::pack_err(e.to_string()),
            },
            "sandbox_list" => self.sandbox_list().await,
            "module_upload_base64" => match serde_json::from_value(arguments) {
                Ok(a) => self.module_upload_base64(a).await,
                Err(e) => Self::pack_err(e.to_string()),
            },
            "cell_create" => match serde_json::from_value(arguments) {
                Ok(a) => self.cell_create(a).await,
                Err(e) => Self::pack_err(e.to_string()),
            },
            "cell_list" => match serde_json::from_value(arguments) {
                Ok(a) => self.cell_list(a).await,
                Err(e) => Self::pack_err(e.to_string()),
            },
            "cell_get" => match serde_json::from_value(arguments) {
                Ok(a) => self.cell_get(a).await,
                Err(e) => Self::pack_err(e.to_string()),
            },
            "cell_get_state" => match serde_json::from_value(arguments) {
                Ok(a) => self.cell_get_state(a).await,
                Err(e) => Self::pack_err(e.to_string()),
            },
            "cell_get_state_history" => match serde_json::from_value(arguments) {
                Ok(a) => self.cell_get_state_history(a).await,
                Err(e) => Self::pack_err(e.to_string()),
            },
            "cell_invoke" => match serde_json::from_value(arguments) {
                Ok(a) => self.cell_invoke(a).await,
                Err(e) => Self::pack_err(e.to_string()),
            },
            "tick_once" => match serde_json::from_value(arguments) {
                Ok(a) => self.tick_once(a).await,
                Err(e) => Self::pack_err(e.to_string()),
            },
            "tick_history_get" => match serde_json::from_value(arguments) {
                Ok(a) => self.tick_history_get(a).await,
                Err(e) => Self::pack_err(e.to_string()),
            },
            "snapshot_take" => match serde_json::from_value(arguments) {
                Ok(a) => self.snapshot_take(a).await,
                Err(e) => Self::pack_err(e.to_string()),
            },
            "snapshot_list" => match serde_json::from_value(arguments) {
                Ok(a) => self.snapshot_list(a).await,
                Err(e) => Self::pack_err(e.to_string()),
            },
            "snapshot_get" => match serde_json::from_value(arguments) {
                Ok(a) => self.snapshot_get(a).await,
                Err(e) => Self::pack_err(e.to_string()),
            },
            "transition_get" => match serde_json::from_value(arguments) {
                Ok(a) => self.transition_get(a).await,
                Err(e) => Self::pack_err(e.to_string()),
            },
            "transition_receipt" => match serde_json::from_value(arguments) {
                Ok(a) => self.transition_receipt(a).await,
                Err(e) => Self::pack_err(e.to_string()),
            },
            "docs_get" => match serde_json::from_value(arguments) {
                Ok(a) => self.docs_get(a),
                Err(e) => Self::pack_err(e.to_string()),
            },
            _ => Self::pack_err(format!("unknown tool '{name}'")),
        }
    }

    async fn get_router(&self, session_id: &str) -> Result<axum::Router, String> {
        let map = self.sandboxes.read().await;
        map.get(session_id)
            .map(|e| e.router.clone())
            .ok_or_else(|| format!("unknown session_id: {session_id}"))
    }

    fn pack_http(status: axum::http::StatusCode, body: serde_json::Value) -> String {
        serde_json::json!({
            "http_status": status.as_u16(),
            "body": body,
        })
        .to_string()
    }

    fn validate_uuid<'a>(label: &str, raw: &'a str) -> Result<&'a str, String> {
        let trimmed = raw.trim();
        uuid::Uuid::parse_str(trimmed).map_err(|_| format!("invalid {label}: must be a UUID"))?;
        Ok(trimmed)
    }

    fn pack_err(msg: impl Into<String>) -> String {
        serde_json::json!({ "error": msg.into() }).to_string()
    }
}

fn parse_role(s: &str) -> Result<NodeRole, String> {
    match s.trim() {
        "Worker" => Ok(NodeRole::Worker),
        "Supervisor" => Ok(NodeRole::Supervisor),
        "Gateway" => Ok(NodeRole::Gateway),
        "Sensor" => Ok(NodeRole::Sensor),
        "Actuator" => Ok(NodeRole::Actuator),
        _ => Err(format!(
            "unknown role '{s}'; use Worker, Supervisor, Gateway, Sensor, or Actuator"
        )),
    }
}

#[derive(Debug, Deserialize)]
pub struct SandboxCreateArgs {
    #[serde(default)]
    pub label: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct SessionIdArg {
    pub session_id: String,
}

#[derive(Debug, Deserialize)]
pub struct ModuleUploadArgs {
    pub session_id: String,
    pub wasm_base64: String,
}

#[derive(Debug, Deserialize)]
pub struct CellCreateArgs {
    pub session_id: String,
    pub module_id: String,
    pub role: String,
}

#[derive(Debug, Deserialize)]
pub struct CellIdArgs {
    pub session_id: String,
    pub cell_id: String,
}

#[derive(Debug, Deserialize)]
pub struct CellInvokeArgs {
    pub session_id: String,
    pub cell_id: String,
    #[serde(default)]
    pub payload_base64: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct TransitionIdArgs {
    pub session_id: String,
    pub transition_id: String,
}

#[derive(Debug, Deserialize)]
pub struct DocsGetArgs {
    pub topic: String,
}

#[derive(Debug, Deserialize)]
pub struct SnapshotGetArgs {
    pub session_id: String,
    pub snapshot_id: String,
}

enum DocsTopic {
    Quickstart,
    WasmModules,
    Determinism,
}

fn parse_docs_topic(topic: &str) -> Result<DocsTopic, String> {
    match topic.trim() {
        "quickstart" => Ok(DocsTopic::Quickstart),
        "wasm_modules" => Ok(DocsTopic::WasmModules),
        "determinism" => Ok(DocsTopic::Determinism),
        _ => Err(format!(
            "unknown topic '{topic}'; use quickstart, wasm_modules, determinism"
        )),
    }
}

impl AzulejosMcp {
    async fn sandbox_create(&self, SandboxCreateArgs { label }: SandboxCreateArgs) -> String {
        const MAX_SANDBOXES: usize = 64;
        if self.sandboxes.read().await.len() >= MAX_SANDBOXES {
            return Self::pack_err(format!(
                "maximum active sandbox limit ({MAX_SANDBOXES}) reached"
            ));
        }

        let id = uuid::Uuid::new_v4().to_string();
        let created_at = Utc::now().to_rfc3339();

        let built = match &self.sandbox_data_root {
            Some(root) => match durable_db_path(root, &id) {
                Ok(path) => {
                    let lock_file = match acquire_sandbox_create_lock(&path) {
                        Ok(f) => f,
                        Err(e) => return Self::pack_err(e.to_string()),
                    };
                    match build_file_sandbox_router(&path) {
                        Ok(router) => {
                            let meta = SandboxMeta {
                                label: label.clone(),
                                created_at: created_at.clone(),
                            };
                            if let Err(e) = write_sandbox_meta(&path, &meta) {
                                tracing::warn!(error = %e, ?path, "failed to write sandbox meta");
                            }
                            Ok((router, Some(path), Some(lock_file), "sqlite_file"))
                        }
                        Err(e) => {
                            drop(lock_file);
                            if let Ok(lock_p) = sandbox_lock_path(&path) {
                                let _ = std::fs::remove_file(lock_p);
                            }
                            Err(format!("failed to create file sandbox: {e}"))
                        }
                    }
                }
                Err(e) => Err(e.to_string()),
            },
            None => match build_memory_sandbox_router() {
                Ok(router) => Ok((router, None, None, "sqlite_memory")),
                Err(e) => Err(format!("failed to build sandbox: {e}")),
            },
        };

        match built {
            Ok((router, db_path, lock_file, backend)) => {
                let entry = SandboxEntry {
                    router,
                    label: label.clone(),
                    created_at: created_at.clone(),
                    db_path,
                    lock_file,
                };
                self.sandboxes.write().await.insert(id.clone(), entry);
                serde_json::json!({
                    "session_id": id,
                    "label": label,
                    "created_at": created_at,
                    "backend": backend,
                })
                .to_string()
            }
            Err(e) => Self::pack_err(e),
        }
    }

    async fn sandbox_destroy(&self, SessionIdArg { session_id }: SessionIdArg) -> String {
        let removed_entry = self.sandboxes.write().await.remove(&session_id);
        let removed = removed_entry.is_some();
        let mut file_deleted = false;
        if let Some(entry) = removed_entry {
            let SandboxEntry {
                router,
                db_path,
                lock_file,
                ..
            } = entry;
            // Drop router/SQLite connection while still holding the exclusive flock,
            // unlink DB/WAL/SHM/meta files, and only then release & remove the lock file.
            drop(router);
            if let Some(ref path) = db_path {
                file_deleted = std::fs::remove_file(path).is_ok();
                let mut wal_os = path.as_os_str().to_os_string();
                wal_os.push("-wal");
                let _ = std::fs::remove_file(PathBuf::from(wal_os));
                let mut shm_os = path.as_os_str().to_os_string();
                shm_os.push("-shm");
                let _ = std::fs::remove_file(PathBuf::from(shm_os));
                let meta_p = sandbox_meta_path(path);
                let _ = std::fs::remove_file(meta_p);
                drop(lock_file);
                if let Ok(lock_p) = sandbox_lock_path(path) {
                    let _ = std::fs::remove_file(lock_p);
                }
            }
        }
        serde_json::json!({
            "session_id": session_id,
            "removed": removed,
            "file_deleted": file_deleted,
        })
        .to_string()
    }

    async fn sandbox_list(&self) -> String {
        let map = self.sandboxes.read().await;
        let list: Vec<_> = map
            .iter()
            .map(|(id, e)| {
                serde_json::json!({
                    "session_id": id,
                    "label": e.label,
                    "created_at": e.created_at,
                    "durable": e.db_path.is_some(),
                })
            })
            .collect();
        serde_json::json!({ "sandboxes": list }).to_string()
    }

    async fn module_upload_base64(
        &self,
        ModuleUploadArgs {
            session_id,
            wasm_base64,
        }: ModuleUploadArgs,
    ) -> String {
        let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(wasm_base64.trim()) else {
            return Self::pack_err("invalid base64 in wasm_base64");
        };
        if bytes.is_empty() {
            return Self::pack_err("decoded WASM is empty");
        }
        if bytes.len() > MAX_WASM_BYTES {
            return Self::pack_err(format!(
                "WASM too large: {} bytes (max {MAX_WASM_BYTES})",
                bytes.len()
            ));
        }
        let Ok(router) = self.get_router(&session_id).await else {
            return Self::pack_err("unknown session_id");
        };
        match call_json_response(
            router,
            "POST",
            "/modules",
            Some(bytes),
            Some("application/octet-stream"),
        )
        .await
        {
            Ok((st, body)) => Self::pack_http(st, body),
            Err(e) => Self::pack_err(e),
        }
    }

    async fn cell_create(
        &self,
        CellCreateArgs {
            session_id,
            module_id,
            role,
        }: CellCreateArgs,
    ) -> String {
        let role_parsed = match parse_role(&role) {
            Ok(r) => r,
            Err(e) => return Self::pack_err(e),
        };
        let policy = match Policy::default_for_role(&role_parsed) {
            Ok(p) => p,
            Err(e) => return Self::pack_err(format!("policy: {e}")),
        };
        let req = CreateCellRequest {
            module_id: azulejos_core::ids::ModuleId(module_id),
            policy,
            role: role_parsed,
            initial_state: None,
        };
        let body = match serde_json::to_vec(&req) {
            Ok(b) => b,
            Err(e) => return Self::pack_err(e.to_string()),
        };
        let Ok(router) = self.get_router(&session_id).await else {
            return Self::pack_err("unknown session_id");
        };
        match call_json_response(
            router,
            "POST",
            "/cells",
            Some(body),
            Some("application/json"),
        )
        .await
        {
            Ok((st, b)) => Self::pack_http(st, b),
            Err(e) => Self::pack_err(e),
        }
    }

    async fn cell_list(&self, SessionIdArg { session_id }: SessionIdArg) -> String {
        let Ok(router) = self.get_router(&session_id).await else {
            return Self::pack_err("unknown session_id");
        };
        match call_json_response(router, "GET", "/cells", None, None).await {
            Ok((st, b)) => Self::pack_http(st, b),
            Err(e) => Self::pack_err(e),
        }
    }

    async fn cell_get(
        &self,
        CellIdArgs {
            session_id,
            cell_id,
        }: CellIdArgs,
    ) -> String {
        let cell_id = match Self::validate_uuid("cell_id", &cell_id) {
            Ok(id) => id,
            Err(e) => return Self::pack_err(e),
        };
        let Ok(router) = self.get_router(&session_id).await else {
            return Self::pack_err("unknown session_id");
        };
        let uri = format!("/cells/{cell_id}");
        match call_json_response(router, "GET", uri, None, None).await {
            Ok((st, b)) => Self::pack_http(st, b),
            Err(e) => Self::pack_err(e),
        }
    }

    async fn cell_get_state(
        &self,
        CellIdArgs {
            session_id,
            cell_id,
        }: CellIdArgs,
    ) -> String {
        let cell_id = match Self::validate_uuid("cell_id", &cell_id) {
            Ok(id) => id,
            Err(e) => return Self::pack_err(e),
        };
        let Ok(router) = self.get_router(&session_id).await else {
            return Self::pack_err("unknown session_id");
        };
        let uri = format!("/cells/{cell_id}/state");
        match call_json_response(router, "GET", uri, None, None).await {
            Ok((st, b)) => Self::pack_http(st, b),
            Err(e) => Self::pack_err(e),
        }
    }

    async fn cell_get_state_history(
        &self,
        CellIdArgs {
            session_id,
            cell_id,
        }: CellIdArgs,
    ) -> String {
        let cell_id = match Self::validate_uuid("cell_id", &cell_id) {
            Ok(id) => id,
            Err(e) => return Self::pack_err(e),
        };
        let Ok(router) = self.get_router(&session_id).await else {
            return Self::pack_err("unknown session_id");
        };
        let uri = format!("/cells/{cell_id}/state/history");
        match call_json_response(router, "GET", uri, None, None).await {
            Ok((st, b)) => Self::pack_http(st, b),
            Err(e) => Self::pack_err(e),
        }
    }

    async fn cell_invoke(
        &self,
        CellInvokeArgs {
            session_id,
            cell_id,
            payload_base64,
        }: CellInvokeArgs,
    ) -> String {
        let cell_id = match Self::validate_uuid("cell_id", &cell_id) {
            Ok(id) => id,
            Err(e) => return Self::pack_err(e),
        };
        let Ok(router) = self.get_router(&session_id).await else {
            return Self::pack_err("unknown session_id");
        };
        const MAX_PAYLOAD_BYTES: usize = 1024 * 1024;
        let json = if let Some(b64) = payload_base64.filter(|s| !s.trim().is_empty()) {
            let trimmed = b64.trim();
            let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(trimmed) else {
                return Self::pack_err("invalid base64 payload");
            };
            if bytes.len() > MAX_PAYLOAD_BYTES {
                return Self::pack_err(format!(
                    "payload too large: {} bytes (max {MAX_PAYLOAD_BYTES})",
                    bytes.len()
                ));
            }
            let b64_out = base64::engine::general_purpose::STANDARD.encode(bytes);
            serde_json::json!({ "payload": b64_out })
        } else {
            serde_json::json!({})
        };
        let body = match serde_json::to_vec(&json) {
            Ok(b) => b,
            Err(e) => return Self::pack_err(e.to_string()),
        };
        let uri = format!("/cells/{cell_id}/invoke");
        match call_json_response(
            router,
            "POST",
            uri.as_str(),
            Some(body),
            Some("application/json"),
        )
        .await
        {
            Ok((st, b)) => Self::pack_http(st, b),
            Err(e) => Self::pack_err(e),
        }
    }

    async fn tick_once(&self, SessionIdArg { session_id }: SessionIdArg) -> String {
        let Ok(router) = self.get_router(&session_id).await else {
            return Self::pack_err("unknown session_id");
        };
        match call_json_response(router, "POST", "/tick", None, None).await {
            Ok((st, b)) => Self::pack_http(st, b),
            Err(e) => Self::pack_err(e),
        }
    }

    async fn tick_history_get(&self, SessionIdArg { session_id }: SessionIdArg) -> String {
        let Ok(router) = self.get_router(&session_id).await else {
            return Self::pack_err("unknown session_id");
        };
        match call_json_response(router, "GET", "/tick-history?limit=50", None, None).await {
            Ok((st, b)) => Self::pack_http(st, b),
            Err(e) => Self::pack_err(e),
        }
    }

    async fn snapshot_take(&self, SessionIdArg { session_id }: SessionIdArg) -> String {
        let Ok(router) = self.get_router(&session_id).await else {
            return Self::pack_err("unknown session_id");
        };
        match call_json_response(router, "POST", "/snapshots", None, None).await {
            Ok((st, b)) => Self::pack_http(st, b),
            Err(e) => Self::pack_err(e),
        }
    }

    async fn snapshot_list(&self, SessionIdArg { session_id }: SessionIdArg) -> String {
        let Ok(router) = self.get_router(&session_id).await else {
            return Self::pack_err("unknown session_id");
        };
        match call_json_response(router, "GET", "/snapshots", None, None).await {
            Ok((st, b)) => Self::pack_http(st, b),
            Err(e) => Self::pack_err(e),
        }
    }

    async fn snapshot_get(
        &self,
        SnapshotGetArgs {
            session_id,
            snapshot_id,
        }: SnapshotGetArgs,
    ) -> String {
        let snapshot_id = match Self::validate_uuid("snapshot_id", &snapshot_id) {
            Ok(id) => id,
            Err(e) => return Self::pack_err(e),
        };
        let Ok(router) = self.get_router(&session_id).await else {
            return Self::pack_err("unknown session_id");
        };
        let uri = format!("/snapshots/{snapshot_id}");
        match call_json_response(router, "GET", uri, None, None).await {
            Ok((st, b)) => Self::pack_http(st, b),
            Err(e) => Self::pack_err(e),
        }
    }

    async fn transition_get(
        &self,
        TransitionIdArgs {
            session_id,
            transition_id,
        }: TransitionIdArgs,
    ) -> String {
        let transition_id = match Self::validate_uuid("transition_id", &transition_id) {
            Ok(id) => id,
            Err(e) => return Self::pack_err(e),
        };
        let Ok(router) = self.get_router(&session_id).await else {
            return Self::pack_err("unknown session_id");
        };
        let uri = format!("/transitions/{transition_id}");
        match call_json_response(router, "GET", uri, None, None).await {
            Ok((st, b)) => Self::pack_http(st, b),
            Err(e) => Self::pack_err(e),
        }
    }

    async fn transition_receipt(
        &self,
        TransitionIdArgs {
            session_id,
            transition_id,
        }: TransitionIdArgs,
    ) -> String {
        let transition_id = match Self::validate_uuid("transition_id", &transition_id) {
            Ok(id) => id,
            Err(e) => return Self::pack_err(e),
        };
        let Ok(router) = self.get_router(&session_id).await else {
            return Self::pack_err("unknown session_id");
        };
        let uri = format!("/transitions/{transition_id}/receipt");
        match call_json_response(router, "GET", uri, None, None).await {
            Ok((st, b)) => Self::pack_http(st, b),
            Err(e) => Self::pack_err(e),
        }
    }

    fn docs_get(&self, args: DocsGetArgs) -> String {
        let topic = match parse_docs_topic(&args.topic) {
            Ok(t) => t,
            Err(e) => return Self::pack_err(e),
        };
        const QUICK: &str = include_str!("../../../docs/quickstart.md");
        const WASM: &str = include_str!("../../../docs/guide-wasm-modules.md");
        const DET: &str = include_str!("../../../docs/guide-determinism.md");
        let (title, text) = match topic {
            DocsTopic::Quickstart => ("quickstart", QUICK),
            DocsTopic::WasmModules => ("wasm_modules", WASM),
            DocsTopic::Determinism => ("determinism", DET),
        };
        const MAX: usize = 24_000;
        let trimmed = if text.len() > MAX {
            let cut = (0..=MAX)
                .rev()
                .find(|&i| text.is_char_boundary(i))
                .unwrap_or(0);
            format!("{}…\n\n_[truncated to {cut} bytes]_", &text[..cut])
        } else {
            text.to_string()
        };
        serde_json::json!({
            "topic": title,
            "markdown": trimmed,
        })
        .to_string()
    }
}
