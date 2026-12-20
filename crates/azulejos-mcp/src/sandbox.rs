//! Build isolated control-plane routers for MCP sandboxes.
//!
//! - **Ephemeral** (default): `:memory:` SQLite. Everything is lost when the process exits (the same
//!   DB hosts catalog rows, WASM blobs, snapshots, tick-epoch rows, scenarios, and invariants).
//! - **Durable** ([`ENV_SANDBOX_DATA`]): `{uuid}.db` plus optional `{uuid}.meta.json`, and `{uuid}.sandbox.lock`
//!   (exclusive `flock`). Rescan skips DBs whose lock is held.

use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use control_plane::invariant_store::SqliteInvariantStore;
use control_plane::scenario_store::SqliteScenarioStore;
use control_plane::snapshot_store::SqliteSnapshotStore;
use control_plane::{router, state::AppState};
use fs4::fs_std::FileExt;
use graph::store::SqlitePetgraphStore;
use messaging::mailbox::InProcessMessaging;
use runtime::{engine::WasmtimeEngine, module_store::SqliteModuleStore};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use state_store::{SqliteCellRegistry, SqliteStateStore};
use uuid::Uuid;

/// Max decoded WASM payload per MCP upload (~2 MiB).
pub const MAX_WASM_BYTES: usize = 2 * 1024 * 1024;

/// When set to a writable directory, new sandboxes persist as `{uuid}.db`.
pub const ENV_SANDBOX_DATA: &str = "AZULEJOS_MCP_SANDBOX_DATA";

#[derive(Debug, Serialize, Deserialize)]
pub struct SandboxMeta {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub created_at: String,
}

pub fn sandbox_data_dir_from_env() -> Option<PathBuf> {
    std::env::var_os(ENV_SANDBOX_DATA)
        .map(PathBuf::from)
        .filter(|p| !p.as_os_str().is_empty())
}

/// `{stem}.sandbox.lock` beside `{stem}.db` (stem is UUID).
pub fn sandbox_lock_path(db_path: &Path) -> anyhow::Result<PathBuf> {
    let stem = db_path
        .file_stem()
        .and_then(|s| s.to_str())
        .ok_or_else(|| anyhow::anyhow!("sandbox db path missing file stem"))?;
    Ok(db_path
        .parent()
        .map(|p| p.join(format!("{stem}.sandbox.lock")))
        .unwrap_or_else(|| PathBuf::from(format!("{stem}.sandbox.lock"))))
}

/// `{uuid}.meta.json` beside `{uuid}.db`.
pub fn sandbox_meta_path(db_path: &Path) -> PathBuf {
    db_path.with_extension("meta.json")
}

pub fn write_sandbox_meta(db_path: &Path, meta: &SandboxMeta) -> anyhow::Result<()> {
    let p = sandbox_meta_path(db_path);
    if let Some(parent) = p.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&p, serde_json::to_vec_pretty(meta)?)?;
    Ok(())
}

pub fn read_sandbox_meta(db_path: &Path) -> anyhow::Result<Option<SandboxMeta>> {
    let p = sandbox_meta_path(db_path);
    if !p.is_file() {
        return Ok(None);
    }
    Ok(Some(serde_json::from_slice(&fs::read(&p)?)?))
}

fn apply_catalog_schema(conn: &Connection) -> anyhow::Result<()> {
    state_store::schema::apply_schema(conn)?;
    audit::schema::apply_schema(conn)?;
    graph::schema::apply_schema(conn)?;
    Ok(())
}

fn router_from_conn(conn: Arc<std::sync::Mutex<Connection>>) -> anyhow::Result<axum::Router> {
    let module_store =
        Arc::new(SqliteModuleStore::new(Arc::clone(&conn)).map_err(anyhow::Error::msg)?);
    let snapshot_store =
        Arc::new(SqliteSnapshotStore::new(Arc::clone(&conn)).map_err(anyhow::Error::msg)?);

    let tick_history = control_plane::tick_history::new_sqlite_tick_history(Arc::clone(&conn))
        .map_err(|e| anyhow::anyhow!("tick history sqlite: {e}"))?;
    let scenario_store = Arc::new(
        SqliteScenarioStore::new(Arc::clone(&conn))
            .map_err(|e| anyhow::anyhow!("scenarios: {e}"))?,
    );
    let invariant_store = Arc::new(
        SqliteInvariantStore::new(Arc::clone(&conn))
            .map_err(|e| anyhow::anyhow!("invariants: {e}"))?,
    );

    // Recover persisted epoch on reopen so ticks continue monotonically instead of overwriting epoch 1.
    let initial_epoch: u64 = {
        let db = conn
            .lock()
            .map_err(|_| anyhow::anyhow!("sqlite mutex poisoned"))?;
        let hist_max: i64 = db
            .query_row(
                "SELECT COALESCE(MAX(epoch), 0) FROM tick_epoch_history",
                [],
                |row| row.get(0),
            )
            .unwrap_or(0);
        let snap_max: i64 = db
            .query_row(
                "SELECT COALESCE(MAX(epoch), 0) FROM runtime_snapshots",
                [],
                |row| row.get(0),
            )
            .unwrap_or(0);
        u64::try_from(hist_max.max(snap_max)).unwrap_or(0)
    };

    let state = Arc::new(AppState {
        runtime: Arc::new(WasmtimeEngine::new()?),
        state_store: Arc::new(SqliteStateStore::new(Arc::clone(&conn))),
        module_store,
        cell_registry: Arc::new(SqliteCellRegistry::new(Arc::clone(&conn))),
        graph: Arc::new(SqlitePetgraphStore::new(Arc::clone(&conn))?),
        messaging: Arc::new(InProcessMessaging::new()),
        audit: Arc::new(audit::sqlite::SqliteAuditLog::new(Arc::clone(&conn))),
        policy_engine: Arc::new(policy::engine::DefaultPolicyEngine),
        epoch: Arc::new(std::sync::atomic::AtomicU64::new(initial_epoch)),
        tick_lock: Arc::new(tokio::sync::Mutex::new(())),
        snapshot_store,
        tick_history,
        scenario_store,
        invariant_store,
    });
    Ok(router::build(state))
}

pub fn build_memory_sandbox_router() -> anyhow::Result<axum::Router> {
    let conn = Connection::open(":memory:")?;
    apply_catalog_schema(&conn)?;
    router_from_conn(Arc::new(std::sync::Mutex::new(conn)))
}

pub fn build_file_sandbox_router(path: &Path) -> anyhow::Result<axum::Router> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let conn = Connection::open(path)?;
    conn.pragma_update(None, "journal_mode", "WAL")
        .map_err(|e| anyhow::anyhow!("sqlite journal_mode WAL: {e}"))?;
    conn.pragma_update(None, "synchronous", "NORMAL")
        .map_err(|e| anyhow::anyhow!("sqlite synchronous NORMAL: {e}"))?;
    conn.pragma_update(None, "foreign_keys", "ON")
        .map_err(|e| anyhow::anyhow!("sqlite foreign_keys ON: {e}"))?;
    conn.busy_timeout(std::time::Duration::from_secs(5))
        .map_err(|e| anyhow::anyhow!("sqlite busy_timeout: {e}"))?;
    apply_catalog_schema(&conn)?;
    router_from_conn(Arc::new(std::sync::Mutex::new(conn)))
}

pub fn durable_db_path(root: &Path, session_id: &str) -> anyhow::Result<PathBuf> {
    let uuid = Uuid::parse_str(session_id.trim())
        .map_err(|_| anyhow::anyhow!("session_id must be a UUID"))?;
    Ok(root.join(format!("{uuid}.db")))
}

pub fn session_id_from_db_filename(path: &Path) -> Option<String> {
    if path.extension()?.to_str()? != "db" {
        return None;
    }
    let stem = path.file_stem()?.to_str()?;
    Uuid::parse_str(stem).ok().map(|u| u.to_string())
}

pub fn file_created_at_rfc3339(path: &Path) -> anyhow::Result<String> {
    let meta = fs::metadata(path)?;
    let t = meta.created().or_else(|_| meta.modified())?;
    let dt: DateTime<Utc> = t.into();
    Ok(dt.to_rfc3339())
}

/// Flock succeeds before opening SQLite — returns `Ok(None)` if another holder has the lock.
pub fn try_open_file_sandbox(
    db_path: &Path,
) -> anyhow::Result<Option<(axum::Router, std::fs::File)>> {
    let lock_path = sandbox_lock_path(db_path)?;
    let lock_file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&lock_path)
        .map_err(|e| anyhow::anyhow!("open sandbox lock {:?}: {}", lock_path, e))?;

    if lock_file.try_lock_exclusive().is_err() {
        return Ok(None);
    }

    let router = build_file_sandbox_router(db_path)?;
    Ok(Some((router, lock_file)))
}

/// Lock used when creating a new durable sandbox (`try_lock_exclusive` fails → busy).
pub fn acquire_sandbox_create_lock(db_path: &Path) -> anyhow::Result<std::fs::File> {
    let lock_path = sandbox_lock_path(db_path)?;
    if let Some(parent) = lock_path.parent() {
        fs::create_dir_all(parent)?;
    }
    let lock_file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&lock_path)
        .map_err(|e| anyhow::anyhow!("open sandbox lock {:?}: {}", lock_path, e))?;
    lock_file.try_lock_exclusive().map_err(|_| {
        anyhow::anyhow!(
            "sandbox lock already held — another MCP process likely owns {:?}",
            lock_path
        )
    })?;
    Ok(lock_file)
}

#[allow(clippy::type_complexity)]
pub fn scan_durable_sandboxes(
    root: &Path,
) -> anyhow::Result<
    Vec<(
        String,
        axum::Router,
        PathBuf,
        String,
        Option<String>,
        std::fs::File,
    )>,
> {
    let mut out = Vec::new();
    if !root.is_dir() {
        fs::create_dir_all(root)?;
        return Ok(out);
    }

    let mut paths: Vec<PathBuf> = fs::read_dir(root)?
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| {
            fs::symlink_metadata(p)
                .map(|m| m.file_type().is_file())
                .unwrap_or(false)
        })
        .collect();
    paths.sort();

    for path in paths {
        let Some(session_id) = session_id_from_db_filename(&path) else {
            continue;
        };

        match try_open_file_sandbox(&path) {
            Err(e) => {
                tracing::warn!(?path, error = %e, "skipping corrupt or unreadable durable sandbox");
            }
            Ok(None) => tracing::warn!(?path, "skipping durable sandbox (exclusive lock busy)"),
            Ok(Some((router, lock_file))) => {
                let (created_at, label) = match read_sandbox_meta(&path) {
                    Ok(Some(m)) => (m.created_at, m.label),
                    Ok(None) => (
                        file_created_at_rfc3339(&path).unwrap_or_else(|_| Utc::now().to_rfc3339()),
                        None,
                    ),
                    Err(e) => {
                        tracing::warn!(?path, error = %e, "failed to read sandbox meta; falling back to file metadata");
                        (
                            file_created_at_rfc3339(&path)
                                .unwrap_or_else(|_| Utc::now().to_rfc3339()),
                            None,
                        )
                    }
                };
                out.push((session_id, router, path, created_at, label, lock_file));
            }
        }
    }

    Ok(out)
}
