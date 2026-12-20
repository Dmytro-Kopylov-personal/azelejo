//! # standalone-cell
//!
//! A self-contained developer walkthrough showing the **full cell lifecycle**:
//!
//! 1. Load a WASM module (from `cell-modules/counter-rs/` if compiled, else
//!    fall back to an inline WAT counter).
//! 2. Upload the module to the control-plane.
//! 3. Create a cell that uses it.
//! 4. Run three ticks and print the resulting transition receipts.
//!
//! The full in-process stack is spun up — no network calls needed.
//!
//! ## Run
//!
//! ```sh
//! # With the precompiled Rust cdylib (build counter-rs first):
//! cd cell-modules/counter-rs
//! cargo build --release --target wasm32-unknown-unknown
//! cd ../..
//! cargo run -p standalone-cell
//!
//! # Without precompiling — falls back to inline WAT automatically:
//! cargo run -p standalone-cell
//! ```

use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use axum::body::Bytes;
use axum::extract::State;
use azulejos_core::{
    ids::{CellId, ModuleId},
    CreateCellRequest, NodeRole, Policy,
};
use control_plane::{
    handlers::{cells, modules, tick},
    state::AppState,
};

// ── WASM module source ────────────────────────────────────────────────────────

/// Relative path (from workspace root) to the precompiled Rust cdylib.
const COUNTER_RS_WASM: &str =
    "cell-modules/counter-rs/target/wasm32-unknown-unknown/release/counter_rs.wasm";

/// Try to load the pre-compiled Rust WASM cell. Falls back to an inline WAT
/// counter if the compiled file is not present.
fn load_counter_module() -> Result<(Vec<u8>, &'static str)> {
    if Path::new(COUNTER_RS_WASM).exists() {
        let bytes =
            std::fs::read(COUNTER_RS_WASM).with_context(|| format!("reading {COUNTER_RS_WASM}"))?;
        println!("📦  Loaded Rust cdylib: {COUNTER_RS_WASM}");
        Ok((bytes, "Rust cdylib"))
    } else {
        println!("📦  counter_rs.wasm not found — using inline WAT fallback");
        println!("    (build it: cd cell-modules/counter-rs && cargo build --release --target wasm32-unknown-unknown)");
        Ok((inline_counter_wat(), "inline WAT"))
    }
}

/// Inline WAT counter — always increments `state["count"]` by 1.
/// Identical in behaviour to cell-modules/counter.wat but compiled in-process.
fn inline_counter_wat() -> Vec<u8> {
    let output = r#"{"ops":[{"op":"increment","key":"count","delta":1}],"logs":["tick"]}"#;
    let len = output.len();
    let escaped = output.replace('\\', "\\\\").replace('"', "\\\"");
    let wat = format!(
        r#"(module
  (memory (export "memory") 2)
  (data (i32.const 0) "{escaped}")
  (func (export "alloc") (param i32) (result i32) i32.const 65536)
  (func (export "run")   (param i32) (param i32) (result i64) i64.const {len})
)"#
    );
    wat::parse_str(&wat).expect("inline counter WAT must compile")
}

// ── Stack factory ─────────────────────────────────────────────────────────────

fn build_stack() -> Result<Arc<AppState>> {
    use audit::sqlite::SqliteAuditLog;
    use graph::store::SqlitePetgraphStore;
    use messaging::mailbox::InProcessMessaging;
    use runtime::{engine::WasmtimeEngine, module_store::InMemoryModuleStore};
    use state_store::{SqliteCellRegistry, SqliteStateStore};

    let conn = rusqlite::Connection::open(":memory:").context("open SQLite")?;
    state_store::schema::apply_schema(&conn).context("state schema")?;
    audit::schema::apply_schema(&conn).context("audit schema")?;
    graph::schema::apply_schema(&conn).context("graph schema")?;
    let conn = Arc::new(std::sync::Mutex::new(conn));

    Ok(Arc::new(AppState {
        runtime: Arc::new(WasmtimeEngine::new().context("wasmtime init")?),
        state_store: Arc::new(SqliteStateStore::new(Arc::clone(&conn))),
        module_store: Arc::new(InMemoryModuleStore::new()),
        cell_registry: Arc::new(SqliteCellRegistry::new(Arc::clone(&conn))),
        graph: Arc::new(SqlitePetgraphStore::new(Arc::clone(&conn)).context("graph store init")?),
        messaging: Arc::new(InProcessMessaging::new()),
        audit: Arc::new(SqliteAuditLog::new(Arc::clone(&conn))),
        policy_engine: Arc::new(policy::engine::DefaultPolicyEngine),
        epoch: Default::default(),
        tick_lock: Default::default(),
        snapshot_store: Arc::new(control_plane::snapshot_store::InMemorySnapshotStore::new()),
        tick_history: control_plane::tick_history::new_memory_tick_history(),
        scenario_store: Arc::new(control_plane::scenario_store::InMemoryScenarioStore::new()),
        invariant_store: Arc::new(control_plane::invariant_store::InMemoryInvariantStore::new()),
    }))
}

// ── Main ──────────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .init();

    println!("\n══════════════════════════════════════════");
    println!("  Azulejos — standalone cell walkthrough");
    println!("══════════════════════════════════════════\n");

    // ── Step 1: load module ───────────────────────────────────────────────────
    let (wasm_bytes, source) = load_counter_module()?;
    println!("    {source} — {} bytes\n", wasm_bytes.len());

    // ── Step 2: spin up in-process stack ──────────────────────────────────────
    let app = build_stack()?;

    // ── Step 3: upload the module ─────────────────────────────────────────────
    println!("── Step 1: Upload module ──────────────────");
    let upload_resp = modules::upload_module(State(Arc::clone(&app)), Bytes::from(wasm_bytes))
        .await
        .map_err(|e| {
            use axum::response::IntoResponse;
            let resp = e.into_response();
            anyhow::anyhow!("upload_module: {}", resp.status())
        })?;

    let module_id_str = upload_resp
        .1
         .0
        .get("module_id")
        .and_then(|v| v.as_str())
        .context("missing module_id in upload response")?
        .to_string();
    let module_id = ModuleId(module_id_str.clone());
    println!("    module_id = {module_id_str}\n");

    // ── Step 4: create a cell ─────────────────────────────────────────────────
    println!("── Step 2: Create cell ────────────────────");
    let create_resp = cells::create_cell(
        State(Arc::clone(&app)),
        axum::Json(CreateCellRequest {
            module_id: module_id.clone(),
            role: NodeRole::Worker,
            policy: Policy::default_for_role(&NodeRole::Worker)
                .context("default policy for Worker")?,
            initial_state: Some({
                let mut m = std::collections::BTreeMap::new();
                m.insert("count".to_string(), azulejos_core::StateValue::Int(0));
                m
            }),
        }),
    )
    .await
    .map_err(|e| {
        use axum::response::IntoResponse;
        let resp = e.into_response();
        anyhow::anyhow!("create_cell: {}", resp.status())
    })?;

    let cell_id_str = create_resp
        .1
         .0
        .get("cell_id")
        .and_then(|v| v.as_str())
        .context("missing cell_id in create response")?
        .to_string();
    println!("    cell_id = {cell_id_str}\n");

    // ── Step 5: run three ticks ───────────────────────────────────────────────
    println!("── Step 3: Run 3 ticks ────────────────────");
    for tick_n in 1..=3 {
        let tick_resp = tick::advance_tick(State(Arc::clone(&app)))
            .await
            .map_err(|e| {
                use axum::response::IntoResponse;
                let resp = e.into_response();
                anyhow::anyhow!("tick {tick_n}: {}", resp.status())
            })?;

        let epoch = tick_resp.0.epoch;
        let results = tick_resp.0.results;

        println!("  Tick {tick_n} (epoch {epoch}):");
        for r in &results {
            let cid = &r.cell_id;
            let status = &r.status;
            println!("    cell={cid}  status={status}");
            if let Some(tid_str) = &r.transition_id {
                if let Ok(tid_uuid) = uuid::Uuid::parse_str(tid_str) {
                    let tid = azulejos_core::ids::TransitionId(tid_uuid);
                    if let Ok(receipt) = app.audit.get_receipt(&tid).await {
                        println!(
                            "      receipt: before={}… after={}… policy={}…",
                            &receipt.state_before_digest.0[..12],
                            &receipt.state_after_digest.0[..12],
                            &receipt.policy_digest.0[..12],
                        );
                    }
                }
            }
        }

        // Print state after each tick
        let cell_id = CellId(uuid::Uuid::parse_str(&cell_id_str).context("parse cell_id")?);
        if let Ok(state) = app.state_store.load(&cell_id).await {
            let count = state
                .data
                .get("count")
                .map(|v| format!("{v:?}"))
                .unwrap_or_else(|| "—".to_string());
            println!("    state[\"count\"] = {count}");
        }
        println!();
    }

    println!("══════════════════════════════════════════");
    println!("  Done! The counter cell ran 3 ticks.");
    println!("  See docs/quickstart.md for next steps.");
    println!("══════════════════════════════════════════\n");

    Ok(())
}
