//! # viz-3d — Azulejos Three.js Visualizer
//!
//! Topology-agnostic: reads whatever cells and edges exist in the running
//! control-plane and visualizes them with a force-directed 3D layout.
//!
//! Select the startup topology with the `TOPOLOGY` env var (default: `grid`):
//!   `grid[:RxC]`        — row-major DAG (default 5×5)
//!   `ring[:N]`          — directed ring
//!   `star[:N]`          — hub + N spokes
//!   `chain[:N]`         — linear chain
//!   `pipeline[:N]`      — Sensor → Worker(s) → Actuator linear chain
//!   `watchdog[:N]`      — 1 supervisor + N workers (default 3)
//!   `assembly-line[:N]` — sensor + N worker stages + actuator + supervisor (default 3)
//!
//! Run with:
//!   cargo run -p viz-3d
//!   TOPOLOGY=pipeline:5 cargo run -p viz-3d

mod topology;

use std::sync::Arc;

use axum::extract::State;
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Serialize;

// ── Tick history ──────────────────────────────────────────────────────────────

#[derive(Clone, Serialize)]
struct CellExecEntry {
    order: usize,
    cell_id: String,
    cell_short: String,
    status: String,
}

#[derive(Clone, Serialize)]
struct TickHistoryEntry {
    epoch: u64,
    cells: Vec<CellExecEntry>,
}

struct TickHistory {
    entries: std::sync::Mutex<Vec<TickHistoryEntry>>,
    max_entries: usize,
}

impl TickHistory {
    fn new(max: usize) -> Self {
        Self {
            entries: std::sync::Mutex::new(Vec::new()),
            max_entries: max,
        }
    }
    fn push(&self, entry: TickHistoryEntry) {
        let mut v = self.entries.lock().unwrap();
        v.push(entry);
        if v.len() > self.max_entries {
            v.remove(0);
        }
    }
    fn get_all(&self) -> Vec<TickHistoryEntry> {
        self.entries.lock().unwrap().clone()
    }
}

// ── WAT cell modules ──────────────────────────────────────────────────────────

/// Counter cell: increments state["count"] on every tick.
fn counter_wasm() -> Vec<u8> {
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
    wat::parse_str(&wat).expect("counter WAT must compile")
}

/// Logger cell: emits a log line each tick but never modifies state.
/// Used for Gateway/Supervisor nodes in mixed topologies.
fn logger_wasm() -> Vec<u8> {
    let output = r#"{"ops":[],"logs":["observed tick"]}"#;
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
    wat::parse_str(&wat).expect("logger WAT must compile")
}

/// Sensor cell: increments sensor_tick counter and emits a sensor reading log.
/// Used as the source node in the pipeline topology.
fn sensor_wasm() -> Vec<u8> {
    let output =
        r#"{"ops":[{"op":"increment","key":"sensor_tick","delta":1}],"logs":["sensor reading"]}"#;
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
    wat::parse_str(&wat).expect("sensor WAT must compile")
}

/// Actuator cell: emits an actuator log but does not modify state.
/// Used as the sink node in the pipeline topology.
fn actuator_wasm() -> Vec<u8> {
    let output = r#"{"ops":[],"logs":["actuator executed"]}"#;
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
    wat::parse_str(&wat).expect("actuator WAT must compile")
}

// ── Shared viz state ──────────────────────────────────────────────────────────

struct VizState {
    app: Arc<control_plane::state::AppState>,
    tick_history: Arc<TickHistory>,
    topology_desc: String,
}

// ── Graph-state response (topology-agnostic) ──────────────────────────────────

#[derive(Serialize)]
struct GraphStateResponse {
    epoch: u64,
    topology: String,
    nodes: Vec<NodeInfo>,
    edges: Vec<EdgeInfo>,
}

#[derive(Serialize)]
struct NodeInfo {
    id: String,
    label: String,
    name: String,
    role: String,
    state: std::collections::BTreeMap<String, serde_json::Value>,
    status: String,
    mailbox_len: usize,
}

#[derive(Serialize)]
struct EdgeInfo {
    from_id: String,
    to_id: String,
    edge_kind: String,
}

// ── Handlers ──────────────────────────────────────────────────────────────────

async fn serve_ui() -> Html<&'static str> {
    Html(UI_HTML)
}

async fn graph_state(State(viz): State<Arc<VizState>>) -> Json<GraphStateResponse> {
    let epoch = viz.app.epoch.load(std::sync::atomic::Ordering::SeqCst);

    // List all registered cells
    let cells = match viz.app.cell_registry.list().await {
        Ok(c) => c,
        Err(_) => {
            return Json(GraphStateResponse {
                epoch,
                topology: viz.topology_desc.clone(),
                nodes: vec![],
                edges: vec![],
            })
        }
    };

    // Load all cell states and mailbox lengths concurrently
    let state_futs: Vec<_> = cells
        .iter()
        .map(|cell| viz.app.state_store.load(&cell.id))
        .collect();
    let mailbox_futs: Vec<_> = cells
        .iter()
        .map(|cell| viz.app.messaging.mailbox_len(&cell.id))
        .collect();
    let state_results = futures::future::join_all(state_futs).await;
    let mailbox_results = futures::future::join_all(mailbox_futs).await;

    let mut nodes = Vec::new();
    for ((cell, state_result), mailbox_result) in
        cells.iter().zip(state_results).zip(mailbox_results)
    {
        let state_map: std::collections::BTreeMap<String, serde_json::Value> = match state_result {
            Ok(s) => s
                .data
                .into_iter()
                .map(|(k, v)| (k, state_value_to_json(v)))
                .collect(),
            Err(_) => Default::default(),
        };
        let mailbox_len = mailbox_result.unwrap_or(0);
        // Prefer human-readable name stored in state; fall back to role+uuid-prefix
        let name = state_map
            .get("name")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .unwrap_or_else(|| format!("{:?}-{}", cell.role, &cell.id.0.to_string()[..4]));
        let label = cell.id.0.to_string()[..8].to_string();
        let role = format!("{:?}", cell.role);
        let status = format!("{:?}", cell.status);
        nodes.push(NodeInfo {
            id: cell.id.0.to_string(),
            label,
            name,
            role,
            state: state_map,
            status,
            mailbox_len,
        });
    }

    // List all graph edges
    let edges = match viz.app.graph.list_edges().await {
        Ok(graph_edges) => graph_edges
            .into_iter()
            .map(|e| {
                let edge_kind = match &e.kind {
                    azulejos_core::graph::EdgeKind::MessageChannel { .. } => "MessageChannel",
                    azulejos_core::graph::EdgeKind::DependsOn { .. } => "DependsOn",
                    azulejos_core::graph::EdgeKind::Supervisory { .. } => "Supervisory",
                };
                EdgeInfo {
                    from_id: e.from.0.to_string(),
                    to_id: e.to.0.to_string(),
                    edge_kind: edge_kind.to_string(),
                }
            })
            .collect(),
        Err(_) => vec![],
    };

    Json(GraphStateResponse {
        epoch,
        topology: viz.topology_desc.clone(),
        nodes,
        edges,
    })
}

fn state_value_to_json(v: azulejos_core::state::StateValue) -> serde_json::Value {
    use azulejos_core::state::StateValue;
    match v {
        StateValue::Bool(b) => serde_json::Value::Bool(b),
        StateValue::Int(n) => serde_json::Value::Number(n.into()),
        StateValue::Float(f) => serde_json::Number::from_f64(f)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        StateValue::Text(s) => serde_json::Value::String(s),
        StateValue::List(l) => {
            serde_json::Value::Array(l.into_iter().map(state_value_to_json).collect())
        }
        StateValue::Map(m) => serde_json::Value::Object(
            m.into_iter()
                .map(|(k, v)| (k, state_value_to_json(v)))
                .collect(),
        ),
    }
}

async fn tick_step(State(viz): State<Arc<VizState>>) -> Response {
    match control_plane::handlers::tick::advance_tick(axum::extract::State(Arc::clone(&viz.app)))
        .await
    {
        Ok(json_resp) => {
            {
                let tick_resp = &json_resp.0;
                let entry = TickHistoryEntry {
                    epoch: tick_resp.epoch,
                    cells: tick_resp
                        .results
                        .iter()
                        .enumerate()
                        .filter(|(_, r)| !r.skipped)
                        .map(|(i, r)| CellExecEntry {
                            order: i + 1,
                            cell_id: r.cell_id.clone(),
                            cell_short: r.cell_id.chars().take(8).collect(),
                            status: r.status.clone(),
                        })
                        .collect(),
                };
                viz.tick_history.push(entry);
            }
            json_resp.into_response()
        }
        Err(e) => e.into_response(),
    }
}

async fn timeline(State(viz): State<Arc<VizState>>) -> Json<Vec<TickHistoryEntry>> {
    Json(viz.tick_history.get_all())
}

async fn last_tick_order(State(viz): State<Arc<VizState>>) -> Json<Option<TickHistoryEntry>> {
    Json(viz.tick_history.get_all().into_iter().next_back())
}

// ── Main ──────────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .init();

    println!();
    println!("╔══════════════════════════════════════════════════════╗");
    println!("║   ⬡  AZULEJOS  —  3D  CELL  GRAPH  VISUALIZER  ⬡   ║");
    println!("╚══════════════════════════════════════════════════════╝");
    println!();

    let conn = rusqlite::Connection::open(":memory:")?;
    state_store::schema::apply_schema(&conn)?;
    audit::schema::apply_schema(&conn)?;
    graph::schema::apply_schema(&conn)?;
    let conn = Arc::new(std::sync::Mutex::new(conn));

    let app_state = Arc::new(control_plane::state::AppState {
        runtime: Arc::new(runtime::engine::WasmtimeEngine::new()?),
        state_store: Arc::new(state_store::SqliteStateStore::new(Arc::clone(&conn))),
        module_store: Arc::new(runtime::module_store::InMemoryModuleStore::new()),
        cell_registry: Arc::new(state_store::SqliteCellRegistry::new(Arc::clone(&conn))),
        graph: Arc::new(graph::store::SqlitePetgraphStore::new(Arc::clone(&conn))?),
        messaging: Arc::new(messaging::mailbox::InProcessMessaging::new()),
        audit: Arc::new(audit::sqlite::SqliteAuditLog::new(Arc::clone(&conn))),
        policy_engine: Arc::new(policy::engine::DefaultPolicyEngine),
        epoch: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        tick_lock: Arc::new(tokio::sync::Mutex::new(())),
        snapshot_store: Arc::new(control_plane::snapshot_store::InMemorySnapshotStore::new()),
        tick_history: control_plane::tick_history::new_memory_tick_history(),
        scenario_store: Arc::new(control_plane::scenario_store::InMemoryScenarioStore::new()),
        invariant_store: Arc::new(control_plane::invariant_store::InMemoryInvariantStore::new()),
    });

    let topo_spec = std::env::var("TOPOLOGY").unwrap_or_else(|_| "grid".to_string());
    let cell_types = vec![
        topology::CellType {
            name: "counter",
            wasm: counter_wasm(),
            role: azulejos_core::graph::NodeRole::Worker,
        },
        topology::CellType {
            name: "logger",
            wasm: logger_wasm(),
            role: azulejos_core::graph::NodeRole::Gateway,
        },
        topology::CellType {
            name: "sensor",
            wasm: sensor_wasm(),
            role: azulejos_core::graph::NodeRole::Sensor,
        },
        topology::CellType {
            name: "actuator",
            wasm: actuator_wasm(),
            role: azulejos_core::graph::NodeRole::Actuator,
        },
    ];
    let type_names: Vec<&str> = cell_types.iter().map(|t| t.name).collect();
    println!(
        "  Building topology: {topo_spec}  cell types: [{}] …",
        type_names.join(", ")
    );
    let info = topology::build_from_env(Arc::clone(&app_state), cell_types).await?;
    println!(
        "  ✅  {} ({} nodes, {} edges)",
        info.description, info.node_count, info.edge_count
    );

    let tick_history = Arc::new(TickHistory::new(100));
    let viz = Arc::new(VizState {
        app: Arc::clone(&app_state),
        tick_history,
        topology_desc: info.description.clone(),
    });

    // Mount the full control-plane API under /api so cells, modules, graph
    // edges etc. can be managed live without restarting.
    let api_router = control_plane::router::build(Arc::clone(&app_state));

    let router = Router::new()
        .route("/", get(serve_ui))
        .route("/graph-state", get(graph_state))
        .route("/tick", post(tick_step))
        .route("/timeline", get(timeline))
        .route("/last-tick-order", get(last_tick_order))
        .with_state(viz)
        .nest("/api", api_router);

    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(7777);
    println!();
    println!("  ┌─────────────────────────────────────────────────┐");
    println!("  │  Server ready → http://localhost:{port}           │");
    println!("  │  Topology-agnostic: any graph you create shows   │");
    println!("  │  up automatically on the next poll cycle.        │");
    println!("  │  Press Ctrl+C to stop                            │");
    println!("  └─────────────────────────────────────────────────┘");
    println!();

    tokio::spawn(async move {
        tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
        let url = format!("http://localhost:{port}");
        #[cfg(target_os = "macos")]
        let _ = std::process::Command::new("open").arg(&url).spawn();
        #[cfg(target_os = "linux")]
        let _ = std::process::Command::new("xdg-open").arg(&url).spawn();
        #[cfg(target_os = "windows")]
        let _ = std::process::Command::new("cmd")
            .args(["/c", "start", &url])
            .spawn();
    });

    let listener = tokio::net::TcpListener::bind(format!("127.0.0.1:{port}")).await?;
    axum::serve(listener, router).await?;
    Ok(())
}

// ── Embedded Three.js UI (topology-agnostic force-directed layout) ────────────

static UI_HTML: &str = r##"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>AZULEJOS — Cell Graph Visualizer</title>
<style>
  * { margin:0; padding:0; box-sizing:border-box; }
  body { background:#000; overflow:hidden; font-family:'Courier New',monospace; color:#0ff; }
  #canvas-container { position:fixed; inset:0; }

  #header {
    position:fixed; top:0; left:0; right:0; z-index:10;
    background:linear-gradient(180deg,rgba(0,0,0,.95) 0%,transparent 100%);
    padding:10px 20px 22px; pointer-events:none;
  }
  #ascii-title {
    font-size:10px; line-height:1.25; color:#0ff;
    white-space:pre; letter-spacing:1px;
  }

  #hud {
    position:fixed; bottom:0; left:0; right:0; z-index:10;
    background:linear-gradient(0deg,rgba(0,0,0,.95) 0%,transparent 100%);
    padding:22px 20px 14px;
    display:flex; align-items:flex-end; gap:16px;
  }
  #controls { display:flex; align-items:center; gap:10px; pointer-events:all; flex-wrap:wrap; }
  .btn {
    background:transparent; border:1px solid #0ff; color:#fff;
    padding:5px 14px; cursor:pointer; font-family:inherit; font-size:12px;
    text-transform:uppercase; letter-spacing:2px; transition:all .2s;
    box-shadow:0 0 8px rgba(0,255,255,.2);
  }
  .btn:hover { background:rgba(0,255,255,.15); box-shadow:0 0 16px rgba(0,255,255,.5); }
  .btn.active { background:rgba(0,255,255,.2); border-color:#ff0; color:#ff0;
    box-shadow:0 0 12px rgba(255,255,0,.4); }
  #speed-slider {
    -webkit-appearance:none; width:90px; height:2px; background:#0ff; outline:none;
  }
  #speed-slider::-webkit-slider-thumb {
    -webkit-appearance:none; width:11px; height:11px;
    border-radius:50%; background:#0ff; cursor:pointer; box-shadow:0 0 6px #0ff;
  }
  #search-input {
    background:rgba(0,0,0,.7); border:1px solid rgba(0,255,255,.4); color:#fff;
    padding:4px 10px; font-family:inherit; font-size:11px; width:150px; outline:none;
    letter-spacing:1px;
  }
  #search-input::placeholder { color:#777; }
  #search-input:focus { border-color:#0ff; box-shadow:0 0 6px rgba(0,255,255,.25); }
  #epoch-display { font-size:26px; font-weight:bold; letter-spacing:4px;
    color:#ff0; margin-left:auto; }
  #epoch-label { font-size:10px; color:#888; letter-spacing:3px; }
  #node-count { font-size:12px; color:#888; letter-spacing:2px; margin-left:12px; }

  #timeline-strip {
    position:fixed; bottom:62px; left:0; right:0; z-index:10;
    height:44px; overflow-x:auto; overflow-y:hidden;
    display:flex; align-items:center; gap:6px; padding:0 14px;
    background:linear-gradient(0deg,rgba(0,0,0,.7) 0%,transparent 100%);
    pointer-events:all; white-space:nowrap;
    scrollbar-width:thin; scrollbar-color:rgba(0,255,255,.2) transparent;
  }
  .epoch-chip {
    display:inline-flex; align-items:center;
    border:1px solid rgba(0,255,255,.2); padding:2px 7px;
    font-size:9px; letter-spacing:1px; cursor:pointer;
    transition:all .2s; color:#0cc; background:rgba(0,255,255,.06);
    flex-shrink:0;
  }
  .epoch-chip:hover { border-color:#0ff; color:#0ff; background:rgba(0,255,255,.12); }
  .epoch-chip.pulse { border-color:#ff0; color:#ff0; background:rgba(255,255,0,.12);
    box-shadow:0 0 8px rgba(255,255,0,.35); }

  #log-panel {
    position:fixed; right:0; top:90px; bottom:70px; width:280px; z-index:10;
    background:rgba(0,0,0,.92); border-left:1px solid rgba(0,255,255,.25);
    padding:12px; overflow:hidden; pointer-events:none;
  }
  #log-title { font-size:11px; color:#0ff; letter-spacing:3px; margin-bottom:8px; }
  #log-entries { font-size:11px; line-height:1.8; color:#cfc; overflow:hidden; }
  .log-entry { border-bottom:1px solid rgba(255,255,255,.07); padding:4px 0;
    animation:fadeIn .3s ease; }
  .log-epoch { color:#ff0; font-weight:bold; }
  .log-cell  { color:#0ff; }
  .log-role  { color:#c8c8ff; }
  .log-digest { color:#9d9; font-size:10px; }
  @keyframes fadeIn { from{opacity:0;transform:translateY(-4px)} to{opacity:1} }

  #layout-badge {
    position:fixed; left:20px; bottom:70px; z-index:10; pointer-events:none;
    font-size:10px; color:#666; letter-spacing:2px;
  }

  /* Stats panel replaces old #color-legend */
  #stats-panel {
    position:fixed; left:12px; top:50%; transform:translateY(-50%);
    z-index:10; pointer-events:none; font-size:11px; color:#ccc;
    letter-spacing:1px; min-width:150px;
    background:rgba(0,0,0,.85); border:1px solid rgba(0,255,255,.18);
    padding:12px 14px;
  }
  #stats-topology { color:#0ff; font-size:11px; margin-bottom:10px; font-weight:bold; }
  #stats-counts   { color:#eee; font-size:11px; line-height:2.0; }
  #stats-roles    { color:#ddd; font-size:11px; line-height:2.0; margin-top:4px; }
  #stats-tick     { color:#afa; font-size:11px; line-height:2.0; }
  .legend-item { display:flex; align-items:center; gap:7px; margin:4px 0; font-size:11px; color:#ccc; }
  .legend-dot  { width:9px; height:9px; border-radius:50%; flex-shrink:0; }

  /* Epoch tooltip */
  #tooltip-chip {
    position:fixed; z-index:30; pointer-events:none;
    background:rgba(0,0,0,.95); border:1px solid rgba(0,255,255,.4);
    padding:8px 12px; font-size:11px; color:#fff; letter-spacing:1px;
    max-width:240px; line-height:1.8; display:none;
  }
  .tooltip-row { color:#afa; font-size:11px; }
</style>
</head>
<body>
<div id="canvas-container"></div>

<div id="header">
  <pre id="ascii-title">
  █████╗ ███████╗██╗   ██╗██╗     ███████╗     ██╗ ██████╗ ███████╗
 ██╔══██╗╚══███╔╝██║   ██║██║     ██╔════╝     ██║██╔═══██╗██╔════╝
 ███████║  ███╔╝ ██║   ██║██║     █████╗       ██║██║   ██║███████╗
 ██╔══██║ ███╔╝  ██║   ██║██║     ██╔══╝  ██   ██║██║   ██║╚════██║
 ██║  ██║███████╗╚██████╔╝███████╗███████╗╚█████╔╝╚██████╔╝███████║
 ╚═╝  ╚═╝╚══════╝ ╚═════╝ ╚══════╝╚══════╝ ╚════╝  ╚═════╝ ╚══════╝
         ·  FORCE-DIRECTED  ·  TOPOLOGY-AGNOSTIC  ·  LIVE  ·</pre>
</div>

<div id="timeline-strip"></div>

<div id="hud">
  <div id="controls">
    <button class="btn" id="btn-tick"     onclick="doTick()">⚡ TICK</button>
    <button class="btn" id="btn-auto"     onclick="toggleAuto()">▶ AUTO</button>
    <span style="font-size:11px;color:#555">SPD</span>
    <input type="range" id="speed-slider" min="1" max="10" value="3">
    <button class="btn" id="btn-orbit"    onclick="toggleOrbit()">⟲ ORBIT</button>
    <button class="btn" id="btn-relayout" onclick="relayout()">⊹ RELAYOUT</button>
    <button class="btn" id="btn-2d"       onclick="toggle2D()">2D FLAT</button>
    <input type="text"  id="search-input" placeholder="search nodes…">
  </div>
  <span id="node-count"></span>
  <div style="margin-left:auto;text-align:right">
    <div id="epoch-label">EPOCH</div>
    <div id="epoch-display">0000</div>
  </div>
</div>

<div id="log-panel">
  <div id="log-title">◈ AUDIT STREAM</div>
  <div id="log-entries"></div>
</div>

<div id="inspector" style="display:none; position:fixed; right:0; top:90px; bottom:70px; width:270px; z-index:11; background:rgba(0,0,0,.9); border-left:1px solid rgba(0,255,255,.3); padding:12px; font-size:10px; overflow-y:auto;">
  <div id="insp-title" style="color:#0ff; letter-spacing:3px; margin-bottom:10px; font-size:11px;">◈ INSPECTOR</div>
  <div id="insp-body"></div>
  <button onclick="document.getElementById('inspector').style.display='none'; document.getElementById('log-panel').style.display=''; clearFocusMode();"
    style="margin-top:12px; background:transparent; border:1px solid #555; color:#555; padding:3px 8px; cursor:pointer; font-family:inherit; font-size:10px;">✕ CLOSE</button>
</div>

<!-- Dynamic stats panel (replaces static color-legend) -->
<div id="stats-panel">
  <div id="stats-topology"></div>
  <div id="stats-counts"></div>
  <div id="stats-roles"></div>
  <div style="font-size:10px;color:#888;margin:10px 0 4px;letter-spacing:2px">LAST TICK</div>
  <div id="stats-tick"></div>
  <div style="font-size:10px;color:#888;margin:10px 0 4px;letter-spacing:2px">ROLE LEGEND</div>
  <div id="stats-legend">
    <div class="legend-item"><div class="legend-dot" style="background:#1a44ff;box-shadow:0 0 5px #1a44ff"></div>Worker</div>
    <div class="legend-item"><div class="legend-dot" style="background:#ff8800;box-shadow:0 0 5px #f80"></div>Gateway</div>
    <div class="legend-item"><div class="legend-dot" style="background:#cc00ff;box-shadow:0 0 5px #c0f"></div>Supervisor</div>
    <div class="legend-item"><div class="legend-dot" style="background:#00ff88;box-shadow:0 0 5px #0f8"></div>Sensor</div>
    <div class="legend-item"><div class="legend-dot" style="background:#ff4488;box-shadow:0 0 5px #f48"></div>Actuator</div>
  </div>
</div>

<div id="layout-badge">FORCE-DIRECTED LAYOUT • POLLS /graph-state</div>
<div id="tooltip-chip"></div>

<script type="importmap">
{"imports":{"three":"https://cdn.jsdelivr.net/npm/three@0.160.0/build/three.module.js","three/addons/":"https://cdn.jsdelivr.net/npm/three@0.160.0/examples/jsm/"}}
</script>

<script type="module">
import * as THREE from 'three';
import { OrbitControls }   from 'three/addons/controls/OrbitControls.js';
import { EffectComposer }  from 'three/addons/postprocessing/EffectComposer.js';
import { RenderPass }      from 'three/addons/postprocessing/RenderPass.js';
import { UnrealBloomPass } from 'three/addons/postprocessing/UnrealBloomPass.js';

// ── Scene ────────────────────────────────────────────────────────────────────
const renderer = new THREE.WebGLRenderer({ antialias:true });
renderer.setSize(innerWidth, innerHeight);
renderer.setPixelRatio(devicePixelRatio);
renderer.toneMapping = THREE.ACESFilmicToneMapping;
document.getElementById('canvas-container').appendChild(renderer.domElement);

const scene = new THREE.Scene();
scene.background = new THREE.Color(0x000408);
scene.fog = new THREE.FogExp2(0x000408, 0.025);

const camera = new THREE.PerspectiveCamera(55, innerWidth/innerHeight, 0.1, 300);
camera.position.set(0, 6, 28);

const composer = new EffectComposer(renderer);
composer.addPass(new RenderPass(scene, camera));
composer.addPass(new UnrealBloomPass(new THREE.Vector2(innerWidth, innerHeight), 1.2, 0.5, 0.15));

const controls = new OrbitControls(camera, renderer.domElement);
controls.enableDamping = true;
controls.dampingFactor = 0.05;
controls.autoRotate = true;
controls.autoRotateSpeed = 0.35;

scene.add(new THREE.AmbientLight(0x001122, 2));
const ptLight = new THREE.PointLight(0x0088ff, 3, 80);
ptLight.position.set(0, 12, 6);
scene.add(ptLight);

// Stars
const starPos = new Float32Array(1400 * 3);
for (let i = 0; i < starPos.length; i++) starPos[i] = (Math.random()-0.5)*220;
const starGeo = new THREE.BufferGeometry();
starGeo.setAttribute('position', new THREE.BufferAttribute(starPos, 3));
scene.add(new THREE.Points(starGeo, new THREE.PointsMaterial({ color:0xffffff, size:0.14 })));

// Dust
const dustCount = 350;
const dustArr   = new Float32Array(dustCount * 3);
for (let i = 0; i < dustCount; i++) {
  dustArr[i*3]   = (Math.random()-.5)*40;
  dustArr[i*3+1] = (Math.random()-.5)*20;
  dustArr[i*3+2] = (Math.random()-.5)*30;
}
const dustGeo = new THREE.BufferGeometry();
dustGeo.setAttribute('position', new THREE.BufferAttribute(dustArr, 3));
const dustPts = new THREE.Points(dustGeo, new THREE.PointsMaterial({ color:0x004466, size:0.07, transparent:true, opacity:0.5 }));
scene.add(dustPts);

// ── Colour helpers ────────────────────────────────────────────────────────────
function statusToEmissive(status) {
  switch(status) {
    case 'Idle':       return new THREE.Color(0x1a44ff);
    case 'Running':    return new THREE.Color(0x00ff66);
    case 'Suspended':  return new THREE.Color(0xff8800);
    case 'Failed':     return new THREE.Color(0xff2200);
    case 'Terminated': return new THREE.Color(0x444444);
    default:           return new THREE.Color(0x1a44ff);
  }
}
function countToIntensity(n) { return 0.4 + Math.min(n * 0.12, 2); }

// ── Graph state ───────────────────────────────────────────────────────────────
const nodes     = new Map();   // id → node descriptor
const edgeLines = new Map();   // `from→to` → edge descriptor
const lastTickOrder = new Map(); // cell_id → execution order
const particles = [];           // active travel particles

const nodeGeo = new THREE.IcosahedronGeometry(0.38, 2);
const cageGeo = new THREE.EdgesGeometry(new THREE.IcosahedronGeometry(0.41, 2));
const tempV   = new THREE.Vector3();

// Per-role geometry pairs [meshGeo, cageGeo] — each node gets its own instance
function roleGeometry(role) {
  switch(role) {
    case 'Gateway':    { const g = new THREE.OctahedronGeometry(0.44, 0);
                         return [g, new THREE.EdgesGeometry(g)]; }
    case 'Supervisor': { const g = new THREE.BoxGeometry(0.60, 0.60, 0.60);
                         return [g, new THREE.EdgesGeometry(g)]; }
    case 'Sensor':     { const g = new THREE.TetrahedronGeometry(0.50, 0);
                         return [g, new THREE.EdgesGeometry(g)]; }
    case 'Actuator':   { const g = new THREE.ConeGeometry(0.30, 0.72, 8);
                         const gc = new THREE.ConeGeometry(0.32, 0.75, 8);
                         return [g, new THREE.EdgesGeometry(gc)]; }
    default:           return [nodeGeo, cageGeo];  // Worker — shared
  }
}

function getOrCreateNode(id, label, role, name) {
  if (nodes.has(id)) return nodes.get(id);

  // Role colour palette — base (body fill), emissive (glow), wire (cage), cssAccent (label pill)
  const roleColors = {
    Worker:     { base:0x0a1a3a, emissive:0x2266ff, wire:0x44aaff, cssAccent:'#44aaff' },
    Gateway:    { base:0x2a1500, emissive:0xff7700, wire:0xffbb44, cssAccent:'#ffbb44' },
    Supervisor: { base:0x220033, emissive:0xbb00ff, wire:0xee55ff, cssAccent:'#ee55ff' },
    Sensor:     { base:0x002a10, emissive:0x00ff66, wire:0x33ffaa, cssAccent:'#33ffaa' },
    Actuator:   { base:0x2a000f, emissive:0xff1155, wire:0xff5588, cssAccent:'#ff5588' },
  };
  const rc = roleColors[role] || roleColors.Worker;

  const mat = new THREE.MeshStandardMaterial({
    color:rc.base, emissive:new THREE.Color(rc.emissive), emissiveIntensity:0.5,
    metalness:0.4, roughness:0.3,
    transparent:true, opacity:1,
  });
  const [mGeo, wGeo] = roleGeometry(role);
  const mesh = new THREE.Mesh(mGeo, mat);
  const wire = new THREE.LineSegments(wGeo,
    new THREE.LineBasicMaterial({ color:rc.wire, transparent:true, opacity:0.45 }));

  const ringGeo = new THREE.TorusGeometry(0.52, 0.03, 8, 24);
  const ringMat = new THREE.MeshBasicMaterial({ color:0x00ffff, transparent:true, opacity:0 });
  const ring    = new THREE.Mesh(ringGeo, ringMat);

  const r = 8, theta = Math.random()*Math.PI*2, phi = Math.acos(2*Math.random()-1);
  const px = r*Math.sin(phi)*Math.cos(theta);
  const py = r*Math.sin(phi)*Math.sin(theta);
  const pz = r*Math.cos(phi);
  mesh.position.set(px,py,pz);
  wire.position.copy(mesh.position);
  ring.position.copy(mesh.position);
  scene.add(mesh); scene.add(wire); scene.add(ring);

  const el = document.createElement('div');
  el.style.cssText = `position:fixed;pointer-events:none;z-index:5;font-family:"Courier New",monospace;font-size:11px;color:#fff;background:rgba(0,0,0,.82);padding:1px 5px;text-align:center;white-space:pre;line-height:1.5;border-left:3px solid ${rc.cssAccent};`;
  document.body.appendChild(el);

  const nd = {
    id, label, name: name||label, role: role||'Worker', roleAccent: rc.cssAccent,
    mesh, wire, ring, label_el:el,
    pos:{x:px,y:py,z:pz}, vel:{x:0,y:0,z:0},
    count:0, tickAnim:0, status:'Idle', mailbox_len:0, stateData:{},
  };
  nodes.set(id, nd);
  return nd;
}

function edgeKindColor(kind) {
  switch(kind) {
    case 'MessageChannel': return { line:0x002255, arrow:0x004488, lineH:0x00ffff, arrowH:0x00ffff };
    case 'DependsOn':      return { line:0x553300, arrow:0x775500, lineH:0xff8800, arrowH:0xff8800 };
    case 'Supervisory':    return { line:0x330044, arrow:0x660088, lineH:0xcc00ff, arrowH:0xcc00ff };
    default:               return { line:0x002255, arrow:0x004488, lineH:0x00ffff, arrowH:0x00ffff };
  }
}

function getOrCreateEdge(fromId, toId, edgeKind) {
  const key = `${fromId}→${toId}`;
  if (edgeLines.has(key)) return;

  const nf = nodes.get(fromId), nt = nodes.get(toId);
  if (!nf || !nt) return;

  const ec  = edgeKindColor(edgeKind);
  const pf  = nf.mesh.position.clone(), pt = nt.mesh.position.clone();
  const dir = new THREE.Vector3().subVectors(pt, pf).normalize();
  const start = pf.clone().addScaledVector(dir,  0.46);
  const end   = pt.clone().addScaledVector(dir, -0.58);

  const lineMat = new THREE.LineBasicMaterial({ color:ec.line, transparent:true, opacity:0.5 });
  const line    = new THREE.Line(new THREE.BufferGeometry().setFromPoints([start, end]), lineMat);
  scene.add(line);

  const arrowLen  = 0.22;
  const arrowBase = end.clone().addScaledVector(dir, -arrowLen);
  const up3  = Math.abs(dir.y) < 0.9 ? new THREE.Vector3(0,1,0) : new THREE.Vector3(1,0,0);
  const perp = new THREE.Vector3().crossVectors(dir, up3).normalize().multiplyScalar(0.1);
  const arrowMat = new THREE.LineBasicMaterial({ color:ec.arrow, transparent:true, opacity:0.6 });
  const arrowGeo = new THREE.BufferGeometry().setFromPoints([
    arrowBase.clone().add(perp), end.clone(), arrowBase.clone().sub(perp), end.clone()
  ]);
  const arrow = new THREE.LineSegments(arrowGeo, arrowMat);
  scene.add(arrow);

  edgeLines.set(key, {
    line, arrow, lineMat, arrowMat, fromId, toId, edgeKind, flashAnim:0,
    baseLineColor:ec.line, baseArrowColor:ec.arrow, hlLineColor:ec.lineH, hlArrowColor:ec.arrowH,
  });
}

// ── Force-directed simulation ─────────────────────────────────────────────────
const REPULSION = 18;
const SPRING    = 0.04;
const REST_LEN  = 4.5;
const DAMPING   = 0.82;
const GRAVITY   = 0.008;
let simActive   = true;
let simFrame    = 0;

function stepSimulation() {
  if (!simActive) return;
  simFrame++;
  if (simFrame > 300) { simActive = false; return; }
  const alpha = Math.max(0.05, 1 - simFrame/280);
  const nArr  = [...nodes.values()];

  for (let i = 0; i < nArr.length; i++) {
    for (let j = i+1; j < nArr.length; j++) {
      const a = nArr[i], b = nArr[j];
      const dx = b.pos.x-a.pos.x, dy = b.pos.y-a.pos.y, dz = b.pos.z-a.pos.z;
      const d2 = dx*dx+dy*dy+dz*dz+0.01, d = Math.sqrt(d2);
      const f = (REPULSION/d2)*alpha, nx=dx/d, ny=dy/d, nz=dz/d;
      a.vel.x-=f*nx; a.vel.y-=f*ny; a.vel.z-=f*nz;
      b.vel.x+=f*nx; b.vel.y+=f*ny; b.vel.z+=f*nz;
    }
  }

  for (const [, edge] of edgeLines) {
    const nf = nodes.get(edge.fromId), nt = nodes.get(edge.toId);
    if (!nf || !nt) continue;
    const dx=nt.pos.x-nf.pos.x, dy=nt.pos.y-nf.pos.y, dz=nt.pos.z-nf.pos.z;
    const d = Math.sqrt(dx*dx+dy*dy+dz*dz)+0.001;
    const f = SPRING*(d-REST_LEN)*alpha, nx=dx/d, ny=dy/d, nz=dz/d;
    nf.vel.x+=f*nx; nf.vel.y+=f*ny; nf.vel.z+=f*nz;
    nt.vel.x-=f*nx; nt.vel.y-=f*ny; nt.vel.z-=f*nz;
  }

  for (const n of nArr) {
    n.vel.x = (n.vel.x - n.pos.x*GRAVITY)*DAMPING;
    n.vel.y = (n.vel.y - n.pos.y*GRAVITY)*DAMPING;
    n.vel.z = (n.vel.z - n.pos.z*GRAVITY)*DAMPING;
    if (is2DMode) { n.vel.z = 0; n.pos.z = 0; }
    n.pos.x += n.vel.x; n.pos.y += n.vel.y; n.pos.z += n.vel.z;
    n.mesh.position.set(n.pos.x, n.pos.y, n.pos.z);
    n.wire.position.copy(n.mesh.position);
    n.ring.position.copy(n.mesh.position);
  }
  rebuildEdgeGeometry();
}

function rebuildEdgeGeometry() {
  for (const [, e] of edgeLines) {
    const nf = nodes.get(e.fromId), nt = nodes.get(e.toId);
    if (!nf || !nt) continue;
    const pf  = nf.mesh.position.clone(), pt = nt.mesh.position.clone();
    const dir = new THREE.Vector3().subVectors(pt, pf).normalize();
    const start = pf.clone().addScaledVector(dir,  0.46);
    const end   = pt.clone().addScaledVector(dir, -0.58);
    e.line.geometry.setFromPoints([start, end]);
    const arrowLen=0.22, arrowBase=end.clone().addScaledVector(dir,-arrowLen);
    const up3r = Math.abs(dir.y)<0.9 ? new THREE.Vector3(0,1,0) : new THREE.Vector3(1,0,0);
    const perp = new THREE.Vector3().crossVectors(dir,up3r).normalize().multiplyScalar(0.1);
    e.arrow.geometry.setFromPoints([
      arrowBase.clone().add(perp), end.clone(), arrowBase.clone().sub(perp), end.clone()
    ]);
  }
}

window.relayout = function() {
  simFrame = 0; simActive = true;
  for (const n of nodes.values()) {
    const r=8, t=Math.random()*Math.PI*2, p=Math.acos(2*Math.random()-1);
    n.pos = { x:r*Math.sin(p)*Math.cos(t), y:r*Math.sin(p)*Math.sin(t), z: is2DMode ? 0 : r*Math.cos(p) };
    n.vel = {x:0,y:0,z:0};
    n.mesh.position.set(n.pos.x, n.pos.y, n.pos.z);
    n.wire.position.copy(n.mesh.position);
    n.ring.position.copy(n.mesh.position);
  }
};

// ── 2D flat mode ──────────────────────────────────────────────────────────────
let is2DMode = false;
window.toggle2D = function() {
  is2DMode = !is2DMode;
  const btn = document.getElementById('btn-2d');
  if (is2DMode) {
    btn.classList.add('active'); btn.textContent = '3D';
    controls.enabled = false; controls.autoRotate = false;
    camera.position.set(0, 0, 35); camera.up.set(0, 1, 0); camera.lookAt(0, 0, 0);
    for (const n of nodes.values()) { n.pos.z = 0; n.vel.z = 0; }
  } else {
    btn.classList.remove('active'); btn.textContent = '2D FLAT';
    controls.enabled = true;
    camera.position.set(0, 6, 28); camera.up.set(0, 1, 0); camera.lookAt(0, 0, 0);
  }
};

// ── Neighbor focus ────────────────────────────────────────────────────────────
let focusedNodeId = null;

function applyOpacity() {
  if (searchQuery) {
    const q = searchQuery.toLowerCase();
    for (const [, n] of nodes) {
      const match = (n.name||n.label).toLowerCase().includes(q) || n.role.toLowerCase().includes(q);
      n.mesh.material.opacity = match ? 1 : 0.15;
      n.wire.material.opacity = match ? 0.35 : 0.05;
    }
  } else if (focusedNodeId) {
    const connected = new Set([focusedNodeId]);
    for (const [, e] of edgeLines) {
      if (e.fromId === focusedNodeId || e.toId === focusedNodeId) {
        connected.add(e.fromId); connected.add(e.toId);
      }
    }
    for (const [id, n] of nodes) {
      const hit = connected.has(id);
      n.mesh.material.opacity = hit ? 1 : 0.08;
      n.wire.material.opacity = hit ? 0.35 : 0.05;
    }
    for (const [, e] of edgeLines) {
      const hit = e.fromId === focusedNodeId || e.toId === focusedNodeId;
      e.lineMat.opacity  = hit ? 0.5 : 0.05;
      e.arrowMat.opacity = hit ? 0.6 : 0.05;
    }
  } else {
    for (const [, n] of nodes) {
      n.mesh.material.opacity = 1; n.wire.material.opacity = 0.35;
    }
    for (const [, e] of edgeLines) {
      e.lineMat.opacity = 0.5; e.arrowMat.opacity = 0.6;
    }
  }
}

window.clearFocusMode = function() {
  focusedNodeId = null; applyOpacity();
};

// ── Search / filter ───────────────────────────────────────────────────────────
let searchQuery = '';
document.getElementById('search-input').addEventListener('input', function() {
  searchQuery = this.value.trim();
  applyOpacity();
});

// ── Graph state polling ───────────────────────────────────────────────────────
let currentEdgeList = [];
let lastTickStats   = { cells:0, messages:0 };

async function refreshGraphState() {
  try {
    const res  = await fetch('/graph-state');
    const data = await res.json();
    document.getElementById('epoch-display').textContent = String(data.epoch).padStart(4,'0');

    // Snapshot prev states before updating (for delta labels)
    const prevStates = new Map();
    for (const [id, n] of nodes) prevStates.set(id, Object.assign({}, n.stateData));

    const seenNodes = new Set();
    for (const nd of data.nodes) {
      seenNodes.add(nd.id);
      const n = getOrCreateNode(nd.id, nd.label, nd.role, nd.name);
      n.name = nd.name || nd.label;
      const ndCount = nd.state?.count ?? nd.state?.sensor_tick ?? 0;
      const prevSnap = prevStates.get(nd.id) || {};
      n.stateData   = nd.state || {};
      n.status      = nd.status || 'Idle';
      n.mailbox_len = nd.mailbox_len || 0;

      if (ndCount !== n.count || nd.status !== n._lastStatus) {
        n.count = ndCount; n._lastStatus = nd.status;
        n.tickAnim = 0.75;
        const c = statusToEmissive(nd.status);
        n.mesh.material.emissive.copy(c);
        n.mesh.material.emissiveIntensity = countToIntensity(ndCount);
        n.wire.material.color.copy(c);
        spawnStateDelta(nd.id, prevSnap, n.stateData);
      }

      // Mailbox halo: depth-based color and scale
      const depth = n.mailbox_len;
      if (depth === 0) {
        n.ring.material.opacity = 0; n.ring.scale.setScalar(1);
      } else if (depth === 1) {
        n.ring.material.color.setHex(0x00ffff); n.ring.material.opacity = 0.5;
        n.ring.scale.setScalar(1.1);
      } else if (depth <= 3) {
        n.ring.material.color.setHex(0xffff00); n.ring.material.opacity = 0.65;
        n.ring.scale.setScalar(1 + depth*0.12);
      } else {
        n.ring.material.color.setHex(0xff3300); n.ring.material.opacity = 0.85;
        n.ring.scale.setScalar(1 + Math.min(depth*0.1, 0.8));
      }
    }

    for (const [id, n] of nodes) {
      if (!seenNodes.has(id)) {
        // Only dispose geometry for non-Worker roles (Workers share global nodeGeo/cageGeo)
        if (n.role !== 'Worker') { n.mesh.geometry.dispose(); n.wire.geometry.dispose(); }
        n.mesh.material.dispose();
        n.wire.material.dispose();
        n.ring.geometry.dispose(); n.ring.material.dispose();
        scene.remove(n.mesh); scene.remove(n.wire); scene.remove(n.ring);
        n.label_el.remove(); nodes.delete(id);
      }
    }

    const seenEdges = new Set();
    for (const e of data.edges) {
      const key = `${e.from_id}→${e.to_id}`;
      seenEdges.add(key);
      getOrCreateEdge(e.from_id, e.to_id, e.edge_kind);
    }
    for (const [key, e] of edgeLines) {
      if (!seenEdges.has(key)) {
        e.line.geometry.dispose(); e.line.material.dispose();
        e.arrow.geometry.dispose(); e.arrow.material.dispose();
        scene.remove(e.line); scene.remove(e.arrow); edgeLines.delete(key);
      }
    }
    currentEdgeList = data.edges;

    document.getElementById('node-count').textContent =
      `${data.nodes.length} NODES  ${data.edges.length} EDGES`;

    const newNC = data.nodes.length, newEC = data.edges.length;
    if (newNC !== refreshGraphState._prevNodes || newEC !== refreshGraphState._prevEdges) {
      refreshGraphState._prevNodes = newNC; refreshGraphState._prevEdges = newEC;
      if (newNC > 0) relayout();
    }

    updateStatsPanel(data);
    applyOpacity();

    const title = document.getElementById('log-title');
    if (title) { title.style.color = ''; title.textContent = '◈ AUDIT STREAM'; }
  } catch(err) {
    const title = document.getElementById('log-title');
    if (title) { title.style.color = '#ff4444'; title.textContent = `FETCH ERROR: ${err.message}`; }
  }
}

// ── Stats panel ───────────────────────────────────────────────────────────────
function updateStatsPanel(data) {
  const topEl = document.getElementById('stats-topology');
  if (topEl) topEl.textContent = data.topology || '';

  const cntEl = document.getElementById('stats-counts');
  if (cntEl) cntEl.innerHTML =
    `<span style="color:#0ff">${data.nodes.length}</span> nodes&nbsp;&nbsp;<span style="color:#0ff">${data.edges.length}</span> edges`;

  const rolesEl = document.getElementById('stats-roles');
  if (rolesEl) {
    const rc = {};
    for (const nd of data.nodes) rc[nd.role] = (rc[nd.role]||0)+1;
    rolesEl.innerHTML = Object.entries(rc)
      .map(([r, c]) => `<div style="color:#557">${r}: <span style="color:#0a8">${c}</span></div>`)
      .join('');
  }

  const tickEl = document.getElementById('stats-tick');
  if (tickEl) tickEl.innerHTML =
    `<div>cells: <span style="color:#0a0">${lastTickStats.cells}</span></div>` +
    `<div>msgs:  <span style="color:#0a0">${lastTickStats.messages}</span></div>` +
    `<div>drop:  <span style="color:#0a0">0</span></div>`;
}

// ── Floating state-delta labels ───────────────────────────────────────────────
function spawnStateDelta(nodeId, prevState, newState) {
  let deltaStr = '';
  for (const [key, val] of Object.entries(newState)) {
    if (typeof val === 'number' && typeof prevState[key] === 'number') {
      const diff = val - prevState[key];
      if (diff !== 0) deltaStr += (diff > 0 ? '+' : '') + diff + ' ';
    }
  }
  if (!deltaStr) return;
  const n = nodes.get(nodeId);
  if (!n) return;
  const el = document.createElement('div');
  el.textContent = deltaStr.trim();
  el.style.cssText = 'position:fixed;pointer-events:none;z-index:20;font-size:12px;font-family:"Courier New",monospace;color:#0ff;text-shadow:0 0 6px #0ff;transition:transform 1.5s ease-out,opacity 1.5s ease-out;opacity:1;';
  document.body.appendChild(el);
  tempV.copy(n.mesh.position).project(camera);
  el.style.left = ((tempV.x*.5+.5)*innerWidth)+'px';
  el.style.top  = ((tempV.y*-.5+.5)*innerHeight)+'px';
  requestAnimationFrame(() => requestAnimationFrame(() => {
    el.style.transform = 'translateY(-35px)'; el.style.opacity = '0';
  }));
  setTimeout(() => el.remove(), 1600);
}

// ── Exec-order badges ─────────────────────────────────────────────────────────
function spawnExecOrderBadges() {
  const circled = ['①','②','③','④','⑤','⑥','⑦','⑧','⑨'];
  for (const [cellId, order] of lastTickOrder) {
    const n = nodes.get(cellId);
    if (!n) continue;
    const sc = statusToEmissive(n.status || 'Idle');
    const cs = `rgb(${(sc.r*255)|0},${(sc.g*255)|0},${(sc.b*255)|0})`;
    const badge = document.createElement('div');
    badge.textContent = (order >= 1 && order <= 9) ? circled[order-1] : order+'.';
    badge.style.cssText = `position:fixed;pointer-events:none;z-index:20;font-size:18px;color:${cs};text-shadow:0 0 10px ${cs},0 0 22px ${cs};transition:transform 3s ease-out,opacity 3s ease-out;opacity:1;`;
    document.body.appendChild(badge);
    tempV.copy(n.mesh.position).project(camera);
    badge.style.left = ((tempV.x*.5+.5)*innerWidth - 9)+'px';
    badge.style.top  = ((tempV.y*-.5+.5)*innerHeight - 40)+'px';
    requestAnimationFrame(() => requestAnimationFrame(() => {
      badge.style.transform = 'translateY(-28px)'; badge.style.opacity = '0';
    }));
    setTimeout(() => badge.remove(), 3100);
  }
}

// ── Particle flow on edges ────────────────────────────────────────────────────
function spawnEdgeParticles(activeSenders) {
  for (const [, e] of edgeLines) {
    if (activeSenders.size > 0 && !activeSenders.has(e.fromId)) continue;
    const nf = nodes.get(e.fromId), nt = nodes.get(e.toId);
    if (!nf || !nt) continue;
    const ec    = edgeKindColor(e.edgeKind || 'MessageChannel');
    const count = 2 + (Math.random() > 0.5 ? 1 : 0);
    for (let i = 0; i < count; i++) {
      const geo  = new THREE.SphereGeometry(0.08, 6, 6);
      const mat  = new THREE.MeshBasicMaterial({ color:ec.lineH, transparent:true, opacity:0.9 });
      const mesh = new THREE.Mesh(geo, mat);
      mesh.position.set(nf.pos.x, nf.pos.y, nf.pos.z);
      scene.add(mesh);
      particles.push({
        mesh,
        from:  {x:nf.pos.x, y:nf.pos.y, z:nf.pos.z},
        to:    {x:nt.pos.x, y:nt.pos.y, z:nt.pos.z},
        t:     -i * 0.22,
        speed: 0.028 + Math.random()*0.01,
      });
    }
  }
}

// ── Tick ─────────────────────────────────────────────────────────────────────
let ticking = false;
window.doTick = async function() {
  if (ticking) return;
  ticking = true;
  document.getElementById('btn-tick').textContent = '⏳…';
  try {
    const res  = await fetch('/tick', { method:'POST' });
    const data = await res.json();
    if (!res.ok) {
      throw new Error(data.error || `HTTP ${res.status}`);
    }
    const activeSenders = new Set(
      (data.results||[]).filter(r => r.message_outcomes?.length > 0).map(r => r.cell_id)
    );
    lastTickStats.cells    = (data.results||[]).filter(r => !r.skipped).length;
    lastTickStats.messages = (data.results||[]).reduce((s,r) => s+(r.message_outcomes?.length||0), 0);

    let delay = 0;
    for (const [, e] of edgeLines) {
      if (activeSenders.size === 0 || activeSenders.has(e.fromId)) {
        setTimeout(() => {
          e.flashAnim = 1;
          e.lineMat.color.setHex(e.hlLineColor);
          e.arrowMat.color.setHex(e.hlArrowColor);
        }, delay);
        delay += 12;
      }
    }
    setTimeout(() => {
      for (const [, e] of edgeLines) {
        e.lineMat.color.setHex(e.baseLineColor); e.arrowMat.color.setHex(e.baseArrowColor);
      }
    }, delay + 400);

    spawnEdgeParticles(activeSenders);
    await refreshGraphState();
    addToLog(data);
    await refreshLastTickOrder();
    spawnExecOrderBadges();
    refreshTimeline();

    const title = document.getElementById('log-title');
    if (title) { title.style.color = ''; title.textContent = '◈ AUDIT STREAM'; }
  } catch(err) {
    const title = document.getElementById('log-title');
    if (title) { title.style.color = '#ff4444'; title.textContent = `TICK ERROR: ${err.message}`; }
  }
  document.getElementById('btn-tick').textContent = '⚡ TICK';
  ticking = false;
};

// ── Auto-tick ─────────────────────────────────────────────────────────────────
let autoTimer = null;
window.toggleAuto = function() {
  const btn = document.getElementById('btn-auto');
  if (autoTimer) {
    clearInterval(autoTimer); autoTimer = null;
    btn.classList.remove('active'); btn.textContent = '▶ AUTO';
  } else {
    const spd = parseInt(document.getElementById('speed-slider').value);
    autoTimer = setInterval(() => window.doTick(), Math.round(2200/spd));
    btn.classList.add('active'); btn.textContent = '⏸ AUTO';
  }
};
document.getElementById('speed-slider').addEventListener('input', function() {
  if (autoTimer) { clearInterval(autoTimer); autoTimer = setInterval(() => window.doTick(), Math.round(2200/parseInt(this.value))); }
});
window.toggleOrbit = function() {
  controls.autoRotate = !controls.autoRotate;
  document.getElementById('btn-orbit').classList.toggle('active', controls.autoRotate);
};

// ── Audit log ─────────────────────────────────────────────────────────────────
const logEntries = [];
function addToLog(resp) {
  if (!resp?.results) return;
  for (const r of resp.results) {
    if (r.skipped) continue;
    const nd   = nodes.get(r.cell_id);
    const name = nd ? (nd.name||nd.label||r.cell_id.slice(0,8)) : r.cell_id.slice(0,8);
    const role = nd ? nd.role : '?';
    let changeSummary = '';
    if (nd?.stateData) {
      const nums = Object.entries(nd.stateData).filter(([,v]) => typeof v === 'number');
      if (nums.length) changeSummary = nums.map(([k,v]) => `${k}:${v}`).join(' ');
    }
    logEntries.unshift({ epoch:resp.epoch, name, role, changeSummary });
    if (logEntries.length > 14) logEntries.pop();
  }
  document.getElementById('log-entries').innerHTML = logEntries.map(e =>
    `<div class="log-entry">` +
    `<span class="log-epoch">ep:${String(e.epoch).padStart(3,'0')}</span> ` +
    `<span class="log-cell">${e.name}</span> ` +
    `<span class="log-role">(${e.role})</span>` +
    (e.changeSummary ? `<br><span class="log-digest">↳ ${e.changeSummary}</span>` : '') +
    `</div>`
  ).join('');
}

// ── Label projection ──────────────────────────────────────────────────────────
function updateLabels() {
  for (const [, n] of nodes) {
    tempV.copy(n.mesh.position).project(camera);
    const x = (tempV.x*.5+.5)*innerWidth;
    const y = (tempV.y*-.5+.5)*innerHeight;
    n.label_el.style.left = (x-24)+'px';
    n.label_el.style.top  = (y+22)+'px';
    // Flash "Running" while tickAnim is fresh (node just executed);
    // real backend status is polled every 1500ms but cells are idle by then
    const displayStatus = (n.tickAnim > 0.15) ? 'Running' : (n.status||'Idle');
    n.label_el.textContent = `${n.name||n.label}\n${n.role} · ${displayStatus}`;
    const statusColors = { Idle:'#7bf', Running:'#4f4', Suspended:'#fa0', Failed:'#f44', Terminated:'#888' };
    const sc = statusColors[displayStatus] || '#7bf';
    n.label_el.style.borderLeft  = `3px solid ${n.roleAccent||'#7bf'}`;
    n.label_el.style.borderRight = `3px solid ${sc}`;
  }
}

// ── Animation loop ────────────────────────────────────────────────────────────
const clock = new THREE.Clock();
function animate() {
  requestAnimationFrame(animate);
  const t = clock.getElapsedTime();

  if (is2DMode) {
    camera.position.set(0, 0, 35); camera.lookAt(0, 0, 0);
  }

  stepSimulation();

  for (const [, n] of nodes) {
    const pulse = .85 + .15*Math.sin(t*1.8 + n.id.charCodeAt(0)*.3);
    n.mesh.material.emissiveIntensity = countToIntensity(n.count)*pulse;
    if (n.tickAnim > .01) {
      const s = 1+n.tickAnim*.55;
      n.mesh.scale.setScalar(s); n.wire.scale.setScalar(s+.05);
      n.tickAnim *= .88;  // slower decay → "Running" label visible ~600ms
    } else {
      n.tickAnim = 0; n.mesh.scale.setScalar(1); n.wire.scale.setScalar(1);
    }
    n.wire.rotation.x = t*.18; n.wire.rotation.y = t*.22;
    n.ring.position.copy(n.mesh.position);
    n.ring.rotation.z = t*.4;
  }

  for (const [, e] of edgeLines) {
    if (e.flashAnim > .01) { e.flashAnim *= .93; e.lineMat.opacity = .5+e.flashAnim*.5; }
  }

  // Advance travel particles
  for (let i = particles.length-1; i >= 0; i--) {
    const p = particles[i];
    p.t += p.speed;
    if (p.t >= 1) {
      scene.remove(p.mesh); p.mesh.geometry.dispose(); p.mesh.material.dispose();
      particles.splice(i, 1);
    } else if (p.t > 0) {
      p.mesh.position.set(
        p.from.x + (p.to.x-p.from.x)*p.t,
        p.from.y + (p.to.y-p.from.y)*p.t,
        p.from.z + (p.to.z-p.from.z)*p.t
      );
      p.mesh.material.opacity = p.t < 0.1 ? p.t*9 : p.t > 0.85 ? (1-p.t)*6.67 : 0.9;
    }
  }

  // Drift dust
  for (let i = 0; i < dustCount; i++) {
    dustArr[i*3+1] += .002;
    if (dustArr[i*3+1] > 10) dustArr[i*3+1] = -10;
  }
  dustGeo.attributes.position.needsUpdate = true;

  controls.update();
  updateLabels();
  composer.render();
}

window.addEventListener('resize', () => {
  camera.aspect = innerWidth/innerHeight; camera.updateProjectionMatrix();
  renderer.setSize(innerWidth, innerHeight); composer.setSize(innerWidth, innerHeight);
});

refreshGraphState();
setInterval(refreshGraphState, 1500);

// ── Node click: inspector + neighbor focus ────────────────────────────────────
const raycaster = new THREE.Raycaster();
const mouse     = new THREE.Vector2();

window.addEventListener('click', (ev) => {
  if (ev.target !== renderer.domElement) return;
  mouse.x = (ev.clientX/innerWidth)*2-1;
  mouse.y = -(ev.clientY/innerHeight)*2+1;
  raycaster.setFromCamera(mouse, camera);
  const hits = raycaster.intersectObjects([...nodes.values()].map(n => n.mesh));
  if (hits.length > 0) {
    const nd = [...nodes.values()].find(n => n.mesh === hits[0].object);
    if (nd) {
      focusedNodeId = focusedNodeId === nd.id ? null : nd.id;
      applyOpacity();
      showInspector(nd);
    }
  } else {
    focusedNodeId = null; applyOpacity();
    document.getElementById('inspector').style.display = 'none';
    document.getElementById('log-panel').style.display = '';
  }
});

window.addEventListener('keydown', (ev) => {
  if (ev.key === 'Escape') {
    focusedNodeId = null; applyOpacity();
    document.getElementById('inspector').style.display = 'none';
    document.getElementById('log-panel').style.display = '';
  }
});

function showInspector(nd) {
  document.getElementById('log-panel').style.display = 'none';
  document.getElementById('inspector').style.display = '';
  const stateRows = Object.entries(nd.stateData || {}).map(([k,v]) =>
    `<div style="display:flex;justify-content:space-between;border-bottom:1px solid rgba(255,255,255,.05);padding:2px 0">` +
    `<span style="color:#888">${k}</span><span style="color:#0f8">${JSON.stringify(v)}</span></div>`
  ).join('') || '<div style="color:#444">— empty state —</div>';
  const ordNum  = lastTickOrder.get(nd.id);
  const ordInfo = ordNum != null
    ? `<div style="margin-bottom:2px"><span style="color:#555">EXEC ORDER</span> <span style="color:#ff0">${ordNum}</span></div>`
    : '';
  document.getElementById('insp-body').innerHTML =
    `<div style="color:#0ff;font-size:13px;font-weight:bold;margin-bottom:3px">${nd.name||nd.label}</div>` +
    `<div style="color:#336;font-size:8px;margin-bottom:8px;word-break:break-all">${nd.id}</div>` +
    `<div style="margin-bottom:2px"><span style="color:#555">ROLE</span> <span style="color:#fff">${nd.role}</span></div>` +
    `<div style="margin-bottom:2px"><span style="color:#555">STATUS</span> <span style="color:#ff0">${nd.status||'?'}</span></div>` +
    `<div style="margin-bottom:2px"><span style="color:#555">MAILBOX</span> <span style="color:#0ff">${nd.mailbox_len||0}</span></div>` +
    ordInfo +
    `<div style="color:#888;font-size:10px;letter-spacing:2px;margin:6px 0 4px">STATE</div>` +
    stateRows;
}

// ── Timeline & exec-order ─────────────────────────────────────────────────────
async function refreshLastTickOrder() {
  try {
    const res   = await fetch('/last-tick-order');
    const entry = await res.json();
    lastTickOrder.clear();
    if (entry?.cells) {
      for (const c of entry.cells) lastTickOrder.set(c.cell_id, c.order);
    }
  } catch(e) { /* ignore */ }
}

let timelineData = [];
async function refreshTimeline() {
  try {
    const res = await fetch('/timeline');
    timelineData = await res.json();
    renderTimelineStrip();
  } catch(e) { /* ignore */ }
}

function renderTimelineStrip() {
  const strip = document.getElementById('timeline-strip');
  if (!strip) return;
  const MAX_CHIPS = 30;
  const total     = timelineData.length;
  const visible   = timelineData.slice(-MAX_CHIPS);
  const overflow  = total - visible.length;
  let html = '';
  if (overflow > 0) html += `<span style="font-size:10px;color:#888;flex-shrink:0">+${overflow} older</span>`;
  for (const entry of visible) {
    const ep = String(entry.epoch).padStart(3,'0');
    html +=
      `<span class="epoch-chip" data-epoch="${entry.epoch}"` +
      ` onmouseenter="showEpochTooltip(event,${entry.epoch})"` +
      ` onmouseleave="hideEpochTooltip()"` +
      ` onclick="highlightEpoch(${entry.epoch})">ep:${ep}</span>`;
  }
  strip.innerHTML = html;
  strip.scrollLeft = strip.scrollWidth;
}

// ── Epoch chip tooltip ────────────────────────────────────────────────────────
window.showEpochTooltip = function(ev, epoch) {
  const entry = timelineData.find(e => e.epoch === epoch);
  if (!entry) return;
  const tooltip = document.getElementById('tooltip-chip');
  const rows = entry.cells.slice(0, 12).map(c => {
    const n    = nodes.get(c.cell_id);
    const name = n ? (n.name||n.label) : (c.cell_short || c.cell_id.slice(0,8));
    return `<div class="tooltip-row">${c.order}. ${name} — ${c.status||'?'}</div>`;
  }).join('');
  tooltip.innerHTML = `<div style="color:#0ff;margin-bottom:4px">ep:${String(epoch).padStart(3,'0')}</div>${rows}`;
  tooltip.style.display = 'block';
  tooltip.style.left = (ev.clientX + 12)+'px';
  tooltip.style.top  = (ev.clientY - 70)+'px';
};
window.hideEpochTooltip = function() {
  const t = document.getElementById('tooltip-chip');
  if (t) t.style.display = 'none';
};

window.highlightEpoch = function(epoch) {
  const entry = timelineData.find(e => e.epoch === epoch);
  if (!entry) return;
  const cellIds = new Set(entry.cells.map(c => c.cell_id));
  for (const [id, n] of nodes) { if (cellIds.has(id)) n.tickAnim = 1.0; }
  for (const chip of document.querySelectorAll('.epoch-chip')) {
    if (parseInt(chip.dataset.epoch) === epoch) {
      chip.classList.add('pulse');
      setTimeout(() => chip.classList.remove('pulse'), 800);
    }
  }
};

setInterval(refreshTimeline, 2000);
refreshTimeline();

animate();
</script>
</body>
</html>"##;
