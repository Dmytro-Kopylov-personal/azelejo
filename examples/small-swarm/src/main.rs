//! small-swarm — three-cell graph demo.
//!
//! Topology:
//!
//!   coordinator ──[ch-dispatch]──▶ worker-a
//!   coordinator ──[ch-dispatch]──▶ worker-b
//!   worker-a    ──[ch-report]──▶  coordinator
//!   worker-b    ──[ch-report]──▶  coordinator
//!
//! The demo:
//!   1. Creates the three cells and wires the edges
//!   2. Invokes coordinator and both workers
//!   3. Dispatches work messages from coordinator → each worker
//!   4. Workers send reports back to coordinator
//!   5. Prints coordinator's mailbox (two report messages)
//!   6. Prints the full edge topology from GET /graph/edges

use std::sync::Arc;

use audit::sqlite::SqliteAuditLog;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use azulejos_core::{CreateCellRequest, ModuleId, NodeRole, Policy};
use base64::Engine as _;
use control_plane::{router, state::AppState};
use graph::store::SqlitePetgraphStore;
use http_body_util::BodyExt;
use messaging::mailbox::InProcessMessaging;
use runtime::{engine::WasmtimeEngine, module_store::InMemoryModuleStore};
use serde_json::json;
use state_store::{SqliteCellRegistry, SqliteStateStore};
use tower::ServiceExt;

fn worker_wasm() -> Vec<u8> {
    let output = r#"{"ops":[{"op":"set","key":"status","value":"ready"}],"logs":["worker ready"]}"#;
    let len = output.len();
    let escaped = output.replace('\\', "\\\\").replace('"', "\\\"");
    let wat = format!(
        r#"(module
  (memory (export "memory") 2)
  (data (i32.const 0) "{escaped}")
  (func (export "alloc") (param i32) (result i32) i32.const 65536)
  (func (export "run") (param i32) (param i32) (result i64) i64.const {len})
)"#
    );
    wat::parse_str(&wat).expect("worker WAT must compile")
}

fn build_app() -> axum::Router {
    let conn = rusqlite::Connection::open(":memory:").expect("SQLite");
    state_store::schema::apply_schema(&conn).expect("state schema");
    audit::schema::apply_schema(&conn).expect("audit schema");
    graph::schema::apply_schema(&conn).expect("graph schema");
    let conn = Arc::new(std::sync::Mutex::new(conn));
    let state = Arc::new(AppState {
        runtime: Arc::new(WasmtimeEngine::new().expect("wasmtime")),
        state_store: Arc::new(SqliteStateStore::new(Arc::clone(&conn))),
        module_store: Arc::new(InMemoryModuleStore::new()),
        cell_registry: Arc::new(SqliteCellRegistry::new(Arc::clone(&conn))),
        graph: Arc::new(SqlitePetgraphStore::new(Arc::clone(&conn)).expect("graph")),
        messaging: Arc::new(InProcessMessaging::new()),
        audit: Arc::new(SqliteAuditLog::new(Arc::clone(&conn))),
        policy_engine: Arc::new(policy::engine::DefaultPolicyEngine),
        epoch: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        tick_lock: Arc::new(tokio::sync::Mutex::new(())),
        snapshot_store: Arc::new(control_plane::snapshot_store::InMemorySnapshotStore::new()),
        tick_history: control_plane::tick_history::new_memory_tick_history(),
        scenario_store: Arc::new(control_plane::scenario_store::InMemoryScenarioStore::new()),
        invariant_store: Arc::new(control_plane::invariant_store::InMemoryInvariantStore::new()),
    });
    router::build(state)
}

async fn json_body(body: Body) -> serde_json::Value {
    let bytes = body.collect().await.expect("body").to_bytes();
    serde_json::from_slice(&bytes).expect("JSON")
}

async fn post_json(
    app: &axum::Router,
    uri: &str,
    body: &serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(body).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    let s = resp.status();
    (s, json_body(resp.into_body()).await)
}

async fn get_json(app: &axum::Router, uri: &str) -> serde_json::Value {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(uri)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    json_body(resp.into_body()).await
}

async fn register_module(app: &axum::Router, wasm: Vec<u8>) -> String {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/modules")
                .header("content-type", "application/octet-stream")
                .body(Body::from(wasm))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    json_body(resp.into_body()).await["module_id"]
        .as_str()
        .unwrap()
        .to_string()
}

async fn create_cell(app: &axum::Router, module_id: &str, role: NodeRole) -> String {
    let req = CreateCellRequest {
        module_id: ModuleId(module_id.to_string()),
        policy: Policy::default_worker().expect("policy"),
        role,
        initial_state: None,
    };
    let (s, b) = post_json(app, "/cells", &serde_json::to_value(&req).unwrap()).await;
    assert_eq!(s, StatusCode::CREATED, "cell create: {b}");
    b["cell_id"].as_str().unwrap().to_string()
}

async fn invoke_cell(app: &axum::Router, cell_id: &str) {
    let payload_b64 = base64::engine::general_purpose::STANDARD
        .encode(serde_json::to_vec(&json!({"trigger":"run"})).unwrap());
    let (s, b) = post_json(
        app,
        &format!("/cells/{cell_id}/invoke"),
        &json!({"payload": payload_b64}),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "invoke {cell_id} failed: {b}");
}

async fn add_edge(
    app: &axum::Router,
    from: &str,
    to: &str,
    channels: &[&str],
    direction: &str,
) -> String {
    let (s, b) = post_json(
        app,
        "/graph/edges",
        &json!({
            "from": from, "to": to,
            "kind": { "type": "message_channel", "channels": channels, "direction": direction }
        }),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED, "edge failed: {b}");
    b["edge_id"].as_str().unwrap_or("?").to_string()
}

async fn send_message(
    app: &axum::Router,
    from: &str,
    to: &str,
    channel: &str,
    payload: serde_json::Value,
) -> String {
    let (s, b) = post_json(
        app,
        "/messages",
        &json!({"from": from, "to": to, "channel": channel, "payload": payload}),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED, "send msg failed: {b}");
    b["message_id"].as_str().unwrap_or("?").to_string()
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt().with_target(false).init();

    println!("═══════════════════════════════════════");
    println!("  Azulejos small-swarm demo");
    println!("  Topology: coordinator → worker-a, worker-b");
    println!("═══════════════════════════════════════\n");

    let app = build_app();

    // ── 1. Register module ────────────────────────────────────────────────────
    let module_id = register_module(&app, worker_wasm()).await;
    println!("✓ Module: {module_id}\n");

    // ── 2. Create cells ───────────────────────────────────────────────────────
    let coord_id = create_cell(&app, &module_id, NodeRole::Supervisor).await;
    let worker_a_id = create_cell(&app, &module_id, NodeRole::Worker).await;
    let worker_b_id = create_cell(&app, &module_id, NodeRole::Worker).await;

    println!("── Cells ───────────────────────────────");
    println!("  coordinator : {coord_id}");
    println!("  worker-a    : {worker_a_id}");
    println!("  worker-b    : {worker_b_id}\n");

    // ── 3. Wire edges ─────────────────────────────────────────────────────────
    // coord → workers (dispatch)
    let e1 = add_edge(
        &app,
        &coord_id,
        &worker_a_id,
        &["ch-dispatch"],
        "Unidirectional",
    )
    .await;
    let e2 = add_edge(
        &app,
        &coord_id,
        &worker_b_id,
        &["ch-dispatch"],
        "Unidirectional",
    )
    .await;
    // workers → coord (report)
    let e3 = add_edge(
        &app,
        &worker_a_id,
        &coord_id,
        &["ch-report"],
        "Unidirectional",
    )
    .await;
    let e4 = add_edge(
        &app,
        &worker_b_id,
        &coord_id,
        &["ch-report"],
        "Unidirectional",
    )
    .await;

    println!("── Edges ───────────────────────────────");
    println!("  coord→worker-a [ch-dispatch] : {e1}");
    println!("  coord→worker-b [ch-dispatch] : {e2}");
    println!("  worker-a→coord [ch-report]   : {e3}");
    println!("  worker-b→coord [ch-report]   : {e4}\n");

    // ── 4. Invoke all three cells ─────────────────────────────────────────────
    invoke_cell(&app, &coord_id).await;
    invoke_cell(&app, &worker_a_id).await;
    invoke_cell(&app, &worker_b_id).await;
    println!("✓ All three cells invoked (status: ready)\n");

    // ── 5. Coordinator dispatches work to both workers ────────────────────────
    let m1 = send_message(
        &app,
        &coord_id,
        &worker_a_id,
        "ch-dispatch",
        json!({"task": "process", "shard": 0}),
    )
    .await;
    let m2 = send_message(
        &app,
        &coord_id,
        &worker_b_id,
        "ch-dispatch",
        json!({"task": "process", "shard": 1}),
    )
    .await;
    println!("── Dispatched ──────────────────────────");
    println!("  coord→worker-a : {m1}");
    println!("  coord→worker-b : {m2}\n");

    // ── 6. Workers send reports back ──────────────────────────────────────────
    let r1 = send_message(
        &app,
        &worker_a_id,
        &coord_id,
        "ch-report",
        json!({"shard": 0, "result": "done"}),
    )
    .await;
    let r2 = send_message(
        &app,
        &worker_b_id,
        &coord_id,
        "ch-report",
        json!({"shard": 1, "result": "done"}),
    )
    .await;
    println!("── Reports ─────────────────────────────");
    println!("  worker-a→coord : {r1}");
    println!("  worker-b→coord : {r2}\n");

    // ── 7. Show coordinator mailbox ───────────────────────────────────────────
    let mailbox = get_json(&app, &format!("/cells/{coord_id}/mailbox")).await;
    let msgs = mailbox.as_array().unwrap();
    println!("── Coordinator mailbox ({} message(s)) ──", msgs.len());
    for msg in msgs {
        println!(
            "  from={}  channel={}  id={}",
            &msg["from"].as_str().unwrap_or("?")[..8],
            msg["channel_id"].as_str().unwrap_or("?"),
            msg["message_id"].as_str().unwrap_or("?"),
        );
    }

    // ── 8. Show full edge topology ────────────────────────────────────────────
    let edges = get_json(&app, "/graph/edges").await;
    let edge_arr = edges.as_array().unwrap();
    println!(
        "\n── Graph edges ({} total) ───────────────",
        edge_arr.len()
    );
    for e in edge_arr {
        println!(
            "  {} → {}  kind={}",
            &e["from"].as_str().unwrap_or("?")[..8],
            &e["to"].as_str().unwrap_or("?")[..8],
            e["kind"]["type"].as_str().unwrap_or("?"),
        );
    }

    println!("\n✓ small-swarm complete\n");
}
