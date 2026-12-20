//! ping-pong — two-cell messaging demo.
//!
//! Creates two cells (ping and pong) connected by a Bidirectional MessageChannel
//! edge on channel "ch-ping-pong".  The demo:
//!   1. Invokes the ping cell (it sets state["count"] = 1)
//!   2. POSTs a "ping" message from ping → pong
//!   3. Shows pong's mailbox (the queued ping message)
//!   4. POSTs a "pong" reply from pong → ping (bidirectional)
//!   5. Shows ping's mailbox (the queued pong message)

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

// ── WASM module ───────────────────────────────────────────────────────────────

fn counter_wasm() -> Vec<u8> {
    // Cell increments state["count"] by 1 each invocation.
    let output = r#"{"ops":[{"op":"increment","key":"count","delta":1}],"logs":["tick"]}"#;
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
    wat::parse_str(&wat).expect("counter WAT must compile")
}

// ── Stack ─────────────────────────────────────────────────────────────────────

fn build_app() -> axum::Router {
    let conn = rusqlite::Connection::open(":memory:").expect("SQLite must open");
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

// ── HTTP helpers ──────────────────────────────────────────────────────────────

async fn json_body(body: Body) -> serde_json::Value {
    let bytes = body.collect().await.expect("body").to_bytes();
    serde_json::from_slice(&bytes).expect("valid JSON")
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

async fn get_json(app: &axum::Router, uri: &str) -> (StatusCode, serde_json::Value) {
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
    let s = resp.status();
    (s, json_body(resp.into_body()).await)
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

async fn create_cell(app: &axum::Router, module_id: &str) -> String {
    let req = CreateCellRequest {
        module_id: ModuleId(module_id.to_string()),
        policy: Policy::default_worker().expect("policy"),
        role: NodeRole::Worker,
        initial_state: None,
    };
    let (s, b) = post_json(app, "/cells", &serde_json::to_value(&req).unwrap()).await;
    assert_eq!(s, StatusCode::CREATED, "cell create failed: {b}");
    b["cell_id"].as_str().unwrap().to_string()
}

async fn invoke_cell(app: &axum::Router, cell_id: &str) -> serde_json::Value {
    let payload_b64 = base64::engine::general_purpose::STANDARD
        .encode(serde_json::to_vec(&json!({"trigger":"run"})).unwrap());
    let (s, b) = post_json(
        app,
        &format!("/cells/{cell_id}/invoke"),
        &json!({"payload": payload_b64}),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "invoke failed: {b}");
    b
}

// ── Main ──────────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt().with_target(false).init();

    println!("═══════════════════════════════════════");
    println!("  Azulejos ping-pong demo");
    println!("═══════════════════════════════════════\n");

    let app = build_app();

    // 1. Register module and create two cells
    let module_id = register_module(&app, counter_wasm()).await;
    println!("✓ Module:    {module_id}");

    let ping_id = create_cell(&app, &module_id).await;
    let pong_id = create_cell(&app, &module_id).await;
    println!("✓ ping cell: {ping_id}");
    println!("✓ pong cell: {pong_id}");

    // 2. Wire a Bidirectional MessageChannel edge ping ↔ pong
    let edge_body = json!({
        "from": ping_id,
        "to": pong_id,
        "kind": {
            "type": "message_channel",
            "channels": ["ch-ping-pong"],
            "direction": "Bidirectional"
        }
    });
    let (s, b) = post_json(&app, "/graph/edges", &edge_body).await;
    assert_eq!(s, StatusCode::CREATED, "edge failed: {b}");
    let edge_id = b["edge_id"].as_str().unwrap_or("?");
    println!("✓ Edge:      {edge_id}  (Bidirectional, ch-ping-pong)\n");

    // 3. Invoke ping cell — increments its count
    let result = invoke_cell(&app, &ping_id).await;
    println!("── Invoke ping ─────────────────────────");
    println!(
        "  transition : {}",
        result["transition"]["transition_id"]
            .as_str()
            .unwrap_or("?")
    );
    println!(
        "  status     : {}",
        serde_json::to_string(&result["transition"]["status"]).unwrap_or_default()
    );

    // 4. Send ping → pong
    let msg_body = json!({"from": ping_id, "to": pong_id, "channel": "ch-ping-pong", "payload": {"type": "ping", "seq": 1}});
    let (s, b) = post_json(&app, "/messages", &msg_body).await;
    assert_eq!(s, StatusCode::CREATED, "ping send failed: {b}");
    let ping_msg_id = b["message_id"].as_str().unwrap_or("?").to_string();
    println!("\n── Message: ping → pong ────────────────");
    println!("  message_id : {ping_msg_id}");

    // 5. Show pong's mailbox
    let (s, mailbox) = get_json(&app, &format!("/cells/{pong_id}/mailbox")).await;
    assert_eq!(s, StatusCode::OK);
    let msgs = mailbox.as_array().unwrap();
    println!("\n── Pong mailbox ({} message(s)) ─────────", msgs.len());
    for msg in msgs {
        println!(
            "  from={} channel={} id={}",
            msg["from"].as_str().unwrap_or("?"),
            msg["channel_id"].as_str().unwrap_or("?"),
            msg["message_id"].as_str().unwrap_or("?"),
        );
    }

    // 6. Send pong reply → ping (bidirectional edge allows this)
    let reply_body = json!({"from": pong_id, "to": ping_id, "channel": "ch-ping-pong", "payload": {"type": "pong", "seq": 1}});
    let (s, b) = post_json(&app, "/messages", &reply_body).await;
    assert_eq!(s, StatusCode::CREATED, "pong reply failed: {b}");
    let pong_msg_id = b["message_id"].as_str().unwrap_or("?").to_string();
    println!("\n── Message: pong → ping (reply) ────────");
    println!("  message_id : {pong_msg_id}");

    // 7. Show ping's mailbox
    let (s, mailbox) = get_json(&app, &format!("/cells/{ping_id}/mailbox")).await;
    assert_eq!(s, StatusCode::OK);
    let msgs = mailbox.as_array().unwrap();
    println!("\n── Ping mailbox ({} message(s)) ─────────", msgs.len());
    for msg in msgs {
        println!(
            "  from={} channel={} id={}",
            msg["from"].as_str().unwrap_or("?"),
            msg["channel_id"].as_str().unwrap_or("?"),
            msg["message_id"].as_str().unwrap_or("?"),
        );
    }

    println!("\n✓ ping-pong complete\n");
}
