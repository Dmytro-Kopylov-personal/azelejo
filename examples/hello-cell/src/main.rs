//! hello-cell — simplest possible Azulejos cell demo.
//!
//! Spins up the full in-process stack, registers a WASM module that sets
//! `state["greeting"] = "hello from wasm"`, creates a cell, invokes it once,
//! and prints the resulting transition receipt.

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
use state_store::{SqliteCellRegistry, SqliteStateStore};
use tower::ServiceExt;

// ── WASM module ───────────────────────────────────────────────────────────────
//
// This cell sets state["greeting"] = "hello from wasm" and emits a log line.

fn hello_wasm() -> Vec<u8> {
    // Use the same proven WAT pattern as the integration tests.
    // The output JSON is at offset 0; alloc returns page-1 start (65536) as input buffer.
    // run() returns packed i64: (out_ptr << 32) | out_len — ptr=0, so just out_len.
    let output = r#"{"ops":[{"op":"set","key":"greeting","value":"hello from wasm"}],"logs":["cell says hello"]}"#;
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
    wat::parse_str(&wat).expect("hello WAT must compile")
}

// ── Stack factory ─────────────────────────────────────────────────────────────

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

async fn post_bytes(
    app: &axum::Router,
    uri: &str,
    content_type: &str,
    body: Vec<u8>,
) -> (StatusCode, serde_json::Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .header("content-type", content_type)
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    (status, json_body(resp.into_body()).await)
}

async fn post_json(
    app: &axum::Router,
    uri: &str,
    body: &serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    post_bytes(
        app,
        uri,
        "application/json",
        serde_json::to_vec(body).unwrap(),
    )
    .await
}

// ── Main ──────────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt().with_target(false).init();

    println!("═══════════════════════════════════════");
    println!("  Azulejos hello-cell demo");
    println!("═══════════════════════════════════════\n");

    let app = build_app();

    // 1. Register the WASM module
    let wasm = hello_wasm();
    let (status, body) = post_bytes(&app, "/modules", "application/octet-stream", wasm).await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "module registration failed: {body}"
    );
    let module_id = body["module_id"].as_str().unwrap().to_string();
    println!("✓ Module registered: {module_id}");

    // 2. Create a cell
    let req = CreateCellRequest {
        module_id: ModuleId(module_id.clone()),
        policy: Policy::default_worker().expect("policy"),
        role: NodeRole::Worker,
        initial_state: None,
    };
    let (status, body) = post_json(&app, "/cells", &serde_json::to_value(&req).unwrap()).await;
    assert_eq!(status, StatusCode::CREATED, "cell creation failed: {body}");
    let cell_id = body["cell_id"].as_str().unwrap().to_string();
    println!("✓ Cell created:   {cell_id}");

    // 3. Invoke the cell — payload must be base64-encoded
    let payload_bytes = serde_json::to_vec(&serde_json::json!({"trigger": "run"})).unwrap();
    let payload_b64 = base64::engine::general_purpose::STANDARD.encode(&payload_bytes);
    let invoke_body = serde_json::json!({ "payload": payload_b64 });
    let (status, body) = post_json(&app, &format!("/cells/{cell_id}/invoke"), &invoke_body).await;
    assert_eq!(status, StatusCode::OK, "invoke failed: {body}");

    // 4. Print results
    let transition = &body["transition"];
    let receipt = &body["receipt"];

    println!("\n── Transition ──────────────────────────");
    println!(
        "  transition_id : {}",
        transition["transition_id"].as_str().unwrap_or("?")
    );
    println!(
        "  status        : {}",
        serde_json::to_string(&transition["status"]).unwrap_or_default()
    );

    if let Some(ops) = transition["state_patch"]["ops"].as_array() {
        println!("  state ops     : {} patch op(s)", ops.len());
        for op in ops {
            let op_type = op["op"].as_str().unwrap_or("?");
            let key = op["key"].as_str().unwrap_or("?");
            println!("    {op_type}  {key} = {}", op["value"]);
        }
    }
    if let Some(logs) = transition["logs"].as_array() {
        for log in logs {
            let msg = log["message"].as_str().unwrap_or("");
            println!("  wasm log      : {msg}");
        }
    }

    println!("\n── Receipt ─────────────────────────────");
    println!(
        "  transition_id      : {}",
        receipt["transition_id"].as_str().unwrap_or("?")
    );
    println!(
        "  state_before_digest: {}",
        receipt["state_before_digest"].as_str().unwrap_or("?")
    );
    println!(
        "  state_after_digest : {}",
        receipt["state_after_digest"].as_str().unwrap_or("?")
    );
    println!(
        "  output_digest      : {}",
        receipt["output_digest"].as_str().unwrap_or("?")
    );

    println!("\n✓ hello-cell complete\n");
}
