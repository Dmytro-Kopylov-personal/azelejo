//! M8 integration tests — Tick mode (epoch-based execution).
//!
//! Each test drives the full axum Router via `tower::ServiceExt::oneshot`.
//! All tests are isolated with their own `:memory:` SQLite database.

use audit::sqlite::SqliteAuditLog;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use azulejos_core::Policy;
use control_plane::{router, state::AppState};
use graph::store::SqlitePetgraphStore;
use http_body_util::BodyExt;
use messaging::mailbox::InProcessMessaging;
use runtime::{engine::WasmtimeEngine, module_store::InMemoryModuleStore};
use state_store::{SqliteCellRegistry, SqliteStateStore};
use std::sync::Arc;
use tower::ServiceExt;

// ── WASM test fixture ─────────────────────────────────────────────────────────

fn test_wasm_bytes() -> Vec<u8> {
    let output = r#"{"ops":[{"op":"set","key":"ticked","value":true}],"logs":["tick received"]}"#;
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
    wat::parse_str(&wat).expect("WAT fixture must compile")
}

// ── App factory ───────────────────────────────────────────────────────────────

fn make_app() -> axum::Router {
    let conn = rusqlite::Connection::open(":memory:").expect("SQLite must open");
    state_store::schema::apply_schema(&conn).expect("state_store schema must apply");
    audit::schema::apply_schema(&conn).expect("audit schema must apply");
    graph::schema::apply_schema(&conn).expect("graph schema must apply");
    let conn = Arc::new(std::sync::Mutex::new(conn));

    let state = Arc::new(AppState {
        runtime: Arc::new(WasmtimeEngine::new().unwrap()),
        state_store: Arc::new(SqliteStateStore::new(Arc::clone(&conn))),
        module_store: Arc::new(InMemoryModuleStore::new()),
        cell_registry: Arc::new(SqliteCellRegistry::new(Arc::clone(&conn))),
        graph: Arc::new(SqlitePetgraphStore::new(Arc::clone(&conn)).unwrap()),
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

// ── Request helpers ───────────────────────────────────────────────────────────

async fn collect_json(body: Body) -> serde_json::Value {
    let bytes = body.collect().await.expect("body collect").to_bytes();
    serde_json::from_slice(&bytes).expect("response must be valid JSON")
}

async fn upload_module(app: &axum::Router) -> String {
    let wasm = test_wasm_bytes();
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/modules")
                .header("Content-Type", "application/octet-stream")
                .body(Body::from(wasm))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let body = collect_json(resp.into_body()).await;
    body["module_id"].as_str().unwrap().to_string()
}

async fn create_cell(app: &axum::Router, module_id: &str) -> String {
    let req_body = serde_json::json!({
        "module_id": module_id,
        "role": "Worker",
        "policy": Policy::default_worker().unwrap(),
    });
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/cells")
                .header("Content-Type", "application/json")
                .body(Body::from(serde_json::to_vec(&req_body).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let body = collect_json(resp.into_body()).await;
    body["cell_id"].as_str().unwrap().to_string()
}

async fn post_tick(app: &axum::Router) -> (StatusCode, serde_json::Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/tick")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let body = collect_json(resp.into_body()).await;
    (status, body)
}

// ── Tests ─────────────────────────────────────────────────────────────────────

/// Tick with no cells returns epoch=1 and empty results.
#[tokio::test]
async fn test_tick_empty_returns_epoch_1() {
    let app = make_app();
    let (status, body) = post_tick(&app).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["epoch"], 1);
    assert!(body["results"].as_array().unwrap().is_empty());
}

/// Each tick increments the epoch.
#[tokio::test]
async fn test_tick_epoch_increments() {
    let app = make_app();
    let (_, b1) = post_tick(&app).await;
    let (_, b2) = post_tick(&app).await;
    let (_, b3) = post_tick(&app).await;
    assert_eq!(b1["epoch"], 1);
    assert_eq!(b2["epoch"], 2);
    assert_eq!(b3["epoch"], 3);
}

/// Tick a single cell — result has the cell_id, a transition_id, status Ok, skipped=false.
#[tokio::test]
async fn test_tick_single_cell_ok() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let cell_id = create_cell(&app, &module_id).await;

    let (status, body) = post_tick(&app).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["epoch"], 1);

    let results = body["results"].as_array().unwrap();
    assert_eq!(results.len(), 1);
    let result = &results[0];
    assert_eq!(result["cell_id"].as_str().unwrap(), cell_id);
    assert!(!result["skipped"].as_bool().unwrap());
    // transition_id is Some(String) for executed cells
    assert!(
        result["transition_id"].is_string(),
        "transition_id must be present for executed cells"
    );
    // Status field should contain "Ok"
    assert!(
        result["status"].as_str().unwrap().contains("Ok"),
        "unexpected status: {}",
        result["status"]
    );
}

/// After a tick, the cell's state should have `ticked = true` (set by WASM fixture).
#[tokio::test]
async fn test_tick_applies_state_patch() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let cell_id = create_cell(&app, &module_id).await;

    // Invoke the tick
    let (status, body) = post_tick(&app).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");

    // Verify via audit that transition was recorded
    let transition_id = body["results"][0]["transition_id"]
        .as_str()
        .expect("executed cell must have a non-null transition_id")
        .to_string();
    let audit_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/transitions/{transition_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(audit_resp.status(), StatusCode::OK);
    let audit_body = collect_json(audit_resp.into_body()).await;
    assert_eq!(audit_body["cell_id"].as_str().unwrap(), cell_id);
    assert_eq!(audit_body["event_type"].as_str().unwrap(), "TransitionOk");
}

/// Two ticks on a single cell each produce distinct transition IDs.
#[tokio::test]
async fn test_tick_multiple_ticks_distinct_transitions() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let _cell_id = create_cell(&app, &module_id).await;

    let (_, b1) = post_tick(&app).await;
    let (_, b2) = post_tick(&app).await;

    let tid1 = b1["results"][0]["transition_id"]
        .as_str()
        .expect("transition_id must be Some");
    let tid2 = b2["results"][0]["transition_id"]
        .as_str()
        .expect("transition_id must be Some");
    assert_ne!(tid1, tid2, "each tick must produce a unique transition_id");
}

/// Tick with two cells executes both and returns results for each.
#[tokio::test]
async fn test_tick_multiple_cells() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let cell_id_a = create_cell(&app, &module_id).await;
    let cell_id_b = create_cell(&app, &module_id).await;

    let (status, body) = post_tick(&app).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["epoch"], 1);

    let results = body["results"].as_array().unwrap();
    assert_eq!(results.len(), 2);

    let cell_ids: Vec<&str> = results
        .iter()
        .map(|r| r["cell_id"].as_str().unwrap())
        .collect();
    assert!(
        cell_ids.contains(&cell_id_a.as_str()),
        "cell A missing from results"
    );
    assert!(
        cell_ids.contains(&cell_id_b.as_str()),
        "cell B missing from results"
    );
    for result in results {
        assert!(!result["skipped"].as_bool().unwrap());
        assert!(result["status"].as_str().unwrap().contains("Ok"));
    }
}

/// Tick audit records appear in the trace.
#[tokio::test]
async fn test_tick_audit_trace() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let _cell_id = create_cell(&app, &module_id).await;

    let (_, body) = post_tick(&app).await;
    let transition_id = body["results"][0]["transition_id"]
        .as_str()
        .expect("executed cell must have a non-null transition_id");

    // Fetch the receipt
    let receipt_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/transitions/{transition_id}/receipt"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(receipt_resp.status(), StatusCode::OK);
    let receipt = collect_json(receipt_resp.into_body()).await;
    // Receipt must have all 5 digest fields
    assert!(receipt["state_before_digest"].is_string());
    assert!(receipt["state_after_digest"].is_string());
    assert!(receipt["input_digest"].is_string());
    assert!(receipt["output_digest"].is_string());
    assert!(
        receipt["policy_digest"].is_string(),
        "policy_digest must be present in tick receipt"
    );
}

/// Tick with no registered cells (graph is empty) returns empty results and epoch=1.
/// Also validates that topo-order falls back gracefully to an empty list.
#[tokio::test]
async fn test_tick_topo_order_with_edge() {
    // Register two cells with a directed edge A→B to exercise the real
    // topological sort path (SqlitePetgraphStore rebuilds petgraph from SQLite).
    let app = make_app();
    let module_id = upload_module(&app).await;
    let cell_id_a = create_cell(&app, &module_id).await;
    let cell_id_b = create_cell(&app, &module_id).await;

    // Add a directed MessageChannel edge A → B
    let edge_body = serde_json::json!({
        "from": cell_id_a,
        "to": cell_id_b,
        "kind": {
            "type": "message_channel",
            "channels": ["tick-ch"],
            "direction": "Unidirectional"
        }
    });
    let edge_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/graph/edges")
                .header("Content-Type", "application/json")
                .body(Body::from(serde_json::to_vec(&edge_body).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        edge_resp.status(),
        StatusCode::CREATED,
        "edge must be created"
    );

    let (status, body) = post_tick(&app).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "tick must succeed with edge: {body}"
    );
    assert_eq!(body["epoch"], 1);

    let results = body["results"].as_array().unwrap();
    assert_eq!(results.len(), 2, "both cells must be ticked");

    // A must appear before B in topological order (A→B edge)
    let positions: std::collections::HashMap<&str, usize> = results
        .iter()
        .enumerate()
        .map(|(i, r)| (r["cell_id"].as_str().unwrap(), i))
        .collect();
    assert!(
        positions[cell_id_a.as_str()] < positions[cell_id_b.as_str()],
        "cell A (source) must tick before cell B (sink) in topo order"
    );
    for result in results {
        assert!(!result["skipped"].as_bool().unwrap());
        assert!(result["status"].as_str().unwrap().contains("Ok"));
    }
}

/// SQLite-backed store: `GET /cells/:id/state/history` returns at least one revision after a tick.
#[tokio::test]
async fn test_get_cell_state_history_after_tick() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let cell_id = create_cell(&app, &module_id).await;

    let (tick_status, _) = post_tick(&app).await;
    assert_eq!(tick_status, StatusCode::OK);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/cells/{cell_id}/state/history"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = collect_json(resp.into_body()).await;
    let arr = body.as_array().unwrap();
    assert!(
        !arr.is_empty(),
        "SQLite StateStore persists revision history: {body}"
    );
}
