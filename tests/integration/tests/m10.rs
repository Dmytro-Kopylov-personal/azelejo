//! M10 integration tests — Replay system.
//!
//! Tests cover: basic replay, step validation (0 and >100), unknown snapshot
//! (404), multi-step replay, and full response-structure verification.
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

async fn take_snapshot(app: &axum::Router) -> serde_json::Value {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/snapshots")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        StatusCode::CREATED,
        "take_snapshot must return 201"
    );
    collect_json(resp.into_body()).await
}

/// `POST /replay` with a JSON body.
async fn post_replay(
    app: &axum::Router,
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/replay")
                .header("Content-Type", "application/json")
                .body(Body::from(serde_json::to_vec(&body).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let json = collect_json(resp.into_body()).await;
    (status, json)
}

// ── Tests ─────────────────────────────────────────────────────────────────────

/// Basic replay: take snapshot at epoch 0, tick once to epoch 1, replay from
/// snapshot with steps=1, verify `completed_steps==1` and
/// `final_epoch == snapshot_epoch + 1`.
#[tokio::test]
async fn test_replay_basic() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let _cell_id = create_cell(&app, &module_id).await;

    // Snapshot at epoch 0.
    let meta = take_snapshot(&app).await;
    let snapshot_id = meta["id"].as_str().unwrap().to_string();
    let snapshot_epoch = meta["epoch"].as_u64().unwrap();
    assert_eq!(snapshot_epoch, 0);

    // Advance to epoch 1.
    let (tick_status, _) = post_tick(&app).await;
    assert_eq!(tick_status, StatusCode::OK);

    // Replay from snapshot with 1 step.
    let (status, resp) = post_replay(
        &app,
        serde_json::json!({ "snapshot_id": snapshot_id, "steps": 1 }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "replay must return 200");
    assert_eq!(resp["completed_steps"].as_u64().unwrap(), 1);
    assert_eq!(
        resp["final_epoch"].as_u64().unwrap(),
        snapshot_epoch + 1,
        "final_epoch must be snapshot_epoch + 1"
    );
}

/// `POST /replay` with steps=0 must return 400 Bad Request.
#[tokio::test]
async fn test_replay_zero_steps_rejected() {
    let app = make_app();
    let meta = take_snapshot(&app).await;
    let snapshot_id = meta["id"].as_str().unwrap();

    let (status, _) = post_replay(
        &app,
        serde_json::json!({ "snapshot_id": snapshot_id, "steps": 0 }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "steps=0 must be rejected with 400"
    );
}

/// `POST /replay` with steps=101 (exceeds MAX_REPLAY_STEPS=100) must return 400.
#[tokio::test]
async fn test_replay_too_many_steps_rejected() {
    let app = make_app();
    let meta = take_snapshot(&app).await;
    let snapshot_id = meta["id"].as_str().unwrap();

    let (status, _) = post_replay(
        &app,
        serde_json::json!({ "snapshot_id": snapshot_id, "steps": 101 }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "steps=101 must be rejected with 400"
    );
}

/// `POST /replay` with a random UUID that doesn't match any snapshot returns 404.
#[tokio::test]
async fn test_replay_invalid_snapshot_id() {
    let app = make_app();
    let fake_id = uuid::Uuid::new_v4().to_string();

    let (status, _) = post_replay(
        &app,
        serde_json::json!({ "snapshot_id": fake_id, "steps": 1 }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "unknown snapshot_id must return 404"
    );
}

/// Replay with steps=3: take snapshot at epoch 0, replay 3 steps, verify
/// `completed_steps==3`, `final_epoch==3`, and `tick_results` has 3 entries.
#[tokio::test]
async fn test_replay_multiple_steps() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let _cell_id = create_cell(&app, &module_id).await;

    // Take snapshot at epoch 0.
    let meta = take_snapshot(&app).await;
    let snapshot_id = meta["id"].as_str().unwrap().to_string();
    assert_eq!(meta["epoch"].as_u64().unwrap(), 0);

    let (status, resp) = post_replay(
        &app,
        serde_json::json!({ "snapshot_id": snapshot_id, "steps": 3 }),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(resp["completed_steps"].as_u64().unwrap(), 3);
    assert_eq!(resp["final_epoch"].as_u64().unwrap(), 3);
    assert_eq!(
        resp["tick_results"].as_array().unwrap().len(),
        3,
        "tick_results must contain 3 entries"
    );
}

/// Verify the replay response includes all expected top-level fields.
#[tokio::test]
async fn test_replay_response_structure() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let _cell_id = create_cell(&app, &module_id).await;

    let meta = take_snapshot(&app).await;
    let snapshot_id = meta["id"].as_str().unwrap().to_string();

    let (status, resp) = post_replay(
        &app,
        serde_json::json!({ "snapshot_id": snapshot_id, "steps": 2 }),
    )
    .await;

    assert_eq!(status, StatusCode::OK);

    // All required fields must be present.
    assert!(
        resp["snapshot_id"].is_string(),
        "snapshot_id must be a string"
    );
    assert!(
        resp["started_at_epoch"].is_number(),
        "started_at_epoch must be a number"
    );
    assert!(
        resp["steps_requested"].is_number(),
        "steps_requested must be a number"
    );
    assert!(
        resp["completed_steps"].is_number(),
        "completed_steps must be a number"
    );
    assert!(
        resp["final_epoch"].is_number(),
        "final_epoch must be a number"
    );
    assert!(
        resp["tick_results"].is_array(),
        "tick_results must be an array"
    );

    // Values must be consistent.
    assert_eq!(resp["steps_requested"].as_u64().unwrap(), 2);
    assert_eq!(resp["completed_steps"].as_u64().unwrap(), 2);
    assert_eq!(
        resp["started_at_epoch"].as_u64().unwrap(),
        meta["epoch"].as_u64().unwrap()
    );
    assert_eq!(
        resp["snapshot_id"].as_str().unwrap(),
        snapshot_id,
        "snapshot_id in response must match requested snapshot_id"
    );
}
