//! M14 integration tests — Phase III: diff-run and invariant system.
//!
//! Tests cover: diff-run validation (404 / 400), diff-run happy path,
//! invariant CRUD, and invariant check pass/fail.
//! Each test uses an isolated `:memory:` SQLite database via `make_app()`.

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

// ── WASM fixture ──────────────────────────────────────────────────────────────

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

async fn post_diff_run(
    app: &axum::Router,
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/diff-run")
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

async fn post_invariant(
    app: &axum::Router,
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/invariants")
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

async fn post_lifecycle(
    app: &axum::Router,
    cell_id: &str,
    action: &str,
) -> (StatusCode, serde_json::Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/cells/{cell_id}/{action}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let json = collect_json(resp.into_body()).await;
    (status, json)
}

// ── Tests ─────────────────────────────────────────────────────────────────────

/// POST /diff-run with a random non-existent snapshot_id must return 404.
#[tokio::test]
async fn test_diff_run_invalid_snapshot() {
    let app = make_app();
    let fake_id = uuid::Uuid::new_v4().to_string();

    let (status, _) = post_diff_run(
        &app,
        serde_json::json!({
            "snapshot_id": fake_id,
            "steps": 1,
            "variant": { "scenario_ids": [], "policy_overrides": {} }
        }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "unknown snapshot_id must return 404"
    );
}

/// POST /diff-run with steps=0 must return 400.
#[tokio::test]
async fn test_diff_run_invalid_steps_zero() {
    let app = make_app();
    let meta = take_snapshot(&app).await;
    let snapshot_id = meta["id"].as_str().unwrap();

    let (status, _) = post_diff_run(
        &app,
        serde_json::json!({
            "snapshot_id": snapshot_id,
            "steps": 0,
            "variant": { "scenario_ids": [], "policy_overrides": {} }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::BAD_REQUEST, "steps=0 must return 400");
}

/// POST /diff-run with steps=21 (exceeds max 20) must return 400.
#[tokio::test]
async fn test_diff_run_invalid_steps_too_many() {
    let app = make_app();
    let meta = take_snapshot(&app).await;
    let snapshot_id = meta["id"].as_str().unwrap();

    let (status, _) = post_diff_run(
        &app,
        serde_json::json!({
            "snapshot_id": snapshot_id,
            "steps": 21,
            "variant": { "scenario_ids": [], "policy_overrides": {} }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::BAD_REQUEST, "steps=21 must return 400");
}

/// POST /diff-run with a valid snapshot, steps=1, empty variant returns 200 with correct structure.
#[tokio::test]
async fn test_diff_run_baseline_vs_baseline() {
    let app = make_app();
    // Use an empty graph so diff-run completes without needing WASM execution.
    let meta = take_snapshot(&app).await;
    let snapshot_id = meta["id"].as_str().unwrap();

    let (status, resp) = post_diff_run(
        &app,
        serde_json::json!({
            "snapshot_id": snapshot_id,
            "steps": 1,
            "variant": { "scenario_ids": [], "policy_overrides": {} }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "diff-run must return 200: {resp}");

    assert!(
        resp["baseline_epochs"].is_array(),
        "must have baseline_epochs"
    );
    assert!(
        resp["variant_epochs"].is_array(),
        "must have variant_epochs"
    );
    assert!(resp["epoch_diffs"].is_array(), "must have epoch_diffs");

    let diffs = resp["epoch_diffs"].as_array().unwrap();
    assert_eq!(diffs.len(), 1, "steps=1 must produce exactly 1 epoch_diff");

    let diff = &diffs[0];
    let cells_differing = diff["cells_differing"].as_array().unwrap();
    assert!(
        cells_differing.is_empty(),
        "baseline vs baseline must have no differing cells"
    );
}

/// POST /invariants with a CellNotTerminated invariant returns 201 and appears in GET /invariants.
#[tokio::test]
async fn test_register_invariant() {
    let app = make_app();
    let fake_cell_id = uuid::Uuid::new_v4().to_string();

    let (status, body) = post_invariant(
        &app,
        serde_json::json!({
            "name": "cell-alive",
            "kind": { "kind": "CellNotTerminated", "cell_id": fake_cell_id }
        }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::CREATED,
        "register invariant must return 201"
    );
    assert!(body["id"].is_string(), "response must contain an id field");

    // Verify it appears in the list.
    let list_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/invariants")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(list_resp.status(), StatusCode::OK);
    let list = collect_json(list_resp.into_body()).await;
    let arr = list.as_array().unwrap();
    assert_eq!(arr.len(), 1, "list must contain the registered invariant");
    assert_eq!(
        arr[0]["id"], body["id"],
        "listed id must match registered id"
    );
}

/// DELETE /invariants/:id removes the invariant; second DELETE returns 404.
#[tokio::test]
async fn test_delete_invariant() {
    let app = make_app();
    let fake_cell_id = uuid::Uuid::new_v4().to_string();

    let (_, body) = post_invariant(
        &app,
        serde_json::json!({
            "name": "to-delete",
            "kind": { "kind": "CellNotTerminated", "cell_id": fake_cell_id }
        }),
    )
    .await;
    let inv_id = body["id"].as_str().unwrap().to_string();

    // First DELETE must return 204.
    let del_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!("/invariants/{inv_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        del_resp.status(),
        StatusCode::NO_CONTENT,
        "first DELETE must return 204"
    );

    // Second DELETE must return 404.
    let del_resp2 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!("/invariants/{inv_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        del_resp2.status(),
        StatusCode::NOT_FOUND,
        "second DELETE must return 404"
    );
}

/// POST /invariants/:id/check on a live cell must return pass=true with empty violations.
#[tokio::test]
async fn test_invariant_cell_not_terminated_pass() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let cell_id = create_cell(&app, &module_id).await;

    let (_, inv_body) = post_invariant(
        &app,
        serde_json::json!({
            "name": "must-be-alive",
            "kind": { "kind": "CellNotTerminated", "cell_id": cell_id }
        }),
    )
    .await;
    let inv_id = inv_body["id"].as_str().unwrap().to_string();

    let check_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/invariants/{inv_id}/check"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(check_resp.status(), StatusCode::OK, "check must return 200");
    let result = collect_json(check_resp.into_body()).await;

    assert_eq!(
        result["pass"], true,
        "live cell must pass CellNotTerminated: {result}"
    );
    assert!(
        result["violations"].as_array().unwrap().is_empty(),
        "violations must be empty for a live cell"
    );
}

/// POST /invariants/:id/check on a terminated cell must return pass=false with at least 1 violation.
#[tokio::test]
async fn test_invariant_cell_not_terminated_fail() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let cell_id = create_cell(&app, &module_id).await;

    // Terminate the cell.
    let (term_status, _) = post_lifecycle(&app, &cell_id, "terminate").await;
    assert_eq!(term_status, StatusCode::OK, "terminate must succeed");

    let (_, inv_body) = post_invariant(
        &app,
        serde_json::json!({
            "name": "must-not-terminate",
            "kind": { "kind": "CellNotTerminated", "cell_id": cell_id }
        }),
    )
    .await;
    let inv_id = inv_body["id"].as_str().unwrap().to_string();

    let check_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/invariants/{inv_id}/check"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(check_resp.status(), StatusCode::OK, "check must return 200");
    let result = collect_json(check_resp.into_body()).await;

    assert_eq!(
        result["pass"], false,
        "terminated cell must fail CellNotTerminated: {result}"
    );
    assert!(
        !result["violations"].as_array().unwrap().is_empty(),
        "violations must be non-empty for a terminated cell"
    );
}
