//! M7 integration tests — Trust Metadata (AuditRecord chain, receipts, traces).
//!
//! Each test drives the full axum Router via `tower::ServiceExt::oneshot`.
//! All tests are isolated with their own `:memory:` SQLite database.

use audit::sqlite::SqliteAuditLog;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use azulejos_core::{CreateCellRequest, ModuleId, NodeRole, Policy};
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
    let wat = r#"(module
  (memory (export "memory") 2)
  (data (i32.const 0) "{\"ops\":[{\"op\":\"set\",\"key\":\"result\",\"value\":\"ok\"}],\"logs\":[\"hello from wasm\"]}")
  (func (export "alloc") (param i32) (result i32) i32.const 65536)
  (func (export "run") (param i32) (param i32) (result i64) i64.const 77)
)"#;
    wat::parse_str(wat).expect("WAT fixture must compile")
}

// ── App factory ───────────────────────────────────────────────────────────────

fn make_app_with_db(db_path: &str) -> axum::Router {
    let conn = rusqlite::Connection::open(db_path).expect("SQLite connection must open");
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

async fn post_module(app: &axum::Router, wasm: Vec<u8>) -> (StatusCode, serde_json::Value) {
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
    let status = resp.status();
    (status, collect_json(resp.into_body()).await)
}

async fn post_cell(app: &axum::Router, module_id: &str) -> (StatusCode, serde_json::Value) {
    let req = CreateCellRequest {
        module_id: ModuleId(module_id.to_string()),
        policy: Policy::default_worker().unwrap(),
        role: NodeRole::Worker,
        initial_state: None,
    };
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/cells")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&req).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    (status, collect_json(resp.into_body()).await)
}

async fn post_invoke(app: &axum::Router, cell_id: &str) -> (StatusCode, serde_json::Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/cells/{cell_id}/invoke"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    (status, collect_json(resp.into_body()).await)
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
    let status = resp.status();
    (status, collect_json(resp.into_body()).await)
}

// ── Setup helpers ─────────────────────────────────────────────────────────────

/// Register module + create cell. Returns `cell_id`.
async fn setup_cell(app: &axum::Router) -> String {
    let (s, b) = post_module(app, test_wasm_bytes()).await;
    assert_eq!(s, StatusCode::CREATED, "module registration failed: {b}");
    let module_id = b["module_id"].as_str().unwrap().to_string();

    let (s, b) = post_cell(app, &module_id).await;
    assert_eq!(s, StatusCode::CREATED, "cell creation failed: {b}");
    b["cell_id"].as_str().unwrap().to_string()
}

/// Setup cell and invoke once. Returns `(cell_id, transition_id, trace_id)`.
async fn setup_and_invoke(app: &axum::Router) -> (String, String, String) {
    let cell_id = setup_cell(app).await;
    let (s, b) = post_invoke(app, &cell_id).await;
    assert_eq!(s, StatusCode::OK, "invoke failed: {b}");
    let transition_id = b["transition"]["transition_id"]
        .as_str()
        .unwrap()
        .to_string();
    let trace_id = b["transition"]["trace_id"].as_str().unwrap().to_string();
    (cell_id, transition_id, trace_id)
}

// ── M7 tests ──────────────────────────────────────────────────────────────────

/// GET /transitions/:id returns 200 with AuditRecord fields after a successful invoke.
#[tokio::test]
async fn test_get_transition_after_invoke() {
    let app = make_app_with_db(":memory:");
    let (_cell_id, transition_id, _trace_id) = setup_and_invoke(&app).await;

    let (status, body) = get_json(&app, &format!("/transitions/{transition_id}")).await;

    assert_eq!(status, StatusCode::OK, "expected 200: {body}");
    assert_eq!(
        body["transition_id"].as_str().unwrap(),
        transition_id,
        "transition_id must match: {body}"
    );
    assert!(
        body["cell_id"].as_str().is_some(),
        "cell_id must be present: {body}"
    );
    assert_eq!(
        body["event_type"].as_str().unwrap(),
        "TransitionOk",
        "event_type must be TransitionOk: {body}"
    );
    assert!(
        body.get("prev_record_digest").is_some(),
        "prev_record_digest key must be present (may be null for genesis): {body}"
    );
}

/// GET /transitions/:id returns 404 with error body for unknown transition.
#[tokio::test]
async fn test_get_transition_not_found() {
    let app = make_app_with_db(":memory:");

    let (status, body) = get_json(&app, "/transitions/00000000-0000-0000-0000-000000000001").await;

    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "expected 404 for unknown transition"
    );
    assert!(
        body["error"].is_string(),
        "body must contain 'error' field: {body}"
    );
}

/// GET /transitions/:id returns 400 for a non-UUID path segment.
#[tokio::test]
async fn test_get_transition_invalid_uuid() {
    let app = make_app_with_db(":memory:");

    let (status, _body) = get_json(&app, "/transitions/not-a-uuid").await;

    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "expected 400 for invalid UUID"
    );
}

/// GET /transitions/:id/receipt returns 200 with all expected digest fields.
#[tokio::test]
async fn test_get_receipt_after_invoke() {
    let app = make_app_with_db(":memory:");
    let (_cell_id, transition_id, _trace_id) = setup_and_invoke(&app).await;

    let (status, body) = get_json(&app, &format!("/transitions/{transition_id}/receipt")).await;

    assert_eq!(status, StatusCode::OK, "expected 200: {body}");

    assert_eq!(
        body["transition_id"].as_str().unwrap(),
        transition_id,
        "transition_id must match: {body}"
    );

    for field in &[
        "state_before_digest",
        "state_after_digest",
        "output_digest",
        "policy_digest",
        "input_digest",
    ] {
        let val = body[field].as_str().unwrap_or_else(|| {
            panic!("field '{field}' must be a non-null string in receipt: {body}")
        });
        assert!(!val.is_empty(), "field '{field}' must be non-empty: {body}");
    }
}

/// GET /transitions/:id/receipt returns 404 with error body for unknown transition.
#[tokio::test]
async fn test_get_receipt_not_found() {
    let app = make_app_with_db(":memory:");

    let (status, body) = get_json(
        &app,
        "/transitions/00000000-0000-0000-0000-000000000002/receipt",
    )
    .await;

    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "expected 404 for unknown receipt"
    );
    assert!(
        body["error"].is_string(),
        "body must contain 'error' field: {body}"
    );
}

/// GET /traces/:trace_id returns 200 with at least one record after an invoke.
#[tokio::test]
async fn test_get_trace_after_invoke() {
    let app = make_app_with_db(":memory:");
    let (_cell_id, _transition_id, trace_id) = setup_and_invoke(&app).await;

    let (status, body) = get_json(&app, &format!("/traces/{trace_id}")).await;

    assert_eq!(status, StatusCode::OK, "expected 200: {body}");
    let arr = body.as_array().expect("response must be a JSON array");
    assert!(
        !arr.is_empty(),
        "trace must contain at least one record: {body}"
    );
    assert_eq!(
        arr[0]["trace_id"].as_str().unwrap(),
        trace_id,
        "first record trace_id must match query param: {body}"
    );
}

/// GET /traces/:trace_id returns 200 with an empty array for an unknown trace.
#[tokio::test]
async fn test_get_trace_empty_for_unknown_trace() {
    let app = make_app_with_db(":memory:");

    let (status, body) = get_json(&app, "/traces/00000000-0000-0000-0000-000000000003").await;

    assert_eq!(status, StatusCode::OK, "expected 200: {body}");
    let arr = body.as_array().expect("response must be a JSON array");
    assert_eq!(
        arr.len(),
        0,
        "unknown trace must return empty array: {body}"
    );
}

/// Second invoke's prev_record_digest equals ContentDigest::of_json(first_record).
/// This proves the Merkle chain actually links records by content hash.
#[tokio::test]
async fn test_merkle_chain_second_invoke_has_prev_digest() {
    let app = make_app_with_db(":memory:");
    let cell_id = setup_cell(&app).await;

    // First invoke — genesis record
    let (s, b1) = post_invoke(&app, &cell_id).await;
    assert_eq!(s, StatusCode::OK, "first invoke failed: {b1}");
    let first_tid = b1["transition"]["transition_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Second invoke — must reference the first
    let (s, b2) = post_invoke(&app, &cell_id).await;
    assert_eq!(s, StatusCode::OK, "second invoke failed: {b2}");
    let second_tid = b2["transition"]["transition_id"]
        .as_str()
        .unwrap()
        .to_string();

    // First record: genesis — prev_record_digest must be null
    let (status, first_record_json) = get_json(&app, &format!("/transitions/{first_tid}")).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "GET first transition failed: {first_record_json}"
    );
    assert!(
        first_record_json["prev_record_digest"].is_null(),
        "genesis record must have null prev_record_digest: {first_record_json}"
    );

    // Second record: must have a non-null, non-empty prev_record_digest
    let (status, second_record_json) = get_json(&app, &format!("/transitions/{second_tid}")).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "GET second transition failed: {second_record_json}"
    );
    let prev_digest_str = second_record_json["prev_record_digest"]
        .as_str()
        .expect("second record must have a non-null prev_record_digest string");
    assert!(
        !prev_digest_str.is_empty(),
        "prev_record_digest must be a non-empty hex string"
    );

    // C-3: verify the hash actually links — recompute ContentDigest::of_json(first_record)
    // and compare to what is stored in second.prev_record_digest.
    let first_record: audit::AuditRecord = serde_json::from_value(first_record_json.clone())
        .expect("first record must deserialize as AuditRecord");
    let expected_digest = azulejos_core::ids::ContentDigest::of_json(&first_record)
        .expect("ContentDigest::of_json must succeed");
    assert_eq!(
        prev_digest_str,
        expected_digest.0.as_str(),
        "second.prev_record_digest must equal hash(first_record): got {prev_digest_str}, expected {}",
        expected_digest.0
    );
}
