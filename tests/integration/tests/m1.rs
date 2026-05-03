//! M1 integration tests — single-cell execution end-to-end.
//!
//! Each test:
//!   - creates a fresh in-memory AppState (no shared state between tests)
//!   - drives the axum Router directly via `tower::ServiceExt::oneshot`
//!   - asserts exactly one observable behaviour
//!
//! Happy path covers the full register → create → invoke pipeline.
//! Failure paths cover 404 for unknown cell/module and 400 for empty bytes.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use azulejos_core::{CreateCellRequest, ModuleId, NodeRole, Policy};
use control_plane::{router, state::AppState};
use graph::store::InMemoryGraphStore;
use http_body_util::BodyExt;
use messaging::mailbox::InProcessMessaging;
use audit::sqlite::SqliteAuditLog;
use runtime::{engine::WasmtimeEngine, module_store::InMemoryModuleStore};
use state_store::{InMemoryCellRegistry, InMemoryStateStore};
use std::sync::Arc;
use tower::ServiceExt;

// ── WASM test fixture ─────────────────────────────────────────────────────────

/// The exact JSON our test WASM module always emits.
///
/// Byte length = 77. Must match the `i64.const` in `test_wasm_bytes()`.
#[allow(dead_code)]
const WASM_OUTPUT_JSON: &str =
    r#"{"ops":[{"op":"set","key":"result","value":"ok"}],"logs":["hello from wasm"]}"#;

/// Compile a minimal WAT module that implements the Azulejos WASM ABI:
///   - exports `memory`
///   - exports `alloc(i32) -> i32` — returns page-1 start (65536); host writes input there
///   - exports `run(i32, i32) -> i64` — ignores input; returns pre-baked JSON at address 0
///
/// The `data` section pre-loads `WASM_OUTPUT_JSON` (77 bytes) at address 0.
/// `run` returns packed `(out_ptr=0 << 32) | 77`, so the host reads 77 bytes from
/// address 0 and deserialises them as `WasmOutput`.
fn test_wasm_bytes() -> Vec<u8> {
    // Byte count: 77. Verified with: python3 -c 'print(len(WASM_OUTPUT_JSON))'
    let wat = r#"(module
  (memory (export "memory") 2)
  (data (i32.const 0) "{\"ops\":[{\"op\":\"set\",\"key\":\"result\",\"value\":\"ok\"}],\"logs\":[\"hello from wasm\"]}")
  (func (export "alloc") (param i32) (result i32)
    ;; Allocate to the start of the second memory page.
    ;; The host writes WasmInput JSON here; run ignores it.
    i32.const 65536
  )
  (func (export "run") (param i32) (param i32) (result i64)
    ;; Packed return: (out_ptr=0 << 32) | out_len=77
    ;; Output is the data at address 0 (WASM_OUTPUT_JSON, 77 bytes).
    i64.const 77
  )
)"#;
    wat::parse_str(wat).expect("WAT fixture must compile to valid WASM")
}

// ── App factory ───────────────────────────────────────────────────────────────

/// Construct a fresh axum Router backed entirely by in-memory stores.
/// Every call returns an independent instance — tests never share state.
/// An in-memory SQLite connection is used solely for the audit log.
fn make_app() -> axum::Router {
    let audit_conn = rusqlite::Connection::open_in_memory()
        .expect("in-memory SQLite for audit must open");
    audit::schema::apply_schema(&audit_conn)
        .expect("audit schema must apply");
    let audit_conn = Arc::new(std::sync::Mutex::new(audit_conn));

    let state = Arc::new(AppState {
        runtime:       Arc::new(WasmtimeEngine::new().unwrap()),
        state_store:   Arc::new(InMemoryStateStore::new()),
        module_store:  Arc::new(InMemoryModuleStore::new()),
        cell_registry: Arc::new(InMemoryCellRegistry::new()),
        graph:         Arc::new(InMemoryGraphStore),
        messaging:     Arc::new(InProcessMessaging::new()),
        audit:         Arc::new(SqliteAuditLog::new(audit_conn)),
        policy_engine: Arc::new(policy::engine::DefaultPolicyEngine),
        epoch:         Arc::new(std::sync::atomic::AtomicU64::new(0)),
        tick_lock:      Arc::new(tokio::sync::Mutex::new(())),
        snapshot_store: Arc::new(control_plane::snapshot_store::InMemorySnapshotStore::new()),
        tick_history:    Arc::new(tokio::sync::Mutex::new(control_plane::tick_history::TickHistory::new())),
        scenario_store:  Arc::new(control_plane::scenario_store::InMemoryScenarioStore::new()),
        invariant_store: Arc::new(control_plane::invariant_store::InMemoryInvariantStore::new()),
    });
    router::build(state)
}

// ── Request helpers ───────────────────────────────────────────────────────────

async fn collect_json(body: Body) -> serde_json::Value {
    let bytes = body.collect().await.expect("response body collect").to_bytes();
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
    let body = collect_json(resp.into_body()).await;
    (status, body)
}

async fn post_cell(app: &axum::Router, module_id: &str) -> (StatusCode, serde_json::Value) {
    let req = CreateCellRequest {
        module_id: ModuleId(module_id.to_string()),
        policy:    Policy::default_worker().unwrap(),
        role:      NodeRole::Worker,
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
    let body = collect_json(resp.into_body()).await;
    (status, body)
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
    let body = collect_json(resp.into_body()).await;
    (status, body)
}

/// Shared setup for invoke tests: register test module + create one cell.
/// Returns (module_id_hex, cell_uuid_str).
async fn register_and_create(app: &axum::Router) -> (String, String) {
    let (s, b) = post_module(app, test_wasm_bytes()).await;
    assert_eq!(s, StatusCode::CREATED, "module registration failed: {b}");
    let module_id = b["module_id"].as_str().unwrap().to_string();

    let (s, b) = post_cell(app, &module_id).await;
    assert_eq!(s, StatusCode::CREATED, "cell creation failed: {b}");
    let cell_id = b["cell_id"].as_str().unwrap().to_string();

    (module_id, cell_id)
}

// ── Happy-path tests ──────────────────────────────────────────────────────────

/// POST /modules with valid WASM bytes returns 201 and a module_id string.
#[tokio::test]
async fn test_register_module_returns_module_id() {
    let app = make_app();
    let (status, body) = post_module(&app, test_wasm_bytes()).await;
    assert_eq!(status, StatusCode::CREATED);
    assert!(body["module_id"].is_string(), "expected module_id field, got: {body}");
}

/// POST /cells with a registered module returns 201 and a cell_id string.
#[tokio::test]
async fn test_create_cell_returns_cell_id() {
    let app = make_app();
    let (_, register_body) = post_module(&app, test_wasm_bytes()).await;
    let module_id = register_body["module_id"].as_str().unwrap();

    let (status, body) = post_cell(&app, module_id).await;
    assert_eq!(status, StatusCode::CREATED);
    assert!(body["cell_id"].is_string(), "expected cell_id field, got: {body}");
}

/// Full pipeline: register → create → invoke → transition status is Ok.
#[tokio::test]
async fn test_invoke_cell_transition_status_is_ok() {
    let app = make_app();
    let (_, cell_id) = register_and_create(&app).await;

    let (status, body) = post_invoke(&app, &cell_id).await;
    assert_eq!(status, StatusCode::OK, "invoke returned HTTP error: {body}");
    assert_eq!(body["transition"]["status"], "Ok", "expected TransitionStatus::Ok, got: {body}");
}

/// Full pipeline: invoke produces a Set patch op with key=result, value=ok.
#[tokio::test]
async fn test_invoke_cell_patch_has_expected_set_op() {
    let app = make_app();
    let (_, cell_id) = register_and_create(&app).await;
    let (_, body) = post_invoke(&app, &cell_id).await;

    let op = &body["transition"]["state_patch"]["ops"][0];
    assert_eq!(op["op"],    "set",    "expected patch op 'set', got: {op}");
    assert_eq!(op["key"],   "result", "expected patch key 'result', got: {op}");
    assert_eq!(op["value"], "ok",     "expected patch value 'ok', got: {op}");
}

/// Full pipeline: invoke produces a log entry with the expected message.
#[tokio::test]
async fn test_invoke_cell_log_entry_contains_hello_from_wasm() {
    let app = make_app();
    let (_, cell_id) = register_and_create(&app).await;
    let (_, body) = post_invoke(&app, &cell_id).await;

    let first_log = &body["transition"]["logs"][0];
    assert_eq!(
        first_log["message"], "hello from wasm",
        "expected log message 'hello from wasm', got: {first_log}"
    );
}

// ── Failure-path tests ────────────────────────────────────────────────────────

/// POST /cells/:id/invoke with an unknown cell_id returns 404.
#[tokio::test]
async fn test_invoke_unknown_cell_returns_not_found() {
    let app = make_app();
    // A valid UUID format that cannot exist in a fresh registry.
    let (status, _) = post_invoke(&app, "00000000-0000-0000-0000-000000000001").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// POST /modules with an empty body returns 400 Bad Request.
#[tokio::test]
async fn test_register_empty_bytes_returns_bad_request() {
    let app = make_app();
    let (status, _) = post_module(&app, vec![]).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// POST /cells with a module_id that has never been registered returns 404.
#[tokio::test]
async fn test_create_cell_with_unregistered_module_returns_not_found() {
    let app = make_app();
    let (status, _) = post_cell(&app, "deadbeef00000000000000000000000000000000000000000000000000000000").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
