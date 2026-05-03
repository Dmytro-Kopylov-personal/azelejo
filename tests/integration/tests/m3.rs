//! M3 integration tests — audit records and receipts.
//!
//! Each test:
//!   - creates a fresh AppState (no shared state between tests)
//!   - drives the axum Router directly via `tower::ServiceExt::oneshot`
//!   - asserts exactly one observable behaviour
//!
//! The key property under test: every successful invocation produces an
//! audit record and a receipt with correct content-addressed digests.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use audit::memory::InMemoryAuditLog;
use azulejos_core::{CreateCellRequest, ModuleId, NodeRole, Policy};
use control_plane::{router, state::AppState};
use graph::store::InMemoryGraphStore;
use http_body_util::BodyExt;
use messaging::mailbox::InProcessMessaging;
use runtime::{engine::WasmtimeEngine, module_store::InMemoryModuleStore};
use state_store::{InMemoryCellRegistry, InMemoryStateStore};
use std::sync::Arc;
use tower::ServiceExt;

// ── WASM test fixtures ────────────────────────────────────────────────────────

/// Standard fixture: emits a Set op on key "result" and a log message.
/// Output JSON: {"ops":[{"op":"set","key":"result","value":"ok"}],"logs":["hello from wasm"]}
/// Byte length: 77.
fn standard_wasm_bytes() -> Vec<u8> {
    let wat = r#"(module
  (memory (export "memory") 2)
  (data (i32.const 0) "{\"ops\":[{\"op\":\"set\",\"key\":\"result\",\"value\":\"ok\"}],\"logs\":[\"hello from wasm\"]}")
  (func (export "alloc") (param i32) (result i32) i32.const 65536)
  (func (export "run") (param i32) (param i32) (result i64)
    i64.const 77
  )
)"#;
    wat::parse_str(wat).expect("standard WAT must compile")
}

/// Empty-patch fixture: emits no state ops and no logs.
/// Output JSON: {"ops":[],"logs":[]}
/// Byte length: 20.
fn empty_patch_wasm_bytes() -> Vec<u8> {
    let wat = r#"(module
  (memory (export "memory") 2)
  (data (i32.const 0) "{\"ops\":[],\"logs\":[]}")
  (func (export "alloc") (param i32) (result i32) i32.const 65536)
  (func (export "run") (param i32) (param i32) (result i64)
    i64.const 20
  )
)"#;
    wat::parse_str(wat).expect("empty-patch WAT must compile")
}

// ── App factories ─────────────────────────────────────────────────────────────

/// Returns a fresh app backed by in-memory stores with an InMemoryAuditLog.
/// Use when tests only need to inspect the HTTP response.
fn make_app() -> axum::Router {
    make_app_with_audit().0
}

/// Returns a fresh app AND the shared InMemoryAuditLog for direct inspection.
/// Use when test 7 needs to verify the stored receipt directly.
fn make_app_with_audit() -> (axum::Router, Arc<InMemoryAuditLog>) {
    let audit = Arc::new(InMemoryAuditLog::new());
    let state = Arc::new(AppState {
        runtime:       Arc::new(WasmtimeEngine::new().unwrap()),
        state_store:   Arc::new(InMemoryStateStore::new()),
        module_store:  Arc::new(InMemoryModuleStore::new()),
        cell_registry: Arc::new(InMemoryCellRegistry::new()),
        graph:         Arc::new(InMemoryGraphStore),
        messaging:     Arc::new(InProcessMessaging::new()),
        audit:         Arc::clone(&audit) as Arc<dyn audit::AuditLog>,
        policy_engine: Arc::new(policy::engine::DefaultPolicyEngine),
        epoch:         Arc::new(std::sync::atomic::AtomicU64::new(0)),
        tick_lock:      Arc::new(tokio::sync::Mutex::new(())),
        snapshot_store: Arc::new(control_plane::snapshot_store::InMemorySnapshotStore::new()),
        tick_history:    Arc::new(tokio::sync::Mutex::new(control_plane::tick_history::TickHistory::new())),
        scenario_store:  Arc::new(control_plane::scenario_store::InMemoryScenarioStore::new()),
        invariant_store: Arc::new(control_plane::invariant_store::InMemoryInvariantStore::new()),
    });
    (router::build(state), audit)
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
        module_id:     ModuleId(module_id.to_string()),
        policy:        Policy::default_worker().unwrap(),
        role:          NodeRole::Worker,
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

/// Register module + create cell with the given WASM bytes.
/// Returns `(module_id_hex, cell_uuid_str)`.
async fn register_and_create(app: &axum::Router, wasm: Vec<u8>) -> (String, String) {
    let (s, b) = post_module(app, wasm).await;
    assert_eq!(s, StatusCode::CREATED, "module registration failed: {b}");
    let module_id = b["module_id"].as_str().unwrap().to_string();

    let (s, b) = post_cell(app, &module_id).await;
    assert_eq!(s, StatusCode::CREATED, "cell creation failed: {b}");
    let cell_id = b["cell_id"].as_str().unwrap().to_string();

    (module_id, cell_id)
}

// ── M3 tests ──────────────────────────────────────────────────────────────────

/// Invoke response JSON has both a "transition" key and a "receipt" key.
#[tokio::test]
async fn test_invoke_response_contains_receipt() {
    let app = make_app();
    let (_, cell_id) = register_and_create(&app, standard_wasm_bytes()).await;
    let (status, body) = post_invoke(&app, &cell_id).await;

    assert_eq!(status, StatusCode::OK, "unexpected HTTP status: {body}");
    assert!(body["transition"].is_object(), "missing 'transition' key: {body}");
    assert!(body["receipt"].is_object(), "missing 'receipt' key: {body}");
}

/// The receipt's transition_id matches the transition_id in the transition.
#[tokio::test]
async fn test_receipt_transition_id_matches_transition() {
    let app = make_app();
    let (_, cell_id) = register_and_create(&app, standard_wasm_bytes()).await;
    let (_, body) = post_invoke(&app, &cell_id).await;

    let transition_id = body["transition"]["transition_id"].as_str().unwrap();
    let receipt_tid   = body["receipt"]["transition_id"].as_str().unwrap();
    assert_eq!(
        receipt_tid, transition_id,
        "receipt.transition_id must equal transition.transition_id"
    );
}

/// receipt.policy_digest is a non-empty hex string.
#[tokio::test]
async fn test_receipt_policy_digest_is_non_empty() {
    let app = make_app();
    let (_, cell_id) = register_and_create(&app, standard_wasm_bytes()).await;
    let (_, body) = post_invoke(&app, &cell_id).await;

    let digest = body["receipt"]["policy_digest"].as_str().unwrap_or("");
    assert!(!digest.is_empty(), "policy_digest must be non-empty");
    assert!(
        digest.chars().all(|c| c.is_ascii_hexdigit()),
        "policy_digest must be a hex string, got: {digest}"
    );
}

/// After a Set-op patch, state_before_digest differs from state_after_digest.
#[tokio::test]
async fn test_receipt_state_before_and_after_differ_after_patch() {
    let app = make_app();
    let (_, cell_id) = register_and_create(&app, standard_wasm_bytes()).await;
    let (_, body) = post_invoke(&app, &cell_id).await;

    let before = body["receipt"]["state_before_digest"].as_str().unwrap();
    let after  = body["receipt"]["state_after_digest"].as_str().unwrap();
    assert_ne!(
        before, after,
        "state must change when a Set op is applied: before={before} after={after}"
    );
}

/// When the patch is empty, state_before_digest equals state_after_digest.
#[tokio::test]
async fn test_receipt_state_before_equals_after_on_empty_patch() {
    let app = make_app();
    let (_, cell_id) = register_and_create(&app, empty_patch_wasm_bytes()).await;
    let (_, body) = post_invoke(&app, &cell_id).await;

    let before = body["receipt"]["state_before_digest"].as_str().unwrap();
    let after  = body["receipt"]["state_after_digest"].as_str().unwrap();
    assert_eq!(
        before, after,
        "state must not change when patch is empty: before={before} after={after}"
    );
}

/// Invoking the same cell twice with the same payload produces the same output_digest.
///
/// Same WASM module + same (empty) payload → same emitted patch → same digest.
/// This verifies that output_digest is deterministic.
#[tokio::test]
async fn test_receipt_output_digest_is_deterministic() {
    let app = make_app();
    let (_, cell_id) = register_and_create(&app, standard_wasm_bytes()).await;

    let (_, body1) = post_invoke(&app, &cell_id).await;
    let (_, body2) = post_invoke(&app, &cell_id).await;

    let digest1 = body1["receipt"]["output_digest"].as_str().unwrap();
    let digest2 = body2["receipt"]["output_digest"].as_str().unwrap();
    assert_eq!(
        digest1, digest2,
        "output_digest must be deterministic for identical inputs: {digest1} vs {digest2}"
    );
}

/// After a successful invoke, the audit log stores a receipt with fields
/// matching the HTTP response.
#[tokio::test]
async fn test_audit_record_stored_for_successful_invoke() {
    let (app, audit) = make_app_with_audit();
    let (_, cell_id) = register_and_create(&app, standard_wasm_bytes()).await;
    let (_, body) = post_invoke(&app, &cell_id).await;

    let response_tid = body["receipt"]["transition_id"].as_str().unwrap();
    let transition_uuid = uuid::Uuid::parse_str(response_tid)
        .expect("transition_id must be a valid UUID");
    let transition_id = azulejos_core::TransitionId(transition_uuid);

    let stored = audit
        .get_stored_sync(&transition_id)
        .expect("receipt must be stored in audit log after successful invoke");

    assert_eq!(
        stored.transition_id.0.to_string(),
        response_tid,
        "stored receipt transition_id must match response"
    );
}

/// A successful invocation reports receipt.status == "Ok".
#[tokio::test]
async fn test_receipt_status_is_ok_on_success() {
    let app = make_app();
    let (_, cell_id) = register_and_create(&app, standard_wasm_bytes()).await;
    let (_, body) = post_invoke(&app, &cell_id).await;

    assert_eq!(
        body["receipt"]["status"], "Ok",
        "receipt.status must be 'Ok' on successful invocation, got: {body}"
    );
}
