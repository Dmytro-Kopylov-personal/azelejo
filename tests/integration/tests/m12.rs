//! M12 integration tests — Policy simulation.
//!
//! Tests cover: unknown cell 404, steps=0 / steps>10 validation, valid response
//! structure, restrictive variant diff, and same-policy no-diff.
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

// ── Helpers ───────────────────────────────────────────────────────────────────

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

/// Minimal valid `PolicySpec` JSON with `ReadWrite` state permissions.
fn default_policy_spec_json() -> serde_json::Value {
    serde_json::json!({
        "memory_limit_bytes": 67108864u64,
        "time_limit_ms": 5000u64,
        "fuel_limit": 1000000000u64,
        "mailbox_capacity": 256usize,
        "allowed_channels": [],
        "state_permissions": "ReadWrite",
        "allowed_effects": []
    })
}

/// POST /simulate and return (StatusCode, JSON body).
async fn post_simulate(
    app: &axum::Router,
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/simulate")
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

/// POST /simulate with a random UUID that doesn't exist must return 404.
#[tokio::test]
async fn test_simulate_invalid_cell_id() {
    let app = make_app();
    let fake_cell_id = uuid::Uuid::new_v4().to_string();

    let (status, _) = post_simulate(
        &app,
        serde_json::json!({
            "cell_id": fake_cell_id,
            "policy_variant": default_policy_spec_json(),
        }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "unknown cell_id must return 404"
    );
}

/// POST /simulate with steps=0 must return 400.
#[tokio::test]
async fn test_simulate_steps_zero_rejected() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let cell_id = create_cell(&app, &module_id).await;

    let (status, _) = post_simulate(
        &app,
        serde_json::json!({
            "cell_id": cell_id,
            "policy_variant": default_policy_spec_json(),
            "steps": 0,
        }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "steps=0 must be rejected with 400"
    );
}

/// POST /simulate with steps=11 (exceeds MAX_SIMULATE_STEPS=10) must return 400.
#[tokio::test]
async fn test_simulate_steps_too_many_rejected() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let cell_id = create_cell(&app, &module_id).await;

    let (status, _) = post_simulate(
        &app,
        serde_json::json!({
            "cell_id": cell_id,
            "policy_variant": default_policy_spec_json(),
            "steps": 11,
        }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "steps=11 must be rejected with 400"
    );
}

/// POST /simulate with a valid cell and same policy returns 200 with all expected fields.
#[tokio::test]
async fn test_simulate_returns_valid_response() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let cell_id = create_cell(&app, &module_id).await;

    let (status, resp) = post_simulate(
        &app,
        serde_json::json!({
            "cell_id": cell_id,
            "policy_variant": default_policy_spec_json(),
            "steps": 1,
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "simulate must return 200: {resp}");

    assert!(resp["cell_id"].is_string(), "cell_id must be a string");
    assert!(resp["steps"].is_number(), "steps must be a number");
    assert!(
        resp["baseline_status"].is_string(),
        "baseline_status must be a string"
    );
    assert!(
        resp["variant_status"].is_string(),
        "variant_status must be a string"
    );
    assert!(resp["diff"].is_object(), "diff must be an object");

    let diff = &resp["diff"];
    assert!(
        diff["dropped_in_variant"].is_array(),
        "dropped_in_variant must be an array"
    );
    assert!(
        diff["dropped_in_baseline"].is_array(),
        "dropped_in_baseline must be an array"
    );
    assert!(
        diff["status_differs"].is_boolean(),
        "status_differs must be a boolean"
    );

    // Same policy → no diff expected.
    assert_eq!(
        diff["dropped_in_variant"].as_array().unwrap().len(),
        0,
        "same policy: dropped_in_variant must be empty"
    );
    assert_eq!(
        diff["dropped_in_baseline"].as_array().unwrap().len(),
        0,
        "same policy: dropped_in_baseline must be empty"
    );
    assert!(
        !diff["status_differs"].as_bool().unwrap(),
        "same policy: status_differs must be false"
    );
}

/// Variant policy with state_permissions=None blocks writes that baseline allows;
/// diff must reflect the divergence.
#[tokio::test]
async fn test_simulate_restrictive_variant_shows_diff() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    // Cell created with default ReadWrite policy.
    let cell_id = create_cell(&app, &module_id).await;

    // Variant: read-only (None blocks all writes).
    let restrictive_spec = serde_json::json!({
        "memory_limit_bytes": 67108864u64,
        "time_limit_ms": 5000u64,
        "fuel_limit": 1000000000u64,
        "mailbox_capacity": 256usize,
        "allowed_channels": [],
        "state_permissions": "None",
        "allowed_effects": []
    });

    let (status, resp) = post_simulate(
        &app,
        serde_json::json!({
            "cell_id": cell_id,
            "policy_variant": restrictive_spec,
            "steps": 1,
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "simulate must return 200: {resp}");

    let diff = &resp["diff"];
    let dropped_in_variant = diff["dropped_in_variant"].as_array().unwrap();
    let status_differs = diff["status_differs"].as_bool().unwrap();

    // The WASM fixture does a `set ticked=true` write.
    // Baseline (ReadWrite) permits it; variant (None) blocks it.
    // Either `dropped_in_variant` is non-empty OR status_differs.
    assert!(
        !dropped_in_variant.is_empty() || status_differs,
        "restrictive variant must produce a non-empty diff: {resp}"
    );
}

/// When the variant policy is identical to the cell's current policy, the diff
/// must be completely empty.
#[tokio::test]
async fn test_simulate_same_policy_no_diff() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let cell_id = create_cell(&app, &module_id).await;

    let (status, resp) = post_simulate(
        &app,
        serde_json::json!({
            "cell_id": cell_id,
            "policy_variant": default_policy_spec_json(),
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "simulate must return 200: {resp}");

    let diff = &resp["diff"];
    assert_eq!(
        diff["dropped_in_variant"].as_array().unwrap().len(),
        0,
        "identical policy: dropped_in_variant must be empty"
    );
    assert_eq!(
        diff["dropped_in_baseline"].as_array().unwrap().len(),
        0,
        "identical policy: dropped_in_baseline must be empty"
    );
    assert!(
        !diff["status_differs"].as_bool().unwrap(),
        "identical policy: status_differs must be false"
    );
}
