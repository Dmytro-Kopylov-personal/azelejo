//! M11 integration tests — Policy, capability, and lifecycle.
//!
//! Tests cover: channel receive blocked by policy, channel capability send-only,
//! lifecycle suspend/restart/terminate, policy GET/PUT, and error cases for
//! invalid lifecycle transitions and nonexistent cells.

use audit::sqlite::SqliteAuditLog;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use azulejos_core::graph::{EdgeDirection, EdgeKind};
use azulejos_core::ids::ChannelId;
use azulejos_core::policy::{ChannelCapability, Policy, PolicyRule, PolicySpec, StatePermissions};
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

/// Create a cell with a custom policy; returns `cell_id` string.
async fn create_cell_with_policy(app: &axum::Router, module_id: &str, policy: Policy) -> String {
    let req_body = serde_json::json!({
        "module_id": module_id,
        "role": "Worker",
        "policy": policy,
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
    assert_eq!(
        resp.status(),
        StatusCode::CREATED,
        "create_cell_with_policy must return 201"
    );
    let body = collect_json(resp.into_body()).await;
    body["cell_id"].as_str().unwrap().to_string()
}

/// Create a cell with the default worker policy; returns `cell_id` string.
async fn create_cell(app: &axum::Router, module_id: &str) -> String {
    create_cell_with_policy(app, module_id, Policy::default_worker().unwrap()).await
}

/// Add a unidirectional `MessageChannel` graph edge from `from` to `to` on `channel`.
async fn add_message_channel_edge(app: &axum::Router, from: &str, to: &str, channel: &str) {
    let edge_kind = EdgeKind::MessageChannel {
        channels: vec![ChannelId(channel.to_string())],
        direction: EdgeDirection::Unidirectional,
    };
    let req_body = serde_json::json!({
        "from": from,
        "to": to,
        "kind": edge_kind,
    });
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/graph/edges")
                .header("Content-Type", "application/json")
                .body(Body::from(serde_json::to_vec(&req_body).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        StatusCode::CREATED,
        "add_message_channel_edge must return 201"
    );
}

/// POST /messages; returns (status, body).
async fn post_message(
    app: &axum::Router,
    from: &str,
    to: &str,
    channel: &str,
) -> (StatusCode, serde_json::Value) {
    let req_body = serde_json::json!({
        "from": from,
        "to": to,
        "channel": channel,
        "payload": {},
    });
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/messages")
                .header("Content-Type", "application/json")
                .body(Body::from(serde_json::to_vec(&req_body).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let body = collect_json(resp.into_body()).await;
    (status, body)
}

/// POST /tick; returns (status, body).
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

/// POST /cells/:id/<action>; returns (status, body).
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
    let body = collect_json(resp.into_body()).await;
    (status, body)
}

/// GET /cells/:id; returns (status, body).
async fn get_cell(app: &axum::Router, cell_id: &str) -> (StatusCode, serde_json::Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/cells/{cell_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let body = collect_json(resp.into_body()).await;
    (status, body)
}

/// GET /cells/:id/policy; returns (status, body).
async fn get_cell_policy(app: &axum::Router, cell_id: &str) -> (StatusCode, serde_json::Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/cells/{cell_id}/policy"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let body = collect_json(resp.into_body()).await;
    (status, body)
}

/// PUT /cells/:id/policy with a `PolicySpec`; returns (status, body).
async fn put_cell_policy(
    app: &axum::Router,
    cell_id: &str,
    spec: &PolicySpec,
) -> (StatusCode, serde_json::Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri(format!("/cells/{cell_id}/policy"))
                .header("Content-Type", "application/json")
                .body(Body::from(serde_json::to_vec(spec).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let body = collect_json(resp.into_body()).await;
    (status, body)
}

// ── Tests ─────────────────────────────────────────────────────────────────────

/// A message targeting a cell whose policy has no allowed channels must be rejected with 403.
#[tokio::test]
async fn test_channel_receive_blocked_by_policy() {
    let app = make_app();
    let module_id = upload_module(&app).await;

    let sender_id = create_cell(&app, &module_id).await;

    // Receiver: policy with an explicit ChannelDeny rule for "ch1".
    // (empty allowed_channels alone is permissive; explicit deny is the correct way to block)
    let ch1 = ChannelId("ch1".to_string());
    let blocked_policy = Policy::new(PolicySpec {
        memory_limit_bytes: 64 * 1024 * 1024,
        time_limit_ms: 5_000,
        fuel_limit: 1_000_000_000,
        mailbox_capacity: 256,
        allowed_channels: vec![],
        state_permissions: StatePermissions::ReadWrite,
        allowed_effects: vec![],
        rules: vec![PolicyRule::ChannelDeny {
            channel: ch1.clone(),
        }],
        channel_capabilities: vec![],
        state_key_permissions: vec![],
    })
    .unwrap();
    let receiver_id = create_cell_with_policy(&app, &module_id, blocked_policy).await;

    // Add a graph route so the route check passes; the policy ChannelDeny should still block.
    add_message_channel_edge(&app, &sender_id, &receiver_id, "ch1").await;

    let (status, _body) = post_message(&app, &sender_id, &receiver_id, "ch1").await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "receiver with ChannelDeny rule must block"
    );
}

/// Sender with can_send=true / can_receive=false on ch1, receiver with allowed_channels=[ch1]:
/// a tick over both cells completes without errors.
#[tokio::test]
async fn test_channel_capability_send_only() {
    let app = make_app();
    let module_id = upload_module(&app).await;

    // Sender policy: channel_capabilities for ch1 with can_send=true, can_receive=false.
    let ch1 = ChannelId("ch1".to_string());
    let sender_policy = Policy::new(PolicySpec {
        memory_limit_bytes: 64 * 1024 * 1024,
        time_limit_ms: 5_000,
        fuel_limit: 1_000_000_000,
        mailbox_capacity: 256,
        allowed_channels: vec![],
        state_permissions: StatePermissions::ReadWrite,
        allowed_effects: vec![],
        rules: vec![],
        channel_capabilities: vec![ChannelCapability {
            channel_id: ch1.clone(),
            can_send: true,
            can_receive: false,
        }],
        state_key_permissions: vec![],
    })
    .unwrap();

    // Receiver policy: ch1 in allowed_channels (can receive).
    let receiver_policy = Policy::new(PolicySpec {
        memory_limit_bytes: 64 * 1024 * 1024,
        time_limit_ms: 5_000,
        fuel_limit: 1_000_000_000,
        mailbox_capacity: 256,
        allowed_channels: vec![ch1.clone()],
        state_permissions: StatePermissions::ReadWrite,
        allowed_effects: vec![],
        rules: vec![],
        channel_capabilities: vec![],
        state_key_permissions: vec![],
    })
    .unwrap();

    let sender_id = create_cell_with_policy(&app, &module_id, sender_policy).await;
    let receiver_id = create_cell_with_policy(&app, &module_id, receiver_policy).await;

    add_message_channel_edge(&app, &sender_id, &receiver_id, "ch1").await;

    // Tick should complete without errors. The WASM module does not emit messages,
    // so no channel-level policy checks are triggered during execution; the setup
    // is valid and the tick must succeed.
    let (status, body) = post_tick(&app).await;
    assert_eq!(status, StatusCode::OK, "tick must succeed: {body}");
    assert!(body["results"].is_array());
}

/// POST /cells/:id/suspend returns 200 and the cell status becomes "Suspended".
#[tokio::test]
async fn test_lifecycle_suspend_endpoint() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let cell_id = create_cell(&app, &module_id).await;

    let (status, body) = post_lifecycle(&app, &cell_id, "suspend").await;
    assert_eq!(status, StatusCode::OK, "suspend must return 200");
    assert_eq!(
        body["status"], "Suspended",
        "response body must have status=Suspended"
    );

    let (_, cell_body) = get_cell(&app, &cell_id).await;
    assert_eq!(
        cell_body["status"], "Suspended",
        "GET /cells/:id must reflect Suspended status"
    );
}

/// Suspend then restart returns 200 and the cell status is "Idle".
#[tokio::test]
async fn test_lifecycle_restart_from_suspended() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let cell_id = create_cell(&app, &module_id).await;

    let (s1, _) = post_lifecycle(&app, &cell_id, "suspend").await;
    assert_eq!(s1, StatusCode::OK);

    let (status, body) = post_lifecycle(&app, &cell_id, "restart").await;
    assert_eq!(status, StatusCode::OK, "restart must return 200");
    assert_eq!(body["status"], "Idle", "restarted cell must be Idle");
}

/// POST /cells/:id/terminate returns 200 and is idempotent (second call also 200).
#[tokio::test]
async fn test_lifecycle_terminate_endpoint() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let cell_id = create_cell(&app, &module_id).await;

    let (status1, body1) = post_lifecycle(&app, &cell_id, "terminate").await;
    assert_eq!(status1, StatusCode::OK, "first terminate must return 200");
    assert_eq!(body1["status"], "Terminated");

    // Second call: cell is already Terminated but still registered, so get() succeeds.
    let (status2, body2) = post_lifecycle(&app, &cell_id, "terminate").await;
    assert_eq!(
        status2,
        StatusCode::OK,
        "second terminate must be idempotent (200)"
    );
    assert_eq!(body2["status"], "Terminated");
}

/// Restarting a Terminated cell must return 409 Conflict.
#[tokio::test]
async fn test_lifecycle_restart_terminated_fails() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let cell_id = create_cell(&app, &module_id).await;

    let (s, _) = post_lifecycle(&app, &cell_id, "terminate").await;
    assert_eq!(s, StatusCode::OK);

    let (status, _) = post_lifecycle(&app, &cell_id, "restart").await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "restart of Terminated cell must return 409"
    );
}

/// GET /cells/:id/policy returns 200 with required fields.
#[tokio::test]
async fn test_policy_get_endpoint() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let cell_id = create_cell(&app, &module_id).await;

    let (status, body) = get_cell_policy(&app, &cell_id).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "GET /cells/:id/policy must return 200"
    );

    assert!(
        body["memory_limit_bytes"].is_number(),
        "must have memory_limit_bytes"
    );
    assert!(body["fuel_limit"].is_number(), "must have fuel_limit");
    assert!(body["digest"].is_string(), "must have digest");
}

/// PUT /cells/:id/policy updates the policy and the new fuel_limit is reflected in GET.
#[tokio::test]
async fn test_policy_update_endpoint() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let cell_id = create_cell(&app, &module_id).await;

    // Fetch the original policy to obtain baseline values.
    let (_, original) = get_cell_policy(&app, &cell_id).await;
    let original_digest = original["digest"].as_str().unwrap().to_string();

    // Build a new spec with a different fuel_limit.
    let new_spec = PolicySpec {
        memory_limit_bytes: 64 * 1024 * 1024,
        time_limit_ms: 5_000,
        fuel_limit: 42_000_000,
        mailbox_capacity: 256,
        allowed_channels: vec![],
        state_permissions: StatePermissions::ReadWrite,
        allowed_effects: vec![],
        rules: vec![],
        channel_capabilities: vec![],
        state_key_permissions: vec![],
    };

    let (status, put_body) = put_cell_policy(&app, &cell_id, &new_spec).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "PUT /cells/:id/policy must return 200"
    );
    assert!(
        put_body["digest"].is_string(),
        "PUT response must contain digest"
    );
    assert_ne!(
        put_body["digest"].as_str().unwrap(),
        original_digest,
        "new policy must have a different digest"
    );

    // Verify the change is persisted.
    let (_, get_body) = get_cell_policy(&app, &cell_id).await;
    assert_eq!(
        get_body["fuel_limit"].as_u64().unwrap(),
        42_000_000,
        "GET must reflect the new fuel_limit"
    );
}

/// Suspending a Terminated cell must return 409 Conflict.
#[tokio::test]
async fn test_suspend_terminated_fails() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let cell_id = create_cell(&app, &module_id).await;

    let (s, _) = post_lifecycle(&app, &cell_id, "terminate").await;
    assert_eq!(s, StatusCode::OK);

    let (status, _) = post_lifecycle(&app, &cell_id, "suspend").await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "suspend of Terminated cell must return 409"
    );
}

/// Lifecycle operations on a nonexistent cell must return 404.
#[tokio::test]
async fn test_lifecycle_nonexistent_cell() {
    let app = make_app();
    let fake_id = uuid::Uuid::new_v4().to_string();

    let (status, _) = post_lifecycle(&app, &fake_id, "suspend").await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "suspend on nonexistent cell must return 404"
    );
}
