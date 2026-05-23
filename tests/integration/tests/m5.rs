//! M5 integration tests — messaging (InProcessMessaging + HTTP handlers).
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

/// Post an edge with configurable channels and direction.
async fn post_edge_custom(
    app: &axum::Router,
    from: &str,
    to: &str,
    channels: &[&str],
    direction: &str,
) -> (StatusCode, serde_json::Value) {
    let body = serde_json::json!({
        "from": from,
        "to": to,
        "kind": {
            "type": "message_channel",
            "channels": channels,
            "direction": direction
        }
    });
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/graph/edges")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&body).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    (status, collect_json(resp.into_body()).await)
}

async fn post_message(
    app: &axum::Router,
    from: &str,
    to: &str,
    channel: &str,
) -> (StatusCode, serde_json::Value) {
    let body = serde_json::json!({
        "from": from,
        "to": to,
        "channel": channel,
        "payload": {"hello": "world"}
    });
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/messages")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&body).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    (status, json)
}

async fn get_mailbox(app: &axum::Router, cell_id: &str) -> (StatusCode, serde_json::Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/cells/{cell_id}/mailbox"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    (status, collect_json(resp.into_body()).await)
}

// ── Setup helpers ─────────────────────────────────────────────────────────────

async fn create_two_cells(app: &axum::Router) -> (String, String) {
    let (s, b) = post_module(app, test_wasm_bytes()).await;
    assert_eq!(s, StatusCode::CREATED, "module registration failed: {b}");
    let module_id = b["module_id"].as_str().unwrap().to_string();

    let (s, b) = post_cell(app, &module_id).await;
    assert_eq!(s, StatusCode::CREATED, "cell A creation failed: {b}");
    let cell_a = b["cell_id"].as_str().unwrap().to_string();

    let (s, b) = post_cell(app, &module_id).await;
    assert_eq!(s, StatusCode::CREATED, "cell B creation failed: {b}");
    let cell_b = b["cell_id"].as_str().unwrap().to_string();

    (cell_a, cell_b)
}

// ── M5 tests ──────────────────────────────────────────────────────────────────

/// POST /messages with a permitted Unidirectional A→B edge returns 201 + message_id.
#[tokio::test]
async fn test_publish_message_permitted_edge() {
    let app = make_app_with_db(":memory:");
    let (cell_a, cell_b) = create_two_cells(&app).await;

    let (s, _) = post_edge_custom(&app, &cell_a, &cell_b, &["ch-test"], "Unidirectional").await;
    assert_eq!(s, StatusCode::CREATED, "edge creation must succeed");

    let (status, body) = post_message(&app, &cell_a, &cell_b, "ch-test").await;

    assert_eq!(
        status,
        StatusCode::CREATED,
        "expected 201 for permitted route: {body}"
    );
    let message_id = body["message_id"].as_str().unwrap_or("");
    assert!(
        !message_id.is_empty(),
        "message_id must be non-empty: {body}"
    );
}

/// POST /messages with no edge between sender and receiver returns 403.
#[tokio::test]
async fn test_publish_message_denied_no_edge() {
    let app = make_app_with_db(":memory:");
    let (cell_a, cell_b) = create_two_cells(&app).await;
    // No edge added.

    let (status, body) = post_message(&app, &cell_a, &cell_b, "ch-test").await;

    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "expected 403 with no edge: {body}"
    );
}

/// POST /messages on a channel not listed in the edge returns 403.
#[tokio::test]
async fn test_publish_message_denied_wrong_channel() {
    let app = make_app_with_db(":memory:");
    let (cell_a, cell_b) = create_two_cells(&app).await;

    let (s, _) = post_edge_custom(&app, &cell_a, &cell_b, &["ch-allowed"], "Unidirectional").await;
    assert_eq!(s, StatusCode::CREATED, "edge creation must succeed");

    let (status, body) = post_message(&app, &cell_a, &cell_b, "ch-denied").await;

    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "expected 403 for wrong channel: {body}"
    );
}

/// Unidirectional edge A→B: posting from B to A returns 403.
#[tokio::test]
async fn test_publish_message_denied_reverse_direction() {
    let app = make_app_with_db(":memory:");
    let (cell_a, cell_b) = create_two_cells(&app).await;

    let (s, _) = post_edge_custom(&app, &cell_a, &cell_b, &["ch-test"], "Unidirectional").await;
    assert_eq!(s, StatusCode::CREATED, "edge creation must succeed");

    let (status, body) = post_message(&app, &cell_b, &cell_a, "ch-test").await;

    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "expected 403 for reverse direction on Unidirectional edge: {body}"
    );
}

/// GET /cells/:id/mailbox for a cell with no messages returns 200 + empty array.
#[tokio::test]
async fn test_get_mailbox_empty() {
    let app = make_app_with_db(":memory:");
    let (s, b) = post_module(&app, test_wasm_bytes()).await;
    assert_eq!(s, StatusCode::CREATED, "module must register: {b}");
    let module_id = b["module_id"].as_str().unwrap().to_string();
    let (s, b) = post_cell(&app, &module_id).await;
    assert_eq!(s, StatusCode::CREATED, "cell must create: {b}");
    let cell_id = b["cell_id"].as_str().unwrap().to_string();

    let (status, body) = get_mailbox(&app, &cell_id).await;

    assert_eq!(status, StatusCode::OK, "expected 200: {body}");
    let arr = body.as_array().expect("response must be a JSON array");
    assert_eq!(arr.len(), 0, "mailbox must be empty: {body}");
}

/// After publishing a permitted message, GET /cells/:to/mailbox returns it with correct fields.
#[tokio::test]
async fn test_get_mailbox_shows_queued_message() {
    let app = make_app_with_db(":memory:");
    let (cell_a, cell_b) = create_two_cells(&app).await;

    let (s, _) = post_edge_custom(&app, &cell_a, &cell_b, &["ch-test"], "Unidirectional").await;
    assert_eq!(s, StatusCode::CREATED, "edge creation must succeed");

    let (s, _) = post_message(&app, &cell_a, &cell_b, "ch-test").await;
    assert_eq!(s, StatusCode::CREATED, "publish must succeed");

    let (status, body) = get_mailbox(&app, &cell_b).await;

    assert_eq!(status, StatusCode::OK, "expected 200: {body}");
    let arr = body.as_array().expect("response must be a JSON array");
    assert_eq!(arr.len(), 1, "mailbox must contain 1 message: {body}");

    let msg = &arr[0];
    assert_eq!(
        msg["from"].as_str().unwrap(),
        cell_a,
        "from field mismatch: {body}"
    );
    assert_eq!(
        msg["to"].as_str().unwrap(),
        cell_b,
        "to field mismatch: {body}"
    );
    assert_eq!(
        msg["channel_id"].as_str().unwrap(),
        "ch-test",
        "channel_id mismatch: {body}"
    );
}

/// GET /cells/:id/mailbox is a snapshot — calling it twice does not pop the message.
#[tokio::test]
async fn test_mailbox_snapshot_does_not_consume() {
    let app = make_app_with_db(":memory:");
    let (cell_a, cell_b) = create_two_cells(&app).await;

    let (s, _) = post_edge_custom(&app, &cell_a, &cell_b, &["ch-snap"], "Unidirectional").await;
    assert_eq!(s, StatusCode::CREATED, "edge creation must succeed");

    let (s, _) = post_message(&app, &cell_a, &cell_b, "ch-snap").await;
    assert_eq!(s, StatusCode::CREATED, "publish must succeed");

    let (s1, b1) = get_mailbox(&app, &cell_b).await;
    assert_eq!(s1, StatusCode::OK);
    let first_len = b1.as_array().unwrap().len();
    assert_eq!(first_len, 1, "first snapshot must have 1 message: {b1}");

    let (s2, b2) = get_mailbox(&app, &cell_b).await;
    assert_eq!(s2, StatusCode::OK);
    let second_len = b2.as_array().unwrap().len();
    assert_eq!(
        second_len, 1,
        "second snapshot must still have 1 message (not consumed): {b2}"
    );
}

/// Bidirectional edge: both A→B and B→A return 201.
#[tokio::test]
async fn test_publish_message_bidirectional_both_directions() {
    let app = make_app_with_db(":memory:");
    let (cell_a, cell_b) = create_two_cells(&app).await;

    let (s, _) = post_edge_custom(&app, &cell_a, &cell_b, &["ch-bidir"], "Bidirectional").await;
    assert_eq!(s, StatusCode::CREATED, "edge creation must succeed");

    let (status_ab, body_ab) = post_message(&app, &cell_a, &cell_b, "ch-bidir").await;
    assert_eq!(
        status_ab,
        StatusCode::CREATED,
        "A→B must succeed: {body_ab}"
    );

    let (status_ba, body_ba) = post_message(&app, &cell_b, &cell_a, "ch-bidir").await;
    assert_eq!(
        status_ba,
        StatusCode::CREATED,
        "B→A must succeed on Bidirectional edge: {body_ba}"
    );
}

/// GET /cells/not-a-uuid/mailbox returns 400 (invalid UUID path param).
#[tokio::test]
async fn test_get_mailbox_invalid_cell_id_returns_400() {
    let app = make_app_with_db(":memory:");
    let (status, body) = get_mailbox(&app, "not-a-uuid").await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "expected 400 for invalid cell id: {body}"
    );
}

/// Denial responses include the expected JSON error body.
#[tokio::test]
async fn test_publish_message_denied_has_error_body() {
    let app = make_app_with_db(":memory:");
    let (cell_a, cell_b) = create_two_cells(&app).await;
    // No edge — expect 403 with specific error message.
    let (status, body) = post_message(&app, &cell_a, &cell_b, "ch-test").await;
    assert_eq!(status, StatusCode::FORBIDDEN, "expected 403: {body}");
    assert_eq!(
        body["error"].as_str().unwrap_or(""),
        "route not permitted by graph policy",
        "error body mismatch: {body}"
    );
}

/// After publishing, GET /cells/:to/mailbox returns message_id matching the POST response.
#[tokio::test]
async fn test_get_mailbox_message_id_matches_publish_response() {
    let app = make_app_with_db(":memory:");
    let (cell_a, cell_b) = create_two_cells(&app).await;

    let (s, _) = post_edge_custom(&app, &cell_a, &cell_b, &["ch-id"], "Unidirectional").await;
    assert_eq!(s, StatusCode::CREATED, "edge creation must succeed");

    let (s, publish_body) = post_message(&app, &cell_a, &cell_b, "ch-id").await;
    assert_eq!(s, StatusCode::CREATED, "publish must succeed");
    let published_id = publish_body["message_id"].as_str().unwrap().to_string();

    let (status, mailbox_body) = get_mailbox(&app, &cell_b).await;
    assert_eq!(status, StatusCode::OK);
    let arr = mailbox_body.as_array().unwrap();
    assert_eq!(arr.len(), 1);
    let mailbox_id = arr[0]["message_id"].as_str().unwrap();
    assert_eq!(
        mailbox_id, published_id,
        "message_id in mailbox must match publish response"
    );
}
