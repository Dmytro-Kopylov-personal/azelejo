//! M15 integration tests — mutation route authentication.
//!
//! Verifies that state-changing routes require a bearer token when router auth
//! is configured, while read-only routes remain accessible.

use audit::sqlite::SqliteAuditLog;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use azulejos_core::Policy;
use control_plane::{
    router::{self, MutationAuthConfig},
    state::AppState,
};
use graph::store::SqlitePetgraphStore;
use http_body_util::BodyExt;
use messaging::mailbox::InProcessMessaging;
use runtime::{engine::WasmtimeEngine, module_store::InMemoryModuleStore};
use state_store::{SqliteCellRegistry, SqliteStateStore};
use std::sync::Arc;
use tower::ServiceExt;

const TOKEN: &str = "integration-test-token";

fn make_app_with_auth() -> axum::Router {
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
        tick_history: Arc::new(tokio::sync::Mutex::new(
            control_plane::tick_history::TickHistory::new(),
        )),
        scenario_store: Arc::new(control_plane::scenario_store::InMemoryScenarioStore::new()),
        invariant_store: Arc::new(control_plane::invariant_store::InMemoryInvariantStore::new()),
    });

    router::build_with_auth(
        state,
        MutationAuthConfig {
            bearer_token: Some(TOKEN.to_string()),
        },
    )
}

async fn collect_json(body: Body) -> serde_json::Value {
    let bytes = body.collect().await.expect("body collect").to_bytes();
    serde_json::from_slice(&bytes).expect("response must be valid JSON")
}

fn test_wasm_bytes() -> Vec<u8> {
    let output = r#"{"ops":[{"op":"set","key":"ok","value":true}],"logs":["ok"]}"#;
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

async fn post_module(
    app: &axum::Router,
    token: Option<&str>,
) -> (StatusCode, serde_json::Value) {
    let mut builder = Request::builder()
        .method("POST")
        .uri("/modules")
        .header("content-type", "application/octet-stream");
    if let Some(t) = token {
        builder = builder.header("authorization", format!("Bearer {t}"));
    }
    let resp = app
        .clone()
        .oneshot(builder.body(Body::from(test_wasm_bytes())).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    (status, collect_json(resp.into_body()).await)
}

async fn post_cell(
    app: &axum::Router,
    module_id: &str,
    token: Option<&str>,
) -> (StatusCode, serde_json::Value) {
    let req_body = serde_json::json!({
        "module_id": module_id,
        "role": "Worker",
        "policy": Policy::default_worker().unwrap(),
    });
    let mut builder = Request::builder()
        .method("POST")
        .uri("/cells")
        .header("content-type", "application/json");
    if let Some(t) = token {
        builder = builder.header("authorization", format!("Bearer {t}"));
    }
    let resp = app
        .clone()
        .oneshot(
            builder
                .body(Body::from(serde_json::to_vec(&req_body).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    (status, collect_json(resp.into_body()).await)
}

#[tokio::test]
async fn test_mutation_routes_require_token() {
    let app = make_app_with_auth();

    let (status, body) = post_module(&app, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "body: {body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("invalid bearer token"),
        "error must mention invalid bearer token: {body}"
    );
}

#[tokio::test]
async fn test_read_routes_remain_accessible_without_token() {
    let app = make_app_with_auth();

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/cells")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    let body = collect_json(resp.into_body()).await;
    assert!(body.as_array().is_some(), "expected cells list array: {body}");
}

#[tokio::test]
async fn test_mutation_routes_accept_valid_token() {
    let app = make_app_with_auth();

    let (status, body) = post_module(&app, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::CREATED, "body: {body}");
    let module_id = body["module_id"].as_str().unwrap();

    let (status, body) = post_cell(&app, module_id, Some(TOKEN)).await;
    assert_eq!(status, StatusCode::CREATED, "body: {body}");
    assert!(
        body["cell_id"].as_str().is_some(),
        "cell_id must be present in create response: {body}"
    );
}
