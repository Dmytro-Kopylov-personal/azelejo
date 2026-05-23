//! M4 integration tests — graph topology (SQLite + petgraph).
//!
//! Each test:
//!   - uses an isolated SQLite database (no shared state between tests)
//!   - drives the axum Router directly via `tower::ServiceExt::oneshot`
//!   - asserts exactly one observable behaviour
//!
//! `make_app_with_db(path)` wires the full SQLite-backed store stack:
//!   SqliteStateStore + SqliteCellRegistry + SqlitePetgraphStore + SqliteAuditLog.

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

/// Minimal WAT module that satisfies the Azulejos WASM ABI.
/// Emits a Set op on key "result" and a log message.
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

/// Build a full SQLite-backed app from an existing DB file path.
///
/// Applies all three schemas (state_store, audit, graph) and wires real stores.
/// Pass `":memory:"` for an isolated in-memory DB (tests 1-7).
/// Pass a tempfile path for persistence across recreations (test 8).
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

async fn post_edge(app: &axum::Router, from: &str, to: &str) -> (StatusCode, serde_json::Value) {
    let body = serde_json::json!({
        "from": from,
        "to": to,
        "kind": {
            "type": "message_channel",
            "channels": ["default"],
            "direction": "Unidirectional"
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

async fn get_edges(app: &axum::Router) -> (StatusCode, serde_json::Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/graph/edges")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    (status, collect_json(resp.into_body()).await)
}

async fn delete_edge(app: &axum::Router, edge_id: &str) -> StatusCode {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!("/graph/edges/{edge_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    resp.status()
}

async fn get_neighbors(app: &axum::Router, cell_id: &str) -> (StatusCode, serde_json::Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/graph/cells/{cell_id}/neighbors"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    (status, collect_json(resp.into_body()).await)
}

// ── Setup helpers ─────────────────────────────────────────────────────────────

/// Register the test module and create one cell. Returns `cell_id` string.
async fn create_cell_simple(app: &axum::Router) -> String {
    let (s, b) = post_module(app, test_wasm_bytes()).await;
    assert_eq!(s, StatusCode::CREATED, "module registration failed: {b}");
    let module_id = b["module_id"].as_str().unwrap().to_string();

    let (s, b) = post_cell(app, &module_id).await;
    assert_eq!(s, StatusCode::CREATED, "cell creation failed: {b}");
    b["cell_id"].as_str().unwrap().to_string()
}

/// Register one module and create two cells. Returns `(cell_a, cell_b)`.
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

// ── M4 tests ──────────────────────────────────────────────────────────────────

/// Creating a cell via POST /cells adds it to the graph; neighbors endpoint
/// returns 200 with an empty list (node exists but has no edges yet).
#[tokio::test]
async fn test_create_cell_adds_node_to_graph() {
    let app = make_app_with_db(":memory:");
    let cell_id = create_cell_simple(&app).await;

    let (status, body) = get_neighbors(&app, &cell_id).await;

    assert_eq!(
        status,
        StatusCode::OK,
        "expected 200 from neighbors, got: {body}"
    );
    assert_eq!(
        body.as_array().unwrap().len(),
        0,
        "newly created cell must have no neighbors, got: {body}"
    );
}

/// POST /graph/edges with two valid cells returns 201 and a non-empty edge_id.
#[tokio::test]
async fn test_add_edge_returns_edge_id() {
    let app = make_app_with_db(":memory:");
    let (cell_a, cell_b) = create_two_cells(&app).await;

    let (status, body) = post_edge(&app, &cell_a, &cell_b).await;

    assert_eq!(status, StatusCode::CREATED, "expected 201, got: {body}");
    let edge_id = body["edge_id"].as_str().unwrap_or("");
    assert!(!edge_id.is_empty(), "edge_id must be non-empty: {body}");
}

/// After adding an edge, GET /graph/edges returns a list containing that edge.
#[tokio::test]
async fn test_get_edges_returns_added_edge() {
    let app = make_app_with_db(":memory:");
    let (cell_a, cell_b) = create_two_cells(&app).await;

    let (_, add_body) = post_edge(&app, &cell_a, &cell_b).await;
    let edge_id = add_body["edge_id"].as_str().unwrap().to_string();

    let (status, body) = get_edges(&app).await;

    assert_eq!(
        status,
        StatusCode::OK,
        "GET /graph/edges must return 200: {body}"
    );
    let edges = body.as_array().expect("response must be a JSON array");
    let found = edges.iter().any(|e| e["id"].as_str() == Some(&edge_id));
    assert!(
        found,
        "edge {edge_id} must appear in GET /graph/edges: {body}"
    );
}

/// After deleting an edge, GET /graph/edges no longer contains it.
#[tokio::test]
async fn test_delete_edge_removes_from_get() {
    let app = make_app_with_db(":memory:");
    let (cell_a, cell_b) = create_two_cells(&app).await;

    let (_, add_body) = post_edge(&app, &cell_a, &cell_b).await;
    let edge_id = add_body["edge_id"].as_str().unwrap().to_string();

    let del_status = delete_edge(&app, &edge_id).await;
    assert_eq!(del_status, StatusCode::NO_CONTENT, "DELETE must return 204");

    let (_, body) = get_edges(&app).await;
    let edges = body.as_array().expect("response must be a JSON array");
    let still_present = edges.iter().any(|e| e["id"].as_str() == Some(&edge_id));
    assert!(
        !still_present,
        "deleted edge {edge_id} must not appear in GET /graph/edges: {body}"
    );
}

/// GET /graph/cells/:id/neighbors returns the edge for cell A after adding A→B.
#[tokio::test]
async fn test_get_neighbors_returns_connected_edges() {
    let app = make_app_with_db(":memory:");
    let (cell_a, cell_b) = create_two_cells(&app).await;

    let (_, add_body) = post_edge(&app, &cell_a, &cell_b).await;
    let edge_id = add_body["edge_id"].as_str().unwrap().to_string();

    let (status, body) = get_neighbors(&app, &cell_a).await;

    assert_eq!(
        status,
        StatusCode::OK,
        "expected 200 from neighbors: {body}"
    );
    let edges = body.as_array().expect("neighbors must be a JSON array");
    let found = edges.iter().any(|e| e["id"].as_str() == Some(&edge_id));
    assert!(
        found,
        "edge {edge_id} must appear in cell A's neighbors: {body}"
    );
}

/// A cell with no edges reports an empty neighbor list (not an error).
#[tokio::test]
async fn test_get_neighbors_empty_for_isolated_cell() {
    let app = make_app_with_db(":memory:");
    let cell_id = create_cell_simple(&app).await;

    let (status, body) = get_neighbors(&app, &cell_id).await;

    assert_eq!(
        status,
        StatusCode::OK,
        "expected 200 for isolated cell: {body}"
    );
    assert_eq!(
        body.as_array().unwrap().len(),
        0,
        "isolated cell must have 0 neighbors: {body}"
    );
}

/// POST /graph/edges with a non-existent cell_id returns a 4xx error.
#[tokio::test]
async fn test_add_edge_unknown_cell_returns_error() {
    let app = make_app_with_db(":memory:");
    // This UUID was never registered as a graph node.
    let ghost = "00000000-0000-0000-0000-000000000001";

    let (status, _body) = post_edge(&app, ghost, ghost).await;

    assert!(
        status.is_client_error(),
        "adding edge with unknown cell must return 4xx, got: {status}"
    );
}

/// Edges survive an AppState teardown and recreation from the same SQLite file.
#[tokio::test]
async fn test_graph_persists_across_store_recreation() {
    let db = tempfile::NamedTempFile::new().expect("temp file must create");
    let db_path = db.path().to_str().unwrap().to_string();

    // Phase 1: create two cells, add an edge, record the edge_id.
    let edge_id = {
        let app = make_app_with_db(&db_path);
        let (cell_a, cell_b) = create_two_cells(&app).await;
        let (s, b) = post_edge(&app, &cell_a, &cell_b).await;
        assert_eq!(s, StatusCode::CREATED, "edge creation failed: {b}");
        b["edge_id"].as_str().unwrap().to_string()
        // app (and its Arc<AppState>) are dropped here; the SQLite file persists.
    };

    // Phase 2: open a brand-new AppState from the same file.
    let app2 = make_app_with_db(&db_path);
    let (status, body) = get_edges(&app2).await;

    assert_eq!(
        status,
        StatusCode::OK,
        "GET /graph/edges must return 200: {body}"
    );
    let edges = body.as_array().expect("response must be a JSON array");
    let found = edges.iter().any(|e| e["id"].as_str() == Some(&edge_id));
    assert!(
        found,
        "edge {edge_id} must survive store recreation: {body}"
    );
}

// ── validate_message_route unit tests ────────────────────────────────────────
// These test SqlitePetgraphStore directly (not via HTTP) because the function
// is not exposed as an endpoint — it gates inter-cell messaging internally.

use azulejos_core::{CellId, ChannelId, EdgeDirection, EdgeKind};
use graph::GraphStore;

fn make_graph_store() -> SqlitePetgraphStore {
    let conn = rusqlite::Connection::open(":memory:").unwrap();
    graph::schema::apply_schema(&conn).unwrap();
    let conn = Arc::new(std::sync::Mutex::new(conn));
    SqlitePetgraphStore::new(conn).unwrap()
}

#[tokio::test]
async fn test_validate_unidirectional_edge_permits_forward_only() {
    let store = make_graph_store();
    let cell_a = CellId::new();
    let cell_b = CellId::new();
    let channel = ChannelId("ch-1".to_string());

    store.add_node(&cell_a, NodeRole::Worker).await.unwrap();
    store.add_node(&cell_b, NodeRole::Worker).await.unwrap();
    store
        .add_edge(
            cell_a.clone(),
            cell_b.clone(),
            EdgeKind::MessageChannel {
                channels: vec![channel.clone()],
                direction: EdgeDirection::Unidirectional,
            },
        )
        .await
        .unwrap();

    assert!(
        store
            .validate_message_route(&cell_a, &cell_b, &channel)
            .await
            .unwrap(),
        "forward direction must be permitted"
    );
    assert!(
        !store
            .validate_message_route(&cell_b, &cell_a, &channel)
            .await
            .unwrap(),
        "reverse direction must be denied on Unidirectional edge"
    );
}

#[tokio::test]
async fn test_validate_bidirectional_edge_permits_both_directions() {
    let store = make_graph_store();
    let cell_a = CellId::new();
    let cell_b = CellId::new();
    let channel = ChannelId("ch-2".to_string());

    store.add_node(&cell_a, NodeRole::Worker).await.unwrap();
    store.add_node(&cell_b, NodeRole::Worker).await.unwrap();
    store
        .add_edge(
            cell_a.clone(),
            cell_b.clone(),
            EdgeKind::MessageChannel {
                channels: vec![channel.clone()],
                direction: EdgeDirection::Bidirectional,
            },
        )
        .await
        .unwrap();

    assert!(
        store
            .validate_message_route(&cell_a, &cell_b, &channel)
            .await
            .unwrap(),
        "A→B must be permitted"
    );
    assert!(
        store
            .validate_message_route(&cell_b, &cell_a, &channel)
            .await
            .unwrap(),
        "B→A must be permitted on Bidirectional edge"
    );
}

#[tokio::test]
async fn test_validate_channel_not_in_edge_is_denied() {
    let store = make_graph_store();
    let cell_a = CellId::new();
    let cell_b = CellId::new();
    let allowed = ChannelId("ch-allowed".to_string());
    let denied = ChannelId("ch-denied".to_string());

    store.add_node(&cell_a, NodeRole::Worker).await.unwrap();
    store.add_node(&cell_b, NodeRole::Worker).await.unwrap();
    store
        .add_edge(
            cell_a.clone(),
            cell_b.clone(),
            EdgeKind::MessageChannel {
                channels: vec![allowed],
                direction: EdgeDirection::Unidirectional,
            },
        )
        .await
        .unwrap();

    assert!(
        !store
            .validate_message_route(&cell_a, &cell_b, &denied)
            .await
            .unwrap(),
        "channel not listed in edge must be denied"
    );
}

#[tokio::test]
async fn test_validate_depends_on_edge_does_not_permit_messaging() {
    let store = make_graph_store();
    let cell_a = CellId::new();
    let cell_b = CellId::new();
    let channel = ChannelId("ch-3".to_string());

    store.add_node(&cell_a, NodeRole::Worker).await.unwrap();
    store.add_node(&cell_b, NodeRole::Worker).await.unwrap();
    store
        .add_edge(
            cell_a.clone(),
            cell_b.clone(),
            EdgeKind::DependsOn {
                lifecycle_coupled: false,
            },
        )
        .await
        .unwrap();

    assert!(
        !store
            .validate_message_route(&cell_a, &cell_b, &channel)
            .await
            .unwrap(),
        "DependsOn edge must not permit messaging"
    );
}

#[tokio::test]
async fn test_validate_no_edge_is_denied() {
    let store = make_graph_store();
    let cell_a = CellId::new();
    let cell_b = CellId::new();
    let channel = ChannelId("ch-4".to_string());

    store.add_node(&cell_a, NodeRole::Worker).await.unwrap();
    store.add_node(&cell_b, NodeRole::Worker).await.unwrap();
    // No edge added

    assert!(
        !store
            .validate_message_route(&cell_a, &cell_b, &channel)
            .await
            .unwrap(),
        "no edge must default-deny"
    );
}
