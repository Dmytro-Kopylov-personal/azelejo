//! M9 integration tests — Snapshot system (Phase I).
//!
//! Tests cover: take, list, get, restore, epoch reset, and 404 handling.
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

/// `POST /snapshots` → returns snapshot metadata.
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

/// `GET /snapshots` → list of snapshot metas.
async fn list_snapshots(app: &axum::Router) -> serde_json::Value {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/snapshots")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    collect_json(resp.into_body()).await
}

/// `POST /snapshots/:id/restore` → returns restored snapshot metadata.
async fn restore_snapshot(app: &axum::Router, id: &str) -> (StatusCode, serde_json::Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/snapshots/{id}/restore"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let body = collect_json(resp.into_body()).await;
    (status, body)
}

async fn fork_snapshot(app: &axum::Router, id: &str) -> (StatusCode, serde_json::Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/snapshots/{id}/fork"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let body = collect_json(resp.into_body()).await;
    (status, body)
}

// ── Tests ─────────────────────────────────────────────────────────────────────

/// Taking a snapshot on an empty runtime succeeds and returns valid metadata.
#[tokio::test]
async fn test_snapshot_take_empty_runtime() {
    let app = make_app();
    let meta = take_snapshot(&app).await;

    assert!(meta["id"].is_string(), "id must be a UUID string");
    assert_eq!(
        meta["epoch"].as_u64().unwrap(),
        0,
        "epoch must be 0 before any tick"
    );
    assert_eq!(
        meta["cell_count"].as_u64().unwrap(),
        0,
        "no cells registered yet"
    );
    assert!(
        meta["taken_at"].is_string(),
        "taken_at must be a timestamp string"
    );
}

/// Taking a snapshot after registering cells reflects the cell count.
#[tokio::test]
async fn test_snapshot_take_with_cells() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let _c1 = create_cell(&app, &module_id).await;
    let _c2 = create_cell(&app, &module_id).await;

    let meta = take_snapshot(&app).await;
    assert_eq!(meta["cell_count"].as_u64().unwrap(), 2);
}

/// Taking a snapshot after ticks captures the current epoch.
#[tokio::test]
async fn test_snapshot_captures_epoch() {
    let app = make_app();
    post_tick(&app).await;
    post_tick(&app).await;
    post_tick(&app).await;

    let meta = take_snapshot(&app).await;
    assert_eq!(meta["epoch"].as_u64().unwrap(), 3);
}

/// `GET /snapshots` returns an empty array when no snapshots have been taken.
#[tokio::test]
async fn test_list_snapshots_empty() {
    let app = make_app();
    let list = list_snapshots(&app).await;
    assert!(list.as_array().unwrap().is_empty());
}

/// After taking a snapshot, `GET /snapshots` lists it.
#[tokio::test]
async fn test_list_snapshots_contains_taken() {
    let app = make_app();
    let meta = take_snapshot(&app).await;
    let snapshot_id = &meta["id"];

    let list = list_snapshots(&app).await;
    let arr = list.as_array().unwrap();
    assert_eq!(arr.len(), 1, "list must contain exactly 1 snapshot");
    assert_eq!(
        &arr[0]["id"], snapshot_id,
        "listed snapshot id must match taken id"
    );
}

/// Multiple snapshots are all listed, newest first.
#[tokio::test]
async fn test_list_snapshots_ordered_newest_first() {
    let app = make_app();
    let meta1 = take_snapshot(&app).await;
    post_tick(&app).await;
    let meta2 = take_snapshot(&app).await;

    let list = list_snapshots(&app).await;
    let arr = list.as_array().unwrap();
    assert_eq!(arr.len(), 2);
    // Newest (meta2, taken after a tick) should appear first.
    assert_eq!(
        &arr[0]["id"], &meta2["id"],
        "most recent snapshot must be first"
    );
    assert_eq!(
        &arr[1]["id"], &meta1["id"],
        "oldest snapshot must be second"
    );
}

/// `GET /snapshots/:id` retrieves the full snapshot payload.
#[tokio::test]
async fn test_get_snapshot_full_payload() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let _cell_id = create_cell(&app, &module_id).await;
    let meta = take_snapshot(&app).await;

    // Extract UUID string from the SnapshotId object {"0": "<uuid>"}
    let id_uuid = meta["id"].as_str().unwrap();

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/snapshots/{id_uuid}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let full = collect_json(resp.into_body()).await;

    assert_eq!(&full["id"], &meta["id"]);
    assert_eq!(full["cells"].as_array().unwrap().len(), 1);
}

/// `GET /snapshots/:invalid-uuid` returns 404.
#[tokio::test]
async fn test_get_snapshot_not_found() {
    let app = make_app();
    let fake_id = uuid::Uuid::new_v4().to_string();

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/snapshots/{fake_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

/// `POST /snapshots/:non-uuid/restore` returns 404.
#[tokio::test]
async fn test_restore_snapshot_not_found() {
    let app = make_app();
    let fake_id = uuid::Uuid::new_v4().to_string();
    let (status, _) = restore_snapshot(&app, &fake_id).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// Restoring a snapshot resets the epoch to the captured value.
#[tokio::test]
async fn test_restore_snapshot_resets_epoch() {
    let app = make_app();

    // Tick to epoch 2, take snapshot, tick to epoch 5, restore.
    post_tick(&app).await;
    post_tick(&app).await;
    let meta = take_snapshot(&app).await;
    let captured_epoch = meta["epoch"].as_u64().unwrap();
    assert_eq!(captured_epoch, 2);

    post_tick(&app).await;
    post_tick(&app).await;
    post_tick(&app).await;

    let id_uuid = meta["id"].as_str().unwrap();
    let (status, restore_meta) = restore_snapshot(&app, id_uuid).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(restore_meta["epoch"].as_u64().unwrap(), captured_epoch);

    // After restore, the next tick should be epoch+1.
    let (tick_status, tick_body) = post_tick(&app).await;
    assert_eq!(tick_status, StatusCode::OK);
    assert_eq!(tick_body["epoch"].as_u64().unwrap(), captured_epoch + 1);
}

/// Restoring a snapshot after state has changed reverts the cell count.
#[tokio::test]
async fn test_restore_snapshot_reverts_cell_registry() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let _c1 = create_cell(&app, &module_id).await;

    // Snapshot with 1 cell.
    let meta = take_snapshot(&app).await;
    assert_eq!(meta["cell_count"].as_u64().unwrap(), 1);

    // Add a second cell after the snapshot.
    let _c2 = create_cell(&app, &module_id).await;

    // Confirm 2 cells exist now.
    let list_resp = app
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
    let cells_before_restore = collect_json(list_resp.into_body()).await;
    assert_eq!(cells_before_restore.as_array().unwrap().len(), 2);

    // Restore to 1-cell snapshot.
    let id_uuid = meta["id"].as_str().unwrap();
    let (status, _) = restore_snapshot(&app, id_uuid).await;
    assert_eq!(status, StatusCode::OK);

    // Confirm cell count reverted to 1.
    let list_resp2 = app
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
    let cells_after_restore = collect_json(list_resp2.into_body()).await;
    assert_eq!(
        cells_after_restore.as_array().unwrap().len(),
        1,
        "restore must revert cell registry to 1 cell"
    );
}

/// Restore metadata matches the original snapshot metadata.
#[tokio::test]
async fn test_restore_returns_correct_meta() {
    let app = make_app();
    let meta = take_snapshot(&app).await;
    let id_uuid = meta["id"].as_str().unwrap();

    let (status, restore_meta) = restore_snapshot(&app, id_uuid).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(restore_meta["id"], meta["id"]);
    assert_eq!(restore_meta["epoch"], meta["epoch"]);
    assert_eq!(restore_meta["cell_count"], meta["cell_count"]);
}

/// `POST /snapshots/:id/fork` creates an independent checkpoint with identical payload fields.
#[tokio::test]
async fn test_fork_snapshot_new_id_same_epoch_payload() {
    let app = make_app();
    let meta = take_snapshot(&app).await;
    let id_uuid = meta["id"].as_str().unwrap();

    let (status, fork_meta) = fork_snapshot(&app, id_uuid).await;
    assert_eq!(status, StatusCode::CREATED, "{fork_meta}");
    assert_ne!(
        fork_meta["id"], meta["id"],
        "fork must have a fresh snapshot ID"
    );
    assert_eq!(fork_meta["epoch"], meta["epoch"]);
    assert_eq!(fork_meta["cell_count"], meta["cell_count"]);

    let list = list_snapshots(&app).await;
    let arr = list.as_array().unwrap();
    assert!(
        arr.len() >= 2,
        "list should contain parent and fork, got {}",
        arr.len()
    );
}
