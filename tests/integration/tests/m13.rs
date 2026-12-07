//! M13 integration tests — Phase III: Failure Scenarios and Tick History.
//!
//! Tests cover: scenario CRUD (register, list, get, delete), tick-history
//! population, MessageDrop scenario, CellFault scenario, and FuelReduction.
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

async fn post_scenario(
    app: &axum::Router,
    scenario: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/scenarios")
                .header("Content-Type", "application/json")
                .body(Body::from(serde_json::to_vec(&scenario).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let body = collect_json(resp.into_body()).await;
    (status, body)
}

async fn get_tick_history(
    app: &axum::Router,
    limit: Option<usize>,
) -> (StatusCode, serde_json::Value) {
    let uri = match limit {
        Some(n) => format!("/tick-history?limit={n}"),
        None => "/tick-history".to_string(),
    };
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(&uri)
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

/// POST /scenarios registers a CellFault; response has `id`; GET /scenarios lists it.
#[tokio::test]
async fn test_register_and_list_scenarios() {
    let app = make_app();
    let fake_cell_id = uuid::Uuid::new_v4().to_string();

    let (status, body) = post_scenario(
        &app,
        serde_json::json!({
            "kind": "CellFault",
            "cell_id": fake_cell_id,
            "remaining_ticks": 3
        }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "POST /scenarios must return 201: {body}"
    );
    let scenario_id = body["id"]
        .as_str()
        .expect("registered scenario must have an id field");

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/scenarios")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let list = collect_json(resp.into_body()).await;
    let arr = list
        .as_array()
        .expect("GET /scenarios must return an array");
    let found = arr.iter().any(|s| s["id"].as_str() == Some(scenario_id));
    assert!(found, "registered scenario must appear in list: {list}");
}

/// POST /scenarios then GET /scenarios/:id returns the matching scenario.
#[tokio::test]
async fn test_get_scenario_by_id() {
    let app = make_app();
    let fake_cell_id = uuid::Uuid::new_v4().to_string();

    let (_, registered) = post_scenario(
        &app,
        serde_json::json!({
            "kind": "CellFault",
            "cell_id": fake_cell_id,
            "remaining_ticks": 5
        }),
    )
    .await;
    let scenario_id = registered["id"].as_str().expect("must have id");

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/scenarios/{scenario_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        StatusCode::OK,
        "GET /scenarios/:id must return 200"
    );
    let fetched = collect_json(resp.into_body()).await;
    assert_eq!(
        fetched["id"].as_str(),
        Some(scenario_id),
        "fetched scenario id must match"
    );
    assert_eq!(
        fetched["scenario"]["kind"].as_str(),
        Some("CellFault"),
        "fetched scenario kind must be CellFault"
    );
}

/// DELETE /scenarios/:id returns 204; second DELETE returns 404.
#[tokio::test]
async fn test_delete_scenario() {
    let app = make_app();
    let fake_cell_id = uuid::Uuid::new_v4().to_string();

    let (_, registered) = post_scenario(
        &app,
        serde_json::json!({
            "kind": "CellFault",
            "cell_id": fake_cell_id,
            "remaining_ticks": 1
        }),
    )
    .await;
    let scenario_id = registered["id"].as_str().expect("must have id");

    let resp1 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!("/scenarios/{scenario_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        resp1.status(),
        StatusCode::NO_CONTENT,
        "first DELETE must return 204"
    );

    let resp2 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!("/scenarios/{scenario_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        resp2.status(),
        StatusCode::NOT_FOUND,
        "second DELETE must return 404"
    );
}

/// GET /scenarios/<random-uuid> must return 404.
#[tokio::test]
async fn test_get_nonexistent_scenario() {
    let app = make_app();
    let fake_id = uuid::Uuid::new_v4().to_string();

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/scenarios/{fake_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        StatusCode::NOT_FOUND,
        "nonexistent scenario must return 404"
    );
}

/// After three ticks, GET /tick-history returns ≥3 entries each with an `epoch` field.
#[tokio::test]
async fn test_tick_history_populated() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let _cell_id = create_cell(&app, &module_id).await;

    let (s1, _) = post_tick(&app).await;
    let (s2, _) = post_tick(&app).await;
    let (s3, _) = post_tick(&app).await;
    assert_eq!(s1, StatusCode::OK);
    assert_eq!(s2, StatusCode::OK);
    assert_eq!(s3, StatusCode::OK);

    let (status, body) = get_tick_history(&app, None).await;
    assert_eq!(status, StatusCode::OK, "GET /tick-history must return 200");
    let entries = body.as_array().expect("tick-history must be a JSON array");
    assert!(
        entries.len() >= 3,
        "must have at least 3 history entries after 3 ticks, got {}",
        entries.len()
    );
    for entry in entries {
        assert!(
            entry["epoch"].is_number(),
            "each history entry must have an epoch field: {entry}"
        );
    }
}

/// Register a wildcard MessageDrop scenario, tick, verify history entry is recorded.
///
/// Note: the WASM fixture does not emit messages, so `dropped_messages` will be
/// empty. This test verifies that the scenario integrates with the tick pipeline
/// and the history record is created correctly.
#[tokio::test]
async fn test_message_drop_scenario_records_dropped() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let _cell_id = create_cell(&app, &module_id).await;

    // Wildcard MessageDrop: null cell_id + null channel_id drops ALL messages.
    let (reg_status, _) = post_scenario(
        &app,
        serde_json::json!({
            "kind": "MessageDrop",
            "cell_id": null,
            "channel_id": null
        }),
    )
    .await;
    assert_eq!(
        reg_status,
        StatusCode::CREATED,
        "MessageDrop scenario must register with 201"
    );

    let (tick_status, _) = post_tick(&app).await;
    assert_eq!(
        tick_status,
        StatusCode::OK,
        "tick with active MessageDrop must succeed"
    );

    let (hist_status, hist_body) = get_tick_history(&app, Some(1)).await;
    assert_eq!(hist_status, StatusCode::OK);
    let entries = hist_body
        .as_array()
        .expect("tick-history must be a JSON array");
    assert_eq!(entries.len(), 1, "limit=1 must return exactly 1 entry");
    assert!(
        entries[0]["epoch"].is_number(),
        "history entry must have epoch field"
    );
    assert!(
        entries[0]["dropped_messages"].is_array(),
        "history entry must have dropped_messages array"
    );
}

/// CellFault with remaining_ticks=1 marks the cell Failed for one tick then removes itself.
#[tokio::test]
async fn test_cell_fault_scenario_marks_failed() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let cell_id = create_cell(&app, &module_id).await;

    // Register first CellFault (remaining_ticks=1).
    let (reg_status, registered) = post_scenario(
        &app,
        serde_json::json!({
            "kind": "CellFault",
            "cell_id": cell_id,
            "remaining_ticks": 1
        }),
    )
    .await;
    assert_eq!(reg_status, StatusCode::CREATED);
    let scenario_id = registered["id"].as_str().expect("must have id").to_string();

    // Tick 1: cell must be marked Failed, not skipped.
    let (tick_status, tick_body) = post_tick(&app).await;
    assert_eq!(
        tick_status,
        StatusCode::OK,
        "tick must succeed: {tick_body}"
    );
    let results = tick_body["results"].as_array().unwrap();
    let cell_result = results
        .iter()
        .find(|r| r["cell_id"].as_str() == Some(&cell_id))
        .expect("cell must appear in tick results");
    assert_eq!(
        cell_result["status"].as_str().unwrap(),
        "Failed",
        "CellFault must produce status=Failed: {cell_result}"
    );
    assert!(
        !cell_result["skipped"].as_bool().unwrap(),
        "CellFault cell must not be skipped"
    );

    // After remaining_ticks reaches 0 the scenario must be auto-removed.
    let get_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/scenarios/{scenario_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        get_resp.status(),
        StatusCode::NOT_FOUND,
        "scenario must be removed after remaining_ticks reaches 0"
    );

    // Register a second CellFault and confirm the cell fails again.
    let (_, reg2) = post_scenario(
        &app,
        serde_json::json!({
            "kind": "CellFault",
            "cell_id": cell_id,
            "remaining_ticks": 1
        }),
    )
    .await;
    assert!(reg2["id"].is_string(), "second CellFault must register");

    let (tick2_status, tick2_body) = post_tick(&app).await;
    assert_eq!(tick2_status, StatusCode::OK);
    let results2 = tick2_body["results"].as_array().unwrap();
    let cell_result2 = results2
        .iter()
        .find(|r| r["cell_id"].as_str() == Some(&cell_id))
        .expect("cell must appear in second tick results");
    assert_eq!(
        cell_result2["status"].as_str().unwrap(),
        "Failed",
        "second CellFault must also produce status=Failed"
    );
}

/// CellSuspend with remaining_ticks=1 skips the first tick, then recovers and runs.
#[tokio::test]
async fn test_cell_suspend_scenario_recovers() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let cell_id = create_cell(&app, &module_id).await;

    let (reg_status, registered) = post_scenario(
        &app,
        serde_json::json!({
            "kind": "CellSuspend",
            "cell_id": cell_id,
            "remaining_ticks": 1
        }),
    )
    .await;
    assert_eq!(reg_status, StatusCode::CREATED, "CellSuspend must register");
    let scenario_id = registered["id"].as_str().expect("must have id").to_string();

    let (tick1_status, tick1_body) = post_tick(&app).await;
    assert_eq!(
        tick1_status,
        StatusCode::OK,
        "first tick must succeed: {tick1_body}"
    );
    let results1 = tick1_body["results"].as_array().unwrap();
    let cell_result1 = results1
        .iter()
        .find(|r| r["cell_id"].as_str() == Some(&cell_id))
        .expect("cell must appear in first tick results");
    assert!(
        cell_result1["skipped"].as_bool().unwrap(),
        "CellSuspend must skip the first tick"
    );

    let get_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/scenarios/{scenario_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        get_resp.status(),
        StatusCode::NOT_FOUND,
        "CellSuspend must remove itself after expiration"
    );

    let (tick2_status, tick2_body) = post_tick(&app).await;
    assert_eq!(
        tick2_status,
        StatusCode::OK,
        "second tick must succeed: {tick2_body}"
    );
    let results2 = tick2_body["results"].as_array().unwrap();
    let cell_result2 = results2
        .iter()
        .find(|r| r["cell_id"].as_str() == Some(&cell_id))
        .expect("cell must appear in second tick results");
    assert!(
        !cell_result2["skipped"].as_bool().unwrap(),
        "CellSuspend must recover before the second tick"
    );
    assert!(
        cell_result2["status"].as_str().unwrap().contains("Ok"),
        "recovered cell must execute successfully"
    );
}

/// FuelReduction with factor=0.0 → 1 fuel unit → cell fails due to fuel exhaustion.
#[tokio::test]
async fn test_fuel_reduction_scenario() {
    let app = make_app();
    let module_id = upload_module(&app).await;
    let cell_id = create_cell(&app, &module_id).await;

    // factor=0.0 → max(1_000_000_000 * 0.0, 1.0) = 1 fuel unit, guaranteed exhaustion.
    let (reg_status, _) = post_scenario(
        &app,
        serde_json::json!({
            "kind": "FuelReduction",
            "cell_id": cell_id,
            "factor": 0.0
        }),
    )
    .await;
    assert_eq!(
        reg_status,
        StatusCode::CREATED,
        "FuelReduction scenario must register"
    );

    let (tick_status, tick_body) = post_tick(&app).await;
    assert_eq!(
        tick_status,
        StatusCode::OK,
        "tick must succeed even when a cell is fuel-exhausted: {tick_body}"
    );

    let results = tick_body["results"].as_array().unwrap();
    let cell_result = results
        .iter()
        .find(|r| r["cell_id"].as_str() == Some(&cell_id))
        .expect("cell must appear in tick results");
    let status = cell_result["status"].as_str().unwrap();
    assert!(
        !status.contains("Ok"),
        "fuel-exhausted cell must not report status Ok (got {status:?})"
    );
}
