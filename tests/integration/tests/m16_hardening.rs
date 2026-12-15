//! M16 integration tests — security, durability, determinism, and policy hardening regressions.

use audit::sqlite::SqliteAuditLog;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use azulejos_core::graph::{EdgeDirection, EdgeKind};
use azulejos_core::ids::{ChannelId, ContentDigest, PolicyId};
use azulejos_core::policy::{ChannelCapability, Policy, PolicyRule, StatePermissions};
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

fn make_app() -> axum::Router {
    let conn = rusqlite::Connection::open(":memory:").expect("SQLite must open");
    state_store::schema::apply_schema(&conn).expect("state_store schema");
    audit::schema::apply_schema(&conn).expect("audit schema");
    graph::schema::apply_schema(&conn).expect("graph schema");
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

fn counter_wat_wasm() -> Vec<u8> {
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../cell-modules/counter.wat");
    wat::parse_file(path).expect("cell-modules/counter.wat must parse")
}

async fn upload_module(app: &axum::Router, wasm: Vec<u8>) -> String {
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
    assert_eq!(resp.status(), StatusCode::CREATED);
    collect_json(resp.into_body()).await["module_id"]
        .as_str()
        .unwrap()
        .to_string()
}

/// `cell-modules/counter.wat` must compile, upload, and increment `count` cleanly.
#[tokio::test]
async fn test_counter_wat_module_executes_cleanly() {
    let app = make_app();
    let module_id = upload_module(&app, counter_wat_wasm()).await;

    let create_req = serde_json::json!({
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
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&create_req).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let cell_id = collect_json(resp.into_body()).await["cell_id"]
        .as_str()
        .unwrap()
        .to_string();

    let tick = app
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
    assert_eq!(tick.status(), StatusCode::OK);

    let st = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/cells/{cell_id}/state"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(st.status(), StatusCode::OK);
    let st_json = collect_json(st.into_body()).await;
    assert_eq!(st_json["data"]["count"], 1);
}

/// After restoring a snapshot, `GET /cells/:id/state/history` must succeed (valid StatePatch JSON).
#[tokio::test]
async fn test_state_history_valid_after_snapshot_restore() {
    let app = make_app();
    let module_id = upload_module(&app, counter_wat_wasm()).await;

    let create_req = serde_json::json!({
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
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&create_req).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    let cell_id = collect_json(resp.into_body()).await["cell_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Advance one tick so revision == 1.
    let _ = app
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

    // Take snapshot and restore it.
    let snap_resp = app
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
    assert_eq!(snap_resp.status(), StatusCode::CREATED);
    let snap_id = collect_json(snap_resp.into_body()).await["id"]
        .as_str()
        .unwrap()
        .to_string();

    let restore_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/snapshots/{snap_id}/restore"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(restore_resp.status(), StatusCode::OK);

    // State history must deserialize cleanly without 500 error.
    let hist_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/cells/{cell_id}/state/history"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(hist_resp.status(), StatusCode::OK);
    let hist = collect_json(hist_resp.into_body()).await;
    assert_eq!(hist.as_array().unwrap().len(), 1);
    assert_eq!(hist[0]["revision"], 1);
}

/// Client-forged `policy.digest` and `policy.id` on `POST /cells` are recomputed canonically.
#[tokio::test]
async fn test_create_cell_recomputes_canonical_policy_digest() {
    let app = make_app();
    let module_id = upload_module(&app, counter_wat_wasm()).await;

    let mut forged = Policy::default_worker().unwrap();
    let real_digest = forged.digest.0.clone();
    forged.id = PolicyId("forged-id".into());
    forged.digest = ContentDigest("forged-digest".into());

    let create_req = serde_json::json!({
        "module_id": module_id,
        "role": "Worker",
        "policy": forged,
    });
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/cells")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&create_req).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let cell_id = collect_json(resp.into_body()).await["cell_id"]
        .as_str()
        .unwrap()
        .to_string();

    let cell_resp = app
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
    let cell = collect_json(cell_resp.into_body()).await;
    assert_eq!(cell["policy"]["digest"], real_digest);
    assert_eq!(cell["policy"]["id"], real_digest);
}

/// `POST /cells/:id/invoke` enforces `StatePermissions::Read` and `StateWriteGuard`.
#[tokio::test]
async fn test_invoke_enforces_state_permissions_and_write_guard() {
    let app = make_app();
    let module_id = upload_module(&app, counter_wat_wasm()).await;

    let mut spec = Policy::default_worker().unwrap().spec();
    spec.state_permissions = StatePermissions::Read;
    let ro_policy = Policy::new(spec).unwrap();

    let create_req = serde_json::json!({
        "module_id": module_id,
        "role": "Worker",
        "policy": ro_policy,
    });
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/cells")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&create_req).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    let cell_id = collect_json(resp.into_body()).await["cell_id"]
        .as_str()
        .unwrap()
        .to_string();

    let inv = app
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
    assert_eq!(inv.status(), StatusCode::OK);
    let body = collect_json(inv.into_body()).await;
    assert!(
        body["transition"]["status"]["Failed"]["reason"]
            .as_str()
            .is_some(),
        "read-only cell invoke must fail write: {body}"
    );

    // Now test StateWriteGuard: initial count=10, max_value=5 => write blocked.
    let mut guard_spec = Policy::default_worker().unwrap().spec();
    guard_spec.rules = vec![PolicyRule::StateWriteGuard {
        key: "count".into(),
        max_value: 5,
    }];
    let guard_req = serde_json::json!({
        "module_id": module_id,
        "role": "Worker",
        "policy": Policy::new(guard_spec).unwrap(),
        "initial_state": { "count": 10 },
    });
    let resp2 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/cells")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&guard_req).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    let cell2_id = collect_json(resp2.into_body()).await["cell_id"]
        .as_str()
        .unwrap()
        .to_string();

    let inv2 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/cells/{cell2_id}/invoke"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let body2 = collect_json(inv2.into_body()).await;
    assert!(
        body2["transition"]["status"]["Failed"]["reason"]
            .as_str()
            .unwrap_or_default()
            .contains("state write guard"),
        "StateWriteGuard must block write when current > max_value: {body2}"
    );
}

/// `POST /messages` enforces sender `check_channel_send` as well as recipient policy.
#[tokio::test]
async fn test_publish_message_enforces_sender_send_policy() {
    let app = make_app();
    let module_id = upload_module(&app, counter_wat_wasm()).await;

    let ch = ChannelId("ch-send-denied".into());
    let mut sender_spec = Policy::default_worker().unwrap().spec();
    sender_spec.channel_capabilities = vec![ChannelCapability {
        channel_id: ch.clone(),
        can_send: false,
        can_receive: true,
    }];

    let sender_req = serde_json::json!({
        "module_id": module_id,
        "role": "Worker",
        "policy": Policy::new(sender_spec).unwrap(),
    });
    let sender_id = collect_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/cells")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&sender_req).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap()
            .into_body(),
    )
    .await["cell_id"]
        .as_str()
        .unwrap()
        .to_string();

    let receiver_req = serde_json::json!({
        "module_id": module_id,
        "role": "Worker",
        "policy": Policy::default_worker().unwrap(),
    });
    let receiver_id = collect_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/cells")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&receiver_req).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap()
            .into_body(),
    )
    .await["cell_id"]
        .as_str()
        .unwrap()
        .to_string();

    let edge_req = serde_json::json!({
        "from": sender_id,
        "to": receiver_id,
        "kind": EdgeKind::MessageChannel {
            channels: vec![ch],
            direction: EdgeDirection::Unidirectional,
        }
    });
    let edge_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/graph/edges")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&edge_req).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(edge_resp.status(), StatusCode::CREATED);

    let msg_req = serde_json::json!({
        "from": sender_id,
        "to": receiver_id,
        "channel": "ch-send-denied",
        "payload": { "hello": "world" },
    });
    let msg_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/messages")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&msg_req).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(msg_resp.status(), StatusCode::FORBIDDEN);
}

/// `POST /scenarios` rejects out-of-range FuelReduction, unbounded MailboxFlood, and 0 remaining_ticks.
#[tokio::test]
async fn test_scenario_validation_rejects_invalid_params() {
    let app = make_app();
    let cid = uuid::Uuid::new_v4().to_string();

    let cases = vec![
        serde_json::json!({ "kind": "FuelReduction", "cell_id": cid, "factor": 1.5 }),
        serde_json::json!({ "kind": "FuelReduction", "cell_id": cid, "factor": -0.1 }),
        serde_json::json!({ "kind": "MailboxFlood", "cell_id": cid, "channel_id": "ch", "count": 0 }),
        serde_json::json!({ "kind": "MailboxFlood", "cell_id": cid, "channel_id": "ch", "count": 100_000 }),
        serde_json::json!({ "kind": "CellFault", "cell_id": cid, "remaining_ticks": 0 }),
        serde_json::json!({ "kind": "CellSuspend", "cell_id": cid, "remaining_ticks": 0 }),
    ];

    for body in cases {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/scenarios")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&body).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "expected 400 for invalid scenario: {body}"
        );
    }
}

/// Blank bearer_token config must reject even `Authorization: Bearer `.
#[tokio::test]
async fn test_blank_bearer_token_never_authenticates() {
    let conn = rusqlite::Connection::open(":memory:").unwrap();
    state_store::schema::apply_schema(&conn).unwrap();
    audit::schema::apply_schema(&conn).unwrap();
    graph::schema::apply_schema(&conn).unwrap();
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
    let app = router::build_with_auth(
        state,
        MutationAuthConfig {
            bearer_token: Some("   ".into()),
        },
    );

    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/tick")
                .header("authorization", "Bearer    ")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

/// Non-WASI host imports are rejected at upload time (consistent with runtime determinism contract).
#[tokio::test]
async fn test_non_wasi_host_import_rejected_at_upload() {
    let app = make_app();
    let wat = r#"(module
  (import "env" "random" (func (result i32)))
  (memory (export "memory") 2)
  (func (export "alloc") (param i32) (result i32) i32.const 65536)
  (func (export "run") (param i32) (param i32) (result i64) i64.const 0)
)"#;
    let wasm = wat::parse_str(wat).expect("WAT must parse");
    let resp = app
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
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

/// `azulejos-mcp` rejects path traversal in `cell_id` arguments.
#[tokio::test]
async fn test_mcp_rejects_cell_id_path_traversal() {
    let mcp = azulejos_mcp::AzulejosMcp::new();
    let created: serde_json::Value = serde_json::from_str(
        &mcp.handle_tool("sandbox_create", serde_json::json!({}))
            .await,
    )
    .unwrap();
    let session_id = created["session_id"].as_str().unwrap();

    let resp: serde_json::Value = serde_json::from_str(
        &mcp.handle_tool(
            "cell_get",
            serde_json::json!({
                "session_id": session_id,
                "cell_id": "../snapshots"
            }),
        )
        .await,
    )
    .unwrap();
    assert!(
        resp["error"]
            .as_str()
            .unwrap_or_default()
            .contains("invalid cell_id"),
        "path traversal cell_id must be rejected: {resp}"
    );
}
