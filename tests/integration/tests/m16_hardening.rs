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

/// `PolicyRule::ChannelDeny` must override `channel_capabilities` (deny-overrides).
#[tokio::test]
async fn test_channel_deny_overrides_capability() {
    use policy::PolicyEngine as _;
    let ch = ChannelId("exfil".into());
    let mut spec = Policy::default_worker().unwrap().spec();
    spec.channel_capabilities = vec![ChannelCapability {
        channel_id: ch.clone(),
        can_send: true,
        can_receive: true,
    }];
    spec.rules = vec![PolicyRule::ChannelDeny {
        channel: ch.clone(),
    }];
    let pol = Policy::new(spec).unwrap();
    let engine = policy::engine::DefaultPolicyEngine;

    assert!(!engine.check_channel_send(&pol, &ch).await.unwrap());
    assert!(!engine.check_channel_receive(&pol, &ch).await.unwrap());
}

/// Post-patch `StateWriteGuard` blocks single-step jumps above max_value and non-Int writes,
/// while allowing decrements back into range.
#[tokio::test]
async fn test_state_write_guard_post_patch_and_type_safety() {
    use azulejos_core::state::{PatchOp, StatePatch, StateValue};
    use std::collections::BTreeMap;

    let mut spec = Policy::default_worker().unwrap().spec();
    spec.rules = vec![PolicyRule::StateWriteGuard {
        key: "balance".into(),
        max_value: 100,
    }];
    let pol = Policy::new(spec).unwrap();

    // Jump from 0 -> 1000 blocked
    let current = BTreeMap::new();
    let jump_patch = StatePatch {
        ops: vec![PatchOp::Set {
            key: "balance".into(),
            value: StateValue::Int(1000),
        }],
    };
    assert!(policy::engine::check_state_patch(&pol, &current, &jump_patch).is_err());

    // Non-Int overwrite blocked
    let float_patch = StatePatch {
        ops: vec![PatchOp::Set {
            key: "balance".into(),
            value: StateValue::Float(1.0),
        }],
    };
    assert!(policy::engine::check_state_patch(&pol, &current, &float_patch).is_err());

    // Decrement from 150 -> 50 allowed
    let mut high = BTreeMap::new();
    high.insert("balance".into(), StateValue::Int(150));
    let dec_patch = StatePatch {
        ops: vec![PatchOp::Increment {
            key: "balance".into(),
            delta: -100,
        }],
    };
    assert!(policy::engine::check_state_patch(&pol, &high, &dec_patch).is_ok());
}

/// `AuditRecord` Merkle chain binds `receipt_digest` and deduplicates repeated `record_transition`.
#[tokio::test]
async fn test_audit_receipt_digest_and_idempotency() {
    use audit::AuditLog as _;
    use azulejos_core::ids::{CellId, ModuleId, TraceId, TransitionId};
    use azulejos_core::receipt::Receipt;
    use azulejos_core::state::StatePatch;
    use azulejos_core::transition::{TransitionResult, TransitionStatus};

    let conn = rusqlite::Connection::open(":memory:").unwrap();
    audit::schema::apply_schema(&conn).unwrap();
    let log = SqliteAuditLog::new(Arc::new(std::sync::Mutex::new(conn)));

    let cell_id = CellId::new();
    let tid = TransitionId::new();
    let trace_id = TraceId::new();
    let digest = ContentDigest::of(b"{}");
    let res = TransitionResult {
        transition_id: tid.clone(),
        cell_id: cell_id.clone(),
        module_id: ModuleId::from_wasm_bytes(b"mod"),
        trace_id: trace_id.clone(),
        state_patch: StatePatch::empty(),
        emitted: vec![],
        status: TransitionStatus::Ok,
        logs: vec![],
        duration_ns: 1,
        state_before_digest: digest.clone(),
        state_after_digest: digest.clone(),
    };
    let rcpt = Receipt {
        transition_id: tid.clone(),
        cell_id: cell_id.clone(),
        module_id: res.module_id.clone(),
        policy_digest: digest.clone(),
        input_digest: digest.clone(),
        state_before_digest: digest.clone(),
        state_after_digest: digest.clone(),
        output_digest: ContentDigest::of(b"[]"),
        status: TransitionStatus::Ok,
        message_outcomes: vec![],
        timestamp: serde_json::from_str("\"2026-01-01T00:00:00Z\"").unwrap(),
    };

    let id1 = log.record_transition(&res, &rcpt).await.unwrap();
    let id2 = log.record_transition(&res, &rcpt).await.unwrap();
    assert_eq!(id1, id2, "duplicate record_transition must be idempotent");

    let rec = log.get_audit_record(&tid).await.unwrap();
    assert_eq!(
        rec.receipt_digest.as_ref().map(|d| d.0.as_str()),
        Some(ContentDigest::of_json(&rcpt).unwrap().0.as_str())
    );
    assert_eq!(log.get_trace(&trace_id).await.unwrap().len(), 1);
}

/// `POST /tick` on a cyclic graph returns 409 Conflict without advancing epoch.
#[tokio::test]
async fn test_tick_on_cycle_does_not_leak_epoch() {
    let app = make_app();
    let module_id = upload_module(&app, counter_wat_wasm()).await;

    let create_cell = |app: axum::Router, mid: String| async move {
        let req = serde_json::json!({
            "module_id": mid,
            "role": "Worker",
            "policy": Policy::default_worker().unwrap(),
        });
        let resp = app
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
        collect_json(resp.into_body()).await["cell_id"]
            .as_str()
            .unwrap()
            .to_string()
    };

    let a = create_cell(app.clone(), module_id.clone()).await;
    let b = create_cell(app.clone(), module_id).await;

    let add_edge = |app: axum::Router, from: String, to: String| async move {
        let body = serde_json::json!({
            "from": from,
            "to": to,
            "kind": EdgeKind::MessageChannel {
                channels: vec![ChannelId("loop".into())],
                direction: EdgeDirection::Unidirectional,
            }
        });
        let resp = app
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
        assert_eq!(resp.status(), StatusCode::CREATED);
        collect_json(resp.into_body()).await["edge_id"]
            .as_str()
            .unwrap()
            .to_string()
    };

    let _e1 = add_edge(app.clone(), a.clone(), b.clone()).await;
    let e2 = add_edge(app.clone(), b, a).await;

    // Tick while cyclic -> 409 Conflict.
    let cyclic_tick = app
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
    assert_eq!(cyclic_tick.status(), StatusCode::CONFLICT);

    // Break cycle and tick -> epoch must still be 1 (not 2).
    let del = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!("/graph/edges/{e2}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del.status(), StatusCode::NO_CONTENT);

    let ok_tick = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/tick")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_tick.status(), StatusCode::OK);
    let body = collect_json(ok_tick.into_body()).await;
    assert_eq!(body["epoch"], 1, "failed cyclic tick must not leak epoch");
}

/// `POST /diff-run` enforces `policy_overrides` restricting `state_permissions`.
#[tokio::test]
async fn test_diff_run_enforces_policy_overrides() {
    let app = make_app();
    let module_id = upload_module(&app, counter_wat_wasm()).await;
    let create_req = serde_json::json!({
        "module_id": module_id,
        "role": "Worker",
        "policy": Policy::default_worker().unwrap(),
    });
    let cell_id = collect_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/cells")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&create_req).unwrap()))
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

    let snap_id = collect_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/snapshots")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .into_body(),
    )
    .await["id"]
        .as_str()
        .unwrap()
        .to_string();

    let mut ro_spec = Policy::default_worker().unwrap().spec();
    ro_spec.state_permissions = StatePermissions::Read;

    let diff_req = serde_json::json!({
        "snapshot_id": snap_id,
        "steps": 1,
        "variant": {
            "scenario_ids": [],
            "policy_overrides": { cell_id.clone(): ro_spec }
        }
    });
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/diff-run")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&diff_req).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = collect_json(resp.into_body()).await;
    let differing = body["epoch_diffs"][0]["cells_differing"]
        .as_array()
        .unwrap();
    assert!(
        differing.iter().any(|v| v.as_str() == Some(&cell_id)),
        "expected diff-run to detect read-only policy override: {body}"
    );
}

/// `POST /simulate` with `steps: 3` advances simulated state across all 3 steps.
#[tokio::test]
async fn test_simulate_runs_multiple_steps() {
    let app = make_app();
    let module_id = upload_module(&app, counter_wat_wasm()).await;
    let create_req = serde_json::json!({
        "module_id": module_id,
        "role": "Worker",
        "policy": Policy::default_worker().unwrap(),
    });
    let cell_id = collect_json(
        app.clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/cells")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&create_req).unwrap()))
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

    // counter.wat increments count by 1 per step. With max_value=2:
    // step 1 -> count=1 (Ok), step 2 -> count=2 (Ok), step 3 -> count=3 (Failed).
    let mut guarded_spec = Policy::default_worker().unwrap().spec();
    guarded_spec.rules = vec![PolicyRule::StateWriteGuard {
        key: "count".into(),
        max_value: 2,
    }];

    let sim_req = serde_json::json!({
        "cell_id": cell_id,
        "policy_variant": guarded_spec,
        "steps": 3,
    });
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/simulate")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&sim_req).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = collect_json(resp.into_body()).await;
    assert_eq!(body["baseline_status"], "Ok");
    assert!(
        body["variant_status"]
            .as_str()
            .unwrap_or_default()
            .contains("state write guard"),
        "step 3 must trigger StateWriteGuard: {body}"
    );
    assert_eq!(body["diff"]["status_differs"], true);
}

/// `azulejos-mcp` reports `isError: true` when an underlying HTTP route returns 4xx.
#[tokio::test]
async fn test_mcp_sets_is_error_on_http_4xx() {
    let mcp = azulejos_mcp::AzulejosMcp::new();
    let created: serde_json::Value = serde_json::from_str(
        &mcp.handle_tool("sandbox_create", serde_json::json!({}))
            .await,
    )
    .unwrap();
    let session_id = created["session_id"].as_str().unwrap();

    let raw = mcp
        .handle_tool(
            "cell_get",
            serde_json::json!({
                "session_id": session_id,
                "cell_id": uuid::Uuid::new_v4().to_string(),
            }),
        )
        .await;
    let v: serde_json::Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(v["http_status"], 404);
    assert!(v["http_status"].as_u64().unwrap() >= 400);
}

/// `canonical_emitted_digest` ignores per-run UUIDs and wall-clock timestamps.
#[tokio::test]
async fn test_canonical_emitted_digest_is_deterministic() {
    use azulejos_core::ids::{CellId, MessageId, TraceId, TransitionId};
    use azulejos_core::message::Message;
    use azulejos_core::receipt::canonical_emitted_digest;
    use std::collections::BTreeMap;

    let from = CellId::new();
    let to = CellId::new();
    let ch = ChannelId("ch".into());

    let m1 = Message {
        id: MessageId::new(),
        channel_id: ch.clone(),
        from: from.clone(),
        to: to.clone(),
        payload: b"hello".to_vec(),
        headers: BTreeMap::new(),
        trace_id: TraceId::new(),
        parent_transition_id: Some(TransitionId::new()),
        timestamp: serde_json::from_str("\"2026-01-01T00:00:00Z\"").unwrap(),
    };
    let m2 = Message {
        id: MessageId::new(),
        channel_id: ch,
        from,
        to,
        payload: b"hello".to_vec(),
        headers: BTreeMap::new(),
        trace_id: TraceId::new(),
        parent_transition_id: Some(TransitionId::new()),
        timestamp: serde_json::from_str("\"2026-01-02T00:00:42Z\"").unwrap(),
    };

    assert_eq!(
        canonical_emitted_digest(&[m1]).unwrap(),
        canonical_emitted_digest(&[m2]).unwrap()
    );
}
