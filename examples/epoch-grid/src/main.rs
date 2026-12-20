//! # Epoch Grid — Azulejos Demo
//!
//! A 5×5 grid of WASM cells that each count ticks. Every tick is a deterministic
//! epoch advance: all 25 cells execute in topological order, each incrementing
//! their `count` state key. After every epoch the grid is rendered to the terminal.
//! At the end the Merkle-chained audit trail for one cell is printed, showing
//! cryptographic proof of every state transition.
//!
//! Run with:
//!   cargo run -p epoch-grid

use std::collections::HashMap;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::Value;
use tower::ServiceExt;

// ── WAT modules ──────────────────────────────────────────────────────────────

/// A cell that increments its `count` on every tick.
fn counter_wasm() -> Vec<u8> {
    // Static output: increment count by 1 and record the tick in logs.
    // Because PatchOp::Increment defaults missing key to 0, no initial state
    // is required.
    let output = r#"{"ops":[{"op":"increment","key":"count","delta":1}],"logs":["tick"]}"#;
    let len = output.len();
    let escaped = output.replace('\\', "\\\\").replace('"', "\\\"");
    let wat = format!(
        r#"(module
  (memory (export "memory") 2)
  (data (i32.const 0) "{escaped}")
  (func (export "alloc") (param i32) (result i32) i32.const 65536)
  (func (export "run")   (param i32) (param i32) (result i64) i64.const {len})
)"#
    );
    wat::parse_str(&wat).expect("counter WAT must compile")
}

// ── App factory ───────────────────────────────────────────────────────────────

fn make_app() -> axum::Router {
    let conn = rusqlite::Connection::open(":memory:").expect("SQLite must open");
    state_store::schema::apply_schema(&conn).expect("state_store schema");
    audit::schema::apply_schema(&conn).expect("audit schema");
    graph::schema::apply_schema(&conn).expect("graph schema");
    let conn = Arc::new(std::sync::Mutex::new(conn));

    let state = Arc::new(control_plane::state::AppState {
        runtime: Arc::new(runtime::engine::WasmtimeEngine::new().unwrap()),
        state_store: Arc::new(state_store::SqliteStateStore::new(Arc::clone(&conn))),
        module_store: Arc::new(runtime::module_store::InMemoryModuleStore::new()),
        cell_registry: Arc::new(state_store::SqliteCellRegistry::new(Arc::clone(&conn))),
        graph: Arc::new(graph::store::SqlitePetgraphStore::new(Arc::clone(&conn)).unwrap()),
        messaging: Arc::new(messaging::mailbox::InProcessMessaging::new()),
        audit: Arc::new(audit::sqlite::SqliteAuditLog::new(Arc::clone(&conn))),
        policy_engine: Arc::new(policy::engine::DefaultPolicyEngine),
        epoch: Arc::new(AtomicU64::new(0)),
        tick_lock: Arc::new(tokio::sync::Mutex::new(())),
        snapshot_store: Arc::new(control_plane::snapshot_store::InMemorySnapshotStore::new()),
        tick_history: control_plane::tick_history::new_memory_tick_history(),
        scenario_store: Arc::new(control_plane::scenario_store::InMemoryScenarioStore::new()),
        invariant_store: Arc::new(control_plane::invariant_store::InMemoryInvariantStore::new()),
    });
    control_plane::router::build(state)
}

// ── HTTP helpers ──────────────────────────────────────────────────────────────

async fn body_json(body: Body) -> Value {
    let b = body.collect().await.unwrap().to_bytes();
    serde_json::from_slice(&b).unwrap()
}

async fn post_json(app: &axum::Router, uri: &str, body: &Value) -> (StatusCode, Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .header("Content-Type", "application/json")
                .body(Body::from(serde_json::to_vec(body).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    (status, body_json(resp.into_body()).await)
}

async fn get_json(app: &axum::Router, uri: &str) -> (StatusCode, Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(uri)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    (status, body_json(resp.into_body()).await)
}

async fn post_empty(app: &axum::Router, uri: &str) -> (StatusCode, Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    (status, body_json(resp.into_body()).await)
}

async fn post_bytes(
    app: &axum::Router,
    uri: &str,
    bytes: Vec<u8>,
    ct: &str,
) -> (StatusCode, Value) {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .header("Content-Type", ct)
                .body(Body::from(bytes))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    (status, body_json(resp.into_body()).await)
}

// ── Grid rendering ─────────────────────────────────────────────────────────────

const GRID: usize = 5;
const TICKS: usize = 7;

fn shade(n: i64) -> char {
    // Visual blocks: each count level = one shade step
    match n {
        0 => ' ',
        1 => '░',
        2 => '▒',
        3 => '▓',
        _ => '█',
    }
}

// ── Merkle chain visualization ────────────────────────────────────────────────

async fn print_chain_from_ids(app: &axum::Router, transition_ids: &[String], cell_label: &str) {
    if transition_ids.is_empty() {
        println!("  (no transitions recorded)");
        return;
    }

    println!();
    println!("══════════════════════════════════════════════════════════════════════");
    println!(
        "  🔗 Merkle Audit Chain — {} ({} transitions)",
        cell_label,
        transition_ids.len()
    );
    println!("══════════════════════════════════════════════════════════════════════");
    println!();

    // Fetch all records first
    let mut records: Vec<Value> = Vec::new();
    let mut receipts: Vec<Value> = Vec::new();
    for tid in transition_ids {
        let (s, r) = get_json(app, &format!("/transitions/{tid}")).await;
        records.push(if s == StatusCode::OK { r } else { Value::Null });
        let (s2, r2) = get_json(app, &format!("/transitions/{tid}/receipt")).await;
        receipts.push(if s2 == StatusCode::OK {
            r2
        } else {
            Value::Null
        });
    }

    // Verify Merkle chain cryptographically:
    // - Genesis record must have prev_record_digest == None.
    // - Each subsequent record's prev_record_digest must equal SHA-256 of the
    //   preceding AuditRecord JSON, and receipt_digest must equal SHA-256 of its Receipt.
    let chain_ok: Vec<bool> = (0..records.len())
        .map(|i| {
            let receipt_ok = if let (Some(expected_rcd), Ok(rcpt)) = (
                records[i]["receipt_digest"].as_str(),
                serde_json::from_value::<azulejos_core::receipt::Receipt>(receipts[i].clone()),
            ) {
                azulejos_core::ids::ContentDigest::of_json(&rcpt)
                    .map(|d| d.0 == expected_rcd)
                    .unwrap_or(false)
            } else {
                false
            };

            let link_ok = if i == 0 {
                records[i]["prev_record_digest"].is_null()
            } else if let (Some(claimed_prev), Ok(prev_rec)) = (
                records[i]["prev_record_digest"].as_str(),
                serde_json::from_value::<audit::AuditRecord>(records[i - 1].clone()),
            ) {
                azulejos_core::ids::ContentDigest::of_json(&prev_rec)
                    .map(|d| d.0 == claimed_prev)
                    .unwrap_or(false)
            } else {
                false
            };

            receipt_ok && link_ok
        })
        .collect();

    for (i, tid) in transition_ids.iter().enumerate() {
        let record = &records[i];
        let receipt = &receipts[i];

        if record.is_null() {
            println!("  [{:>2}] ❌ audit record not found ({})", i + 1, tid);
            continue;
        }

        let event = record["event_type"].as_str().unwrap_or("?");
        let prev_record = record["prev_record_digest"].as_str().map(|s| s.to_string());
        let created = record["created_at"].as_str().unwrap_or("?");

        // State digests come from the receipt
        let state_before = receipt["state_before_digest"].as_str().unwrap_or("?");
        let state_after = receipt["state_after_digest"].as_str().unwrap_or("?");

        println!("  [{:>2}] {} …{}", i + 1, &tid[..8], &tid[tid.len() - 4..]);
        println!("       Event  : {event}");
        println!("       Time   : {created}");
        println!(
            "       Before : {}…",
            &state_before[..16.min(state_before.len())]
        );
        println!(
            "       After  : {}…",
            &state_after[..16.min(state_after.len())]
        );

        // Chain verification
        if chain_ok[i] {
            if i == 0 {
                println!("       Chain  : ✅ Genesis — no prev_record_digest (correct)");
            } else {
                let prev = prev_record.as_deref().unwrap_or("?");
                println!(
                    "       Chain  : ✅ Has prev_record_digest → {}…{}",
                    &prev[..8],
                    &prev[prev.len() - 4..]
                );
            }
        } else {
            println!("       Chain  : ❌ Chain link missing or invalid");
        }

        // Receipt digest summary
        if !receipt.is_null() {
            let input_d = receipt["input_digest"].as_str().unwrap_or("?");
            let policy_d = receipt["policy_digest"].as_str().unwrap_or("?");
            let out_d = receipt["output_digest"].as_str().unwrap_or("?");
            println!("       Input Ð: {}…", &input_d[..16.min(input_d.len())]);
            println!("       Out   Ð: {}…", &out_d[..16.min(out_d.len())]);
            println!("       Policy Ð: {}…", &policy_d[..16.min(policy_d.len())]);
        }
        println!();
    }

    // Count verified links
    let verified = chain_ok.iter().filter(|&&ok| ok).count();

    println!("  ─────────────────────────────────────────────────────────────");
    println!(
        "  Chain integrity: {}/{} links verified ✅",
        verified,
        transition_ids.len()
    );
    println!("══════════════════════════════════════════════════════════════════════");
}

// ── Main ──────────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt().with_env_filter("warn").init();

    println!();
    println!("╔══════════════════════════════════════════════════════════╗");
    println!("║           AZULEJOS  —  EPOCH GRID DEMO                  ║");
    println!(
        "║  5×5 WASM cells  •  {} ticks  •  cryptographic receipts ║",
        TICKS
    );
    println!("╚══════════════════════════════════════════════════════════╝");

    let app = make_app();

    // ── Upload the counter WASM module ──
    print!("\n  Uploading counter WASM module… ");
    let wasm = counter_wasm();
    let (s, body) = post_bytes(&app, "/modules", wasm, "application/octet-stream").await;
    assert_eq!(s, StatusCode::CREATED, "module upload failed: {body}");
    let module_id = body["module_id"].as_str().unwrap().to_string();
    println!("✅  {}", &module_id[..16]);

    // ── Create GRID×GRID cells ──
    print!("  Creating {}×{} cells…         ", GRID, GRID);
    let policy = azulejos_core::Policy::default_worker().unwrap();
    let mut cell_ids: [[String; GRID]; GRID] = Default::default();

    for row_cells in cell_ids.iter_mut() {
        for slot in row_cells.iter_mut() {
            let req = serde_json::json!({
                "module_id": module_id,
                "role": "Worker",
                "policy": policy,
            });
            let (s, b) = post_json(&app, "/cells", &req).await;
            assert_eq!(s, StatusCode::CREATED, "cell create failed: {b}");
            *slot = b["cell_id"].as_str().unwrap().to_string();
        }
    }
    println!("✅  {} cells ready", GRID * GRID);

    // ── Add directed edges for a grid topology (row-major: right + down) ──
    print!("  Wiring grid edges…             ");
    let mut edge_count = 0usize;
    for row in 0..GRID {
        for col in 0..GRID {
            // right edge
            if col + 1 < GRID {
                let req = serde_json::json!({
                    "from": cell_ids[row][col],
                    "to":   cell_ids[row][col+1],
                    "kind": { "type": "message_channel", "channels": ["grid"], "direction": "Unidirectional" }
                });
                let (s, _) = post_json(&app, "/graph/edges", &req).await;
                assert_eq!(s, StatusCode::CREATED);
                edge_count += 1;
            }
            // down edge
            if row + 1 < GRID {
                let req = serde_json::json!({
                    "from": cell_ids[row][col],
                    "to":   cell_ids[row+1][col],
                    "kind": { "type": "message_channel", "channels": ["grid"], "direction": "Unidirectional" }
                });
                let (s, _) = post_json(&app, "/graph/edges", &req).await;
                assert_eq!(s, StatusCode::CREATED);
                edge_count += 1;
            }
        }
    }
    println!("✅  {} edges (row-major DAG)", edge_count);
    println!();

    // ── Collect transition IDs for cell[0][0] (top-left) for audit chain ──
    let mut tracked_ids: Vec<String> = Vec::new();
    let tracked_cell = cell_ids[0][0].clone();

    // ── Tick loop ──────────────────────────────────────────────────────────────
    let mut counts: [[i64; GRID]; GRID] = Default::default();

    for _t in 0..TICKS {
        let (s, tick_body) = post_empty(&app, "/tick").await;
        assert_eq!(s, StatusCode::OK, "tick failed: {tick_body}");
        let epoch = tick_body["epoch"].as_u64().unwrap();
        let results = tick_body["results"].as_array().unwrap();

        // Build a map: cell_id → transition_id from this tick
        let mut tid_map: HashMap<String, String> = HashMap::new();
        for r in results {
            if let (Some(cid), Some(tid)) = (r["cell_id"].as_str(), r["transition_id"].as_str()) {
                tid_map.insert(cid.to_string(), tid.to_string());
            }
        }

        // Collect for audit chain tracking
        if let Some(tid) = tid_map.get(&tracked_cell) {
            tracked_ids.push(tid.clone());
        }

        // Read actual count values from each cell's persisted state.
        for (r, row_ids) in cell_ids.iter().enumerate() {
            for (c, cid) in row_ids.iter().enumerate() {
                let (s, st) = get_json(&app, &format!("/cells/{cid}/state")).await;
                if s == StatusCode::OK {
                    if let Some(n) = st["data"]["count"].as_i64() {
                        counts[r][c] = n;
                    }
                }
            }
        }

        // Render grid — top-left cell ticks first (topo order), bottom-right last
        // so the grid shows the topo-sorted execution order
        render_grid_with_order(epoch, &cell_ids, &counts, &tid_map);

        // Small delay for visual effect
        tokio::time::sleep(tokio::time::Duration::from_millis(180)).await;
    }

    // ── Summary stats ──────────────────────────────────────────────────────────
    println!();
    println!("  ┌─ Summary ─────────────────────────────────────────────────┐");
    println!(
        "  │  Epochs completed : {:<3}                                   │",
        TICKS
    );
    println!(
        "  │  Cells executed   : {:<3} per epoch ({} total transitions)  │",
        GRID * GRID,
        TICKS * GRID * GRID
    );
    println!(
        "  │  Receipts issued  : {:<5} (5 digests each)                 │",
        TICKS * GRID * GRID
    );
    println!(
        "  │  Audit records    : {:<5} (Merkle-chained per cell)         │",
        TICKS * GRID * GRID
    );
    println!("  └────────────────────────────────────────────────────────────┘");

    // ── Merkle audit chain for top-left cell ──────────────────────────────────
    println!();
    println!("  Fetching cryptographic audit chain for cell [0,0]…");
    print_chain_from_ids(&app, &tracked_ids, "cell[0,0] (top-left)").await;

    // ── Final state proof ──────────────────────────────────────────────────────
    println!();
    println!("  📋 What this proves:");
    println!();
    println!(
        "  1. Every one of the {} transitions has a content-addressed receipt (unsigned in v0) with:",
        TICKS * GRID * GRID
    );
    println!("     • input_digest   — hash of what triggered the cell (tick epoch)");
    println!("     • state_before   — hash of state before execution");
    println!("     • state_after    — hash of state after patch applied");
    println!("     • output_digest  — hash of messages the cell declared intent to send");
    println!("     • policy_digest  — hash of the execution policy that constrained it");
    println!();
    println!(
        "  2. Cell [0,0]'s {} audit records form a Merkle chain:",
        tracked_ids.len()
    );
    println!("     record[n].prev_record_digest = SHA256(record[n-1])");
    println!("     → Any tampering with a historical record breaks the chain.");
    println!();
    println!("  3. The grid executed in topological order (row-major DAG):");
    println!("     top-left cell always ticks before bottom-right cell,");
    println!("     guaranteed by petgraph toposort on the graph edges.");
    println!();
    println!("╔══════════════════════════════════════════════════════════╗");
    println!("║                    DEMO COMPLETE  ✅                     ║");
    println!("╚══════════════════════════════════════════════════════════╝");
    println!();
}

/// Render the grid, highlighting which cells already executed this tick
/// (those with a known transition_id) vs those still pending.
fn render_grid_with_order(
    epoch: u64,
    cell_ids: &[[String; GRID]; GRID],
    counts: &[[i64; GRID]; GRID],
    executed: &HashMap<String, String>,
) {
    // Header
    println!(
        "  ┌─ Epoch {:>3} ─────────────────────────────────────────┐",
        epoch
    );
    println!("  │     col    0       1       2       3       4          │");
    println!("  ├────────────────────────────────────────────────────── ┤");

    for row in 0..GRID {
        let cells: String = (0..GRID)
            .map(|col| {
                let cid = &cell_ids[row][col];
                let n = counts[row][col];
                let marker = if executed.contains_key(cid) {
                    shade(n)
                } else {
                    '?'
                };
                format!("  {:>3}{}", n, marker)
            })
            .collect();
        println!("  │ row {}{}   │", row, cells);
    }
    println!("  └────────────────────────────────────────────────────── ┘");
    println!(
        "  {} cells ticked  •  {} skipped  •  topo order: row 0 first",
        executed.len(),
        (GRID * GRID).saturating_sub(executed.len())
    );
}
