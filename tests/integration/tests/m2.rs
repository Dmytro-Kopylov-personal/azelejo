//! M2 integration tests — SQLite-backed state and cell persistence.
//!
//! Each test:
//!   - creates its own isolated temp DB file (no shared state between tests)
//!   - exercises exactly one observable behaviour
//!   - is synchronous at the DB level (rusqlite is sync; async wrappers are thin)
//!
//! The key property under test is **persistence**: data committed to a
//! `SqliteStateStore` or `SqliteCellRegistry` survives store re-creation
//! when the same DB file path is reused.

use azulejos_core::cell::{Cell, CellStatus};
use azulejos_core::error::AzulejosError;
use azulejos_core::graph::NodeRole;
use azulejos_core::ids::{CellId, ModuleId, TransitionId};
use azulejos_core::policy::Policy;
use azulejos_core::state::{PatchOp, StatePatch, StateValue};
use rusqlite::Connection;
use state_store::schema::apply_schema;
use state_store::{CellRegistry, SqliteCellRegistry, SqliteStateStore, StateStore};
use std::sync::{Arc, Mutex};

// ── helpers ───────────────────────────────────────────────────────────────────

/// Open a fresh SQLite connection at `path`, apply the schema, and wrap it
/// for use with `SqliteStateStore` / `SqliteCellRegistry`.
fn open_conn(path: &str) -> Arc<Mutex<Connection>> {
    let conn = Connection::open(path).unwrap();
    apply_schema(&conn).unwrap();
    Arc::new(Mutex::new(conn))
}

fn make_cell() -> Cell {
    Cell {
        id: CellId::new(),
        module_id: ModuleId("a".repeat(64)),
        policy: Policy::default_worker().unwrap(),
        role: NodeRole::Worker,
        status: CellStatus::Idle,
    }
}

fn set_patch(key: &str, value: StateValue) -> StatePatch {
    StatePatch {
        ops: vec![PatchOp::Set {
            key: key.to_string(),
            value,
        }],
    }
}

fn delete_patch(key: &str) -> StatePatch {
    StatePatch {
        ops: vec![PatchOp::Delete {
            key: key.to_string(),
        }],
    }
}

// ── state store tests ─────────────────────────────────────────────────────────

/// Committing a patch at revision 0 returns the new revision 1.
#[tokio::test]
async fn test_sqlite_state_commit_increments_revision() {
    let tmp = tempfile::NamedTempFile::new().unwrap();
    let path = tmp.path().to_str().unwrap();
    let conn = open_conn(path);
    let store = SqliteStateStore::new(Arc::clone(&conn));
    let cell_id = CellId::new();

    let new_rev = store
        .commit(
            &cell_id,
            set_patch("k", StateValue::Int(1)),
            0,
            TransitionId::new(),
        )
        .await
        .unwrap();

    assert_eq!(new_rev, 1);
}

/// After committing `Set { key: "x", value: Text("hello") }`, `load()` returns
/// the correct data and revision.
#[tokio::test]
async fn test_sqlite_state_load_reflects_committed_patch() {
    let tmp = tempfile::NamedTempFile::new().unwrap();
    let path = tmp.path().to_str().unwrap();
    let conn = open_conn(path);
    let store = SqliteStateStore::new(Arc::clone(&conn));
    let cell_id = CellId::new();

    store
        .commit(
            &cell_id,
            set_patch("x", StateValue::Text("hello".to_string())),
            0,
            TransitionId::new(),
        )
        .await
        .unwrap();

    let state = store.load(&cell_id).await.unwrap();

    assert_eq!(state.revision, 1);
    assert_eq!(state.data["x"], StateValue::Text("hello".to_string()));
}

/// A second commit using the same (now-stale) expected_revision fails with
/// `RevisionConflict { expected: 0, actual: 1 }`.
#[tokio::test]
async fn test_sqlite_state_occ_conflict_returns_error() {
    let tmp = tempfile::NamedTempFile::new().unwrap();
    let path = tmp.path().to_str().unwrap();
    let conn = open_conn(path);
    let store = SqliteStateStore::new(Arc::clone(&conn));
    let cell_id = CellId::new();

    // First commit succeeds, revision advances to 1.
    store
        .commit(
            &cell_id,
            set_patch("k", StateValue::Int(1)),
            0,
            TransitionId::new(),
        )
        .await
        .unwrap();

    // Second commit with the same expected_revision must fail.
    let err = store
        .commit(
            &cell_id,
            set_patch("k", StateValue::Int(2)),
            0,
            TransitionId::new(),
        )
        .await
        .unwrap_err();

    assert!(
        matches!(
            err,
            AzulejosError::RevisionConflict {
                expected: 0,
                actual: 1
            }
        ),
        "expected RevisionConflict {{ expected: 0, actual: 1 }}, got: {err:?}"
    );
}

/// After three sequential commits, `history()` returns a vec of length 3
/// with revisions [1, 2, 3] in ascending order.
#[tokio::test]
async fn test_sqlite_state_history_returns_revisions_in_order() {
    let tmp = tempfile::NamedTempFile::new().unwrap();
    let path = tmp.path().to_str().unwrap();
    let conn = open_conn(path);
    let store = SqliteStateStore::new(Arc::clone(&conn));
    let cell_id = CellId::new();

    for rev in 0u64..3 {
        store
            .commit(
                &cell_id,
                set_patch("k", StateValue::Int(rev as i64)),
                rev,
                TransitionId::new(),
            )
            .await
            .unwrap();
    }

    let history = store.history(&cell_id).await.unwrap();

    assert_eq!(history.len(), 3);
    let revisions: Vec<u64> = history.iter().map(|r| r.revision).collect();
    assert_eq!(revisions, vec![1, 2, 3]);
}

/// Data committed to a store survives store (and connection) re-creation when
/// the same DB file path is reused.
#[tokio::test]
async fn test_sqlite_state_survives_store_recreation() {
    let tmp = tempfile::NamedTempFile::new().unwrap();
    let path = tmp.path().to_str().unwrap().to_string();
    let cell_id = CellId::new();

    // ── first lifetime ────────────────────────────────────────────────────────
    {
        let conn = open_conn(&path);
        let store = SqliteStateStore::new(conn);
        store
            .commit(
                &cell_id,
                set_patch("persisted", StateValue::Text("yes".to_string())),
                0,
                TransitionId::new(),
            )
            .await
            .unwrap();
    } // store and conn dropped here

    // ── second lifetime ───────────────────────────────────────────────────────
    let conn2 = open_conn(&path);
    let store2 = SqliteStateStore::new(conn2);
    let state = store2.load(&cell_id).await.unwrap();

    assert_eq!(state.data["persisted"], StateValue::Text("yes".to_string()));
    assert_eq!(state.revision, 1);
}

// ── cell registry tests ───────────────────────────────────────────────────────

/// A registered cell is retrievable after the registry (and connection) are
/// dropped and a new registry is opened on the same DB file.
#[tokio::test]
async fn test_sqlite_cell_registry_persists_across_recreation() {
    let tmp = tempfile::NamedTempFile::new().unwrap();
    let path = tmp.path().to_str().unwrap().to_string();
    let cell = make_cell();
    let cell_id = cell.id.clone();

    // ── first lifetime ────────────────────────────────────────────────────────
    {
        let conn = open_conn(&path);
        let registry = SqliteCellRegistry::new(conn);
        registry.register(cell).await.unwrap();
    } // registry and conn dropped here

    // ── second lifetime ───────────────────────────────────────────────────────
    let conn2 = open_conn(&path);
    let registry2 = SqliteCellRegistry::new(conn2);
    let found = registry2.get(&cell_id).await.unwrap();

    assert_eq!(found.id, cell_id);
}

/// `try_claim_running` succeeds when idle, fails when already running, and
/// succeeds again after the status is reset to idle.
#[tokio::test]
async fn test_sqlite_cell_try_claim_running_prevents_double_invoke() {
    let tmp = tempfile::NamedTempFile::new().unwrap();
    let path = tmp.path().to_str().unwrap();
    let conn = open_conn(path);
    let registry = SqliteCellRegistry::new(Arc::clone(&conn));
    let cell = make_cell();
    let cell_id = cell.id.clone();

    registry.register(cell).await.unwrap();

    // First claim: cell is Idle → succeeds.
    registry.try_claim_running(&cell_id).await.unwrap();

    // Second claim: cell is Running → must fail.
    let err = registry.try_claim_running(&cell_id).await.unwrap_err();
    assert!(
        matches!(err, AzulejosError::CellNotIdle(_)),
        "expected CellNotIdle, got: {err:?}"
    );

    // Reset to Idle.
    registry
        .update_status(&cell_id, CellStatus::Idle)
        .await
        .unwrap();

    // Third claim: cell is Idle again → succeeds.
    registry.try_claim_running(&cell_id).await.unwrap();
}

/// A `Delete` patch op removes the key so that `load()` no longer contains it.
#[tokio::test]
async fn test_sqlite_state_delete_op_removes_key() {
    let tmp = tempfile::NamedTempFile::new().unwrap();
    let path = tmp.path().to_str().unwrap();
    let conn = open_conn(path);
    let store = SqliteStateStore::new(Arc::clone(&conn));
    let cell_id = CellId::new();

    // Set key "x".
    store
        .commit(
            &cell_id,
            set_patch("x", StateValue::Int(1)),
            0,
            TransitionId::new(),
        )
        .await
        .unwrap();

    // Delete key "x".
    store
        .commit(&cell_id, delete_patch("x"), 1, TransitionId::new())
        .await
        .unwrap();

    let state = store.load(&cell_id).await.unwrap();

    assert!(
        !state.data.contains_key("x"),
        "key 'x' should have been deleted"
    );
}
