use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use tokio::sync::Mutex;

use audit::AuditLog;
use graph::GraphStore;
use messaging::MessagingLayer;
use runtime::module_store::ModuleStore;
use runtime::WasmRuntime;
use state_store::{CellRegistry, StateStore};

use crate::snapshot_store::SnapshotStore;

/// Shared application state threaded through all axum handlers.
pub struct AppState {
    pub runtime: Arc<dyn WasmRuntime>,
    pub state_store: Arc<dyn StateStore>,
    pub module_store: Arc<dyn ModuleStore>,
    pub cell_registry: Arc<dyn CellRegistry>,
    pub graph: Arc<dyn GraphStore>,
    pub messaging: Arc<dyn MessagingLayer>,
    pub audit: Arc<dyn AuditLog>,
    pub policy_engine: Arc<dyn policy::PolicyEngine>,
    /// Monotonically incrementing global epoch counter.
    /// Each `POST /tick` atomically increments this and executes all idle cells
    /// in topological order for that epoch.
    pub epoch: Arc<AtomicU64>,
    /// Serialises concurrent tick requests: only one tick epoch may be in-flight
    /// at a time. Prevents interleaved execution and double-counting of cells.
    /// Also acquired by snapshot take/restore to ensure consistent state.
    pub tick_lock: Arc<Mutex<()>>,
    /// In-memory store for point-in-time runtime snapshots.
    pub snapshot_store: Arc<dyn SnapshotStore>,
}
