use std::sync::Arc;

use audit::AuditLog;
use graph::GraphStore;
use messaging::MessagingLayer;
use runtime::module_store::ModuleStore;
use runtime::WasmRuntime;
use state_store::{CellRegistry, StateStore};

/// Shared application state threaded through all axum handlers.
pub struct AppState {
    pub runtime: Arc<dyn WasmRuntime>,
    pub state_store: Arc<dyn StateStore>,
    pub module_store: Arc<dyn ModuleStore>,
    pub cell_registry: Arc<dyn CellRegistry>,
    pub graph: Arc<dyn GraphStore>,
    pub messaging: Arc<dyn MessagingLayer>,
    pub audit: Arc<dyn AuditLog>,
}
