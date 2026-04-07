use std::sync::Arc;

use audit::AuditLog;
use azulejos_core::error::Result;
use graph::GraphStore;
use messaging::MessagingLayer;
use runtime::WasmRuntime;
use state_store::StateStore;

/// Shared application state threaded through all axum handlers.
pub struct AppState {
    pub runtime: Arc<dyn WasmRuntime>,
    pub state_store: Arc<dyn StateStore>,
    pub graph: Arc<dyn GraphStore>,
    pub messaging: Arc<dyn MessagingLayer>,
    pub audit: Arc<dyn AuditLog>,
}
