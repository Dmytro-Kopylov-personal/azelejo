use axum::{routing::get, Router};
use std::sync::Arc;

use crate::state::AppState;

/// Build the axum router with all API routes.
/// Handler implementations are stubs — full implementation per milestone.
pub fn build(state: Arc<AppState>) -> Router {
    Router::new()
        // Modules
        .route("/modules", get(handlers::not_implemented).post(handlers::not_implemented))
        .route("/modules/:id", get(handlers::not_implemented))
        // Cells
        .route("/cells", get(handlers::not_implemented).post(handlers::not_implemented))
        .route("/cells/:id", get(handlers::not_implemented).delete(handlers::not_implemented))
        .route("/cells/:id/invoke", axum::routing::post(handlers::not_implemented))
        .route("/cells/:id/state", get(handlers::not_implemented))
        .route("/cells/:id/state/history", get(handlers::not_implemented))
        .route("/cells/:id/mailbox", get(handlers::not_implemented))
        // Graph
        .route("/graph/edges", get(handlers::not_implemented).post(handlers::not_implemented))
        .route("/graph/edges/:id", axum::routing::delete(handlers::not_implemented))
        .route("/graph/cells/:id/neighbors", get(handlers::not_implemented))
        // Messages
        .route("/messages", axum::routing::post(handlers::not_implemented))
        // Audit / Trace
        .route("/transitions/:id", get(handlers::not_implemented))
        .route("/transitions/:id/receipt", get(handlers::not_implemented))
        .route("/traces/:trace_id", get(handlers::not_implemented))
        .with_state(state)
}

mod handlers {
    use axum::http::StatusCode;
    use axum::response::IntoResponse;

    pub async fn not_implemented() -> impl IntoResponse {
        (StatusCode::NOT_IMPLEMENTED, "not implemented yet")
    }
}
