use axum::{
    body::Body,
    http::{header, HeaderValue, Request, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
    Json, Router,
};
use serde_json::json;
use std::sync::Arc;

use crate::handlers::{
    audit, cells, diff_run, graph, invariants, messages, modules, recorder, replay, scenarios,
    simulate, snapshot, supervisor, tick,
};
use crate::state::AppState;

/// Authentication settings for state-changing control-plane routes.
#[derive(Clone, Debug, Default)]
pub struct MutationAuthConfig {
    /// Expected bearer token for protected mutation routes.
    /// When `None`, mutation auth middleware is disabled.
    pub bearer_token: Option<String>,
}

/// Build the axum router with all API routes wired to real handlers.
pub fn build(state: Arc<AppState>) -> Router {
    build_with_auth(state, MutationAuthConfig::default())
}

/// Build router with explicit auth config for state-changing routes.
pub fn build_with_auth(state: Arc<AppState>, auth: MutationAuthConfig) -> Router {
    let read_routes = Router::new()
        // Modules
        .route("/modules/:id", get(modules::get_module))
        // Cells
        .route("/cells", get(cells::list_cells))
        .route("/cells/:id", get(cells::get_cell))
        .route("/cells/:id/policy", get(cells::get_cell_policy))
        .route("/cells/:id/state", get(cells::get_cell_state))
        .route(
            "/cells/:id/state/history",
            get(cells::get_cell_state_history),
        )
        // Graph
        .route("/graph/edges", get(graph::list_edges))
        .route("/graph/cells/:id/neighbors", get(graph::get_neighbors))
        // Messaging
        .route("/cells/:id/mailbox", get(messages::get_mailbox))
        // Audit / trust metadata
        .route("/transitions/:id", get(audit::get_transition))
        .route(
            "/transitions/:id/receipt",
            get(audit::get_transition_receipt),
        )
        .route("/traces/:trace_id", get(audit::get_trace))
        // Tick timeline
        .route("/tick-history", get(tick::get_tick_history))
        // Snapshots
        .route("/snapshots", get(snapshot::list_snapshots))
        .route("/snapshots/:id", get(snapshot::get_snapshot))
        // Failure scenarios
        .route("/scenarios", get(scenarios::list_scenarios))
        .route("/scenarios/:id", get(scenarios::get_scenario))
        // Invariants
        .route("/invariants", get(invariants::list_invariants))
        .route("/invariants/:id", get(invariants::get_invariant))
        // Visual Flight Recorder Debugger (read-only)
        .route("/recorder", get(recorder::serve_recorder));

    let mutation_routes = Router::new()
        // Modules
        .route("/modules", post(modules::upload_module))
        // Cells
        .route("/cells", post(cells::create_cell))
        .route(
            "/cells/:id/policy",
            axum::routing::put(cells::update_cell_policy),
        )
        .route("/cells/:id/invoke", post(cells::invoke_cell))
        // Supervisor actions
        .route("/cells/:id/action", post(supervisor::supervisor_action))
        // Lifecycle admin
        .route("/cells/:id/suspend", post(cells::suspend_cell))
        .route("/cells/:id/restart", post(cells::restart_cell))
        .route("/cells/:id/terminate", post(cells::terminate_cell))
        // Graph
        .route("/graph/edges", post(graph::add_edge))
        .route("/graph/edges/:id", delete(graph::delete_edge))
        // Messaging
        .route("/messages", post(messages::publish_message))
        // Tick mode / replay
        .route("/tick", post(tick::advance_tick))
        .route("/replay", post(replay::replay))
        .route("/simulate", post(simulate::simulate))
        // Snapshots
        .route("/snapshots", post(snapshot::take_snapshot))
        .route("/snapshots/:id/restore", post(snapshot::restore_snapshot))
        .route("/snapshots/:id/fork", post(snapshot::fork_snapshot))
        // Failure scenarios
        .route("/scenarios", post(scenarios::create_scenario))
        .route("/scenarios/:id", delete(scenarios::delete_scenario))
        // Invariants
        .route("/invariants", post(invariants::create_invariant))
        .route("/invariants/:id", delete(invariants::delete_invariant))
        .route("/invariants/:id/check", post(invariants::check_invariant))
        // Diff-run (Phase III q4)
        .route("/diff-run", post(diff_run::diff_run));

    let protected_mutation_routes = match auth.bearer_token {
        Some(token) => {
            let expected_digest = if token.trim().is_empty() {
                None
            } else {
                let expected = format!("Bearer {token}");
                Some(azulejos_core::ids::ContentDigest::of(expected.as_bytes()).0)
            };
            mutation_routes.route_layer(middleware::from_fn(move |req, next| {
                require_mutation_bearer(req, next, expected_digest.clone())
            }))
        }
        None => mutation_routes,
    };

    read_routes
        .merge(protected_mutation_routes)
        .layer(middleware::from_fn(add_security_headers))
        .with_state(state)
}

async fn add_security_headers(req: Request<Body>, next: Next) -> Response {
    let mut response = next.run(req).await;
    let headers = response.headers_mut();
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    response
}

async fn require_mutation_bearer(
    req: Request<Body>,
    next: Next,
    expected_digest: Option<String>,
) -> Response {
    let is_valid = match expected_digest {
        Some(ref expected_hex) => req
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .map(|value| {
                let actual = azulejos_core::ids::ContentDigest::of(value.as_bytes());
                constant_time_eq(actual.0.as_bytes(), expected_hex.as_bytes())
            })
            .unwrap_or(false),
        None => false,
    };

    if is_valid {
        return next.run(req).await;
    }

    let mut response = (
        StatusCode::UNAUTHORIZED,
        Json(json!({ "error": "missing or invalid bearer token" })),
    )
        .into_response();
    response.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        HeaderValue::from_static("Bearer realm=\"azulejos-control-plane\""),
    );
    response
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= std::hint::black_box(x ^ y);
    }
    std::hint::black_box(diff) == 0
}

#[cfg(test)]
mod tests {
    use super::constant_time_eq;

    #[test]
    fn constant_time_eq_checks_exact_match() {
        assert!(constant_time_eq(b"Bearer secret", b"Bearer secret"));
        assert!(!constant_time_eq(b"Bearer secret", b"Bearer secreX"));
        assert!(!constant_time_eq(b"Bearer secret", b"Bearer short"));
        assert!(constant_time_eq(b"", b""));
    }
}
