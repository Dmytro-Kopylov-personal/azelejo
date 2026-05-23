use axum::{
    routing::{delete, get, post},
    Router,
};
use std::sync::Arc;

use crate::handlers::{
    audit, cells, diff_run, graph, invariants, messages, modules, replay, scenarios, simulate,
    snapshot, supervisor, tick,
};
use crate::state::AppState;

/// Build the axum router with all API routes wired to real handlers.
pub fn build(state: Arc<AppState>) -> Router {
    Router::new()
        // Modules
        .route("/modules", post(modules::upload_module))
        .route("/modules/:id", get(modules::get_module))
        // Cells
        .route("/cells", get(cells::list_cells).post(cells::create_cell))
        .route("/cells/:id", get(cells::get_cell))
        .route(
            "/cells/:id/policy",
            get(cells::get_cell_policy).put(cells::update_cell_policy),
        )
        .route("/cells/:id/invoke", post(cells::invoke_cell))
        // Supervisor actions
        .route("/cells/:id/action", post(supervisor::supervisor_action))
        // Lifecycle admin
        .route("/cells/:id/suspend", post(cells::suspend_cell))
        .route("/cells/:id/restart", post(cells::restart_cell))
        .route("/cells/:id/terminate", post(cells::terminate_cell))
        .route(
            "/cells/:id/state/history",
            get(cells::get_cell_state_history),
        )
        .route("/cells/:id/state", get(cells::get_cell_state))
        // Graph
        .route("/graph/edges", get(graph::list_edges).post(graph::add_edge))
        .route("/graph/edges/:id", delete(graph::delete_edge))
        .route("/graph/cells/:id/neighbors", get(graph::get_neighbors))
        // Messaging
        .route("/messages", post(messages::publish_message))
        .route("/cells/:id/mailbox", get(messages::get_mailbox))
        // Audit / trust metadata
        .route("/transitions/:id", get(audit::get_transition))
        .route(
            "/transitions/:id/receipt",
            get(audit::get_transition_receipt),
        )
        .route("/traces/:trace_id", get(audit::get_trace))
        // Tick mode (M8)
        .route("/tick", post(tick::advance_tick))
        .route("/tick-history", get(tick::get_tick_history))
        // Replay
        .route("/replay", post(replay::replay))
        // Policy simulation (Phase II §6.3)
        .route("/simulate", post(simulate::simulate))
        // Snapshots (Phase I)
        .route(
            "/snapshots",
            get(snapshot::list_snapshots).post(snapshot::take_snapshot),
        )
        .route("/snapshots/:id", get(snapshot::get_snapshot))
        .route("/snapshots/:id/restore", post(snapshot::restore_snapshot))
        .route("/snapshots/:id/fork", post(snapshot::fork_snapshot))
        // Failure scenarios (Phase III)
        .route(
            "/scenarios",
            get(scenarios::list_scenarios).post(scenarios::create_scenario),
        )
        .route(
            "/scenarios/:id",
            get(scenarios::get_scenario).delete(scenarios::delete_scenario),
        )
        // Invariants (Phase III §5)
        .route(
            "/invariants",
            get(invariants::list_invariants).post(invariants::create_invariant),
        )
        .route(
            "/invariants/:id",
            get(invariants::get_invariant).delete(invariants::delete_invariant),
        )
        .route("/invariants/:id/check", post(invariants::check_invariant))
        // Diff-run (Phase III q4)
        .route("/diff-run", post(diff_run::diff_run))
        .with_state(state)
}
