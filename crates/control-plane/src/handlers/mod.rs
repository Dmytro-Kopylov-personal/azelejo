use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;

pub mod audit;
pub mod cells;
pub mod diff_run;
pub mod graph;
pub mod invariants;
pub mod messages;
pub mod modules;
pub mod recorder;
pub mod replay;
pub mod scenarios;
pub mod simulate;
pub mod snapshot;
pub mod supervisor;
pub mod tick;

/// Unified API error type that converts to an axum response.
pub struct ApiError(StatusCode, String);

impl ApiError {
    pub fn not_found(msg: impl Into<String>) -> Self {
        Self(StatusCode::NOT_FOUND, msg.into())
    }

    pub fn conflict(msg: impl Into<String>) -> Self {
        Self(StatusCode::CONFLICT, msg.into())
    }

    pub fn bad_request(msg: impl Into<String>) -> Self {
        Self(StatusCode::BAD_REQUEST, msg.into())
    }

    pub fn internal(msg: impl Into<String>) -> Self {
        Self(StatusCode::INTERNAL_SERVER_ERROR, msg.into())
    }

    pub fn locked(msg: impl Into<String>) -> Self {
        // 423 Locked — another tick is in progress
        Self(StatusCode::LOCKED, msg.into())
    }

    pub fn forbidden(msg: impl Into<String>) -> Self {
        Self(StatusCode::FORBIDDEN, msg.into())
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", self.0.as_u16(), self.1)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({ "error": self.1 }))).into_response()
    }
}

impl From<azulejos_core::error::AzulejosError> for ApiError {
    fn from(e: azulejos_core::error::AzulejosError) -> Self {
        use azulejos_core::error::AzulejosError;
        match e {
            AzulejosError::CellNotFound(_) => Self::not_found(e.to_string()),
            AzulejosError::ModuleNotFound(_) => Self::not_found(e.to_string()),
            AzulejosError::EdgeNotFound(_) => Self::not_found(e.to_string()),
            AzulejosError::AuditRecordNotFound(_) => Self::not_found(e.to_string()),
            AzulejosError::ReceiptNotFound(_) => Self::not_found(e.to_string()),
            AzulejosError::SnapshotNotFound(_) => Self::not_found(e.to_string()),
            AzulejosError::CellNotIdle(_) => Self::conflict(e.to_string()),
            AzulejosError::InvalidLifecycleTransition(_) => Self::conflict(e.to_string()),
            AzulejosError::RevisionConflict { .. } => Self::conflict(e.to_string()),
            AzulejosError::GraphCycle(_) => Self::conflict(e.to_string()),
            AzulejosError::DeterminismContract(_) => Self::bad_request(e.to_string()),
            _ => Self::internal(e.to_string()),
        }
    }
}

/// Enforce `state_permissions`, per-key `state_key_permissions`, and post-patch
/// `PolicyRule::StateWriteGuard` against a proposed `StatePatch`.
///
/// Returns `Some(reason)` if any operation in the patch is forbidden or invalid.
pub(crate) fn check_state_write_policy(
    policy: &azulejos_core::policy::Policy,
    current_state: &std::collections::BTreeMap<String, azulejos_core::state::StateValue>,
    patch: &azulejos_core::state::StatePatch,
) -> Option<String> {
    policy::engine::check_state_patch(policy, current_state, patch).err()
}
