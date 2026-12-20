use axum::{
    extract::{Path, State},
    Json,
};
use std::str::FromStr;
use std::sync::Arc;

use crate::handlers::ApiError;
use crate::state::AppState;
use azulejos_core::simulation::{FailureScenario, RegisteredScenario, ScenarioId};

/// Maximum synthetic messages allowed per `MailboxFlood` scenario.
const MAX_MAILBOX_FLOOD_COUNT: u32 = 10_000;

fn validate_scenario(scenario: &FailureScenario) -> Result<(), ApiError> {
    match scenario {
        FailureScenario::CellFault {
            remaining_ticks, ..
        }
        | FailureScenario::CellSuspend {
            remaining_ticks, ..
        } => {
            if *remaining_ticks == 0 {
                return Err(ApiError::bad_request("remaining_ticks must be >= 1"));
            }
        }
        FailureScenario::MailboxFlood { count, .. } => {
            if *count == 0 || *count > MAX_MAILBOX_FLOOD_COUNT {
                return Err(ApiError::bad_request(format!(
                    "MailboxFlood count must be between 1 and {MAX_MAILBOX_FLOOD_COUNT}"
                )));
            }
        }
        FailureScenario::FuelReduction { factor, .. } => {
            if !factor.is_finite() || *factor < 0.0 || *factor > 1.0 {
                return Err(ApiError::bad_request(
                    "FuelReduction factor must be finite and within 0.0..=1.0",
                ));
            }
        }
        FailureScenario::MessageDrop { .. } => {}
    }
    Ok(())
}

/// `POST /scenarios`
pub async fn create_scenario(
    State(state): State<Arc<AppState>>,
    Json(scenario): Json<FailureScenario>,
) -> Result<(axum::http::StatusCode, Json<RegisteredScenario>), ApiError> {
    validate_scenario(&scenario)?;
    let epoch = state.epoch.load(std::sync::atomic::Ordering::SeqCst);
    let registered = state
        .scenario_store
        .register(scenario, epoch)
        .map_err(ApiError::from)?;
    Ok((axum::http::StatusCode::CREATED, Json(registered)))
}

/// `GET /scenarios`
pub async fn list_scenarios(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<RegisteredScenario>>, ApiError> {
    Ok(Json(state.scenario_store.list()))
}

/// `GET /scenarios/:id`
pub async fn get_scenario(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<RegisteredScenario>, ApiError> {
    let sid =
        ScenarioId::from_str(&id).map_err(|_| ApiError::bad_request("invalid scenario id"))?;
    state
        .scenario_store
        .get(sid)
        .map(Json)
        .ok_or_else(|| ApiError::not_found("scenario not found"))
}

/// `DELETE /scenarios/:id`
pub async fn delete_scenario(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<axum::http::StatusCode, ApiError> {
    let sid =
        ScenarioId::from_str(&id).map_err(|_| ApiError::bad_request("invalid scenario id"))?;
    if state.scenario_store.remove(sid) {
        Ok(axum::http::StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::not_found("scenario not found"))
    }
}
