use std::collections::BTreeMap;
use std::sync::Arc;

use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use azulejos_core::ids::{CellId, ChannelId, MessageId};
use azulejos_core::message::Message;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::handlers::ApiError;
use crate::state::AppState;

// ── Request / response types ──────────────────────────────────────────────────

#[derive(Deserialize)]
pub struct PublishMessageRequest {
    pub from: CellId,
    pub to: CellId,
    pub channel: ChannelId,
    pub payload: serde_json::Value,
}

/// Lightweight summary returned by `GET /cells/:id/mailbox`.
#[derive(Serialize)]
pub struct MessageSummary {
    pub message_id: String,
    pub from: String,
    pub to: String,
    pub channel_id: String,
    pub timestamp: String,
}

impl From<&Message> for MessageSummary {
    fn from(m: &Message) -> Self {
        Self {
            message_id: m.id.0.to_string(),
            from: m.from.0.to_string(),
            to: m.to.0.to_string(),
            channel_id: m.channel_id.0.clone(),
            timestamp: m.timestamp.to_rfc3339(),
        }
    }
}

// ── Handlers ──────────────────────────────────────────────────────────────────

/// `POST /messages`
///
/// Validates the route against the graph then enqueues the message.
/// Also enforces role constraints: Sensor cells cannot receive messages,
/// Actuator cells cannot send messages.
pub async fn publish_message(
    State(state): State<Arc<AppState>>,
    Json(req): Json<PublishMessageRequest>,
) -> Result<(StatusCode, Json<serde_json::Value>), ApiError> {
    // Phase 4: Actuator cells must not be message senders.
    let from_cell = state
        .cell_registry
        .get(&req.from)
        .await
        .map_err(ApiError::from)?;
    if matches!(
        from_cell.status,
        azulejos_core::cell::CellStatus::Terminated
    ) {
        return Ok((
            StatusCode::CONFLICT,
            Json(json!({ "error": "sender cell is Terminated" })),
        ));
    }
    if matches!(from_cell.role, azulejos_core::graph::NodeRole::Actuator) {
        return Ok((
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "Actuator cells cannot send messages" })),
        ));
    }

    // Phase 4: Sensor cells must not receive messages.
    let to_cell = state
        .cell_registry
        .get(&req.to)
        .await
        .map_err(ApiError::from)?;
    if matches!(to_cell.role, azulejos_core::graph::NodeRole::Sensor) {
        return Ok((
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "Sensor cells cannot receive messages" })),
        ));
    }
    if matches!(to_cell.status, azulejos_core::cell::CellStatus::Terminated) {
        return Ok((
            StatusCode::CONFLICT,
            Json(json!({ "error": "recipient cell is Terminated" })),
        ));
    }

    let permitted = state
        .graph
        .validate_message_route(&req.from, &req.to, &req.channel)
        .await
        .map_err(ApiError::from)?;

    if !permitted {
        return Ok((
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "route not permitted by graph policy" })),
        ));
    }

    // Enforce channel permissions for both sender and recipient via policy engine.
    let send_ok = state
        .policy_engine
        .check_channel_send(&from_cell.policy, &req.channel)
        .await
        .unwrap_or(false);
    if !send_ok {
        return Err(ApiError::forbidden(format!(
            "channel '{}' send not permitted by sender policy",
            req.channel.0
        )));
    }
    let recv_ok = state
        .policy_engine
        .check_channel_receive(&to_cell.policy, &req.channel)
        .await
        .unwrap_or(false);
    if !recv_ok {
        return Err(ApiError::forbidden(format!(
            "channel '{}' not permitted by cell policy",
            req.channel.0
        )));
    }

    let payload = serde_json::to_vec(&req.payload)
        .map_err(|e| ApiError::bad_request(format!("payload serialization failed: {e}")))?;

    let message = Message {
        id: MessageId::new(),
        channel_id: req.channel,
        from: req.from,
        to: req.to,
        payload,
        headers: BTreeMap::new(),
        trace_id: azulejos_core::ids::TraceId::new(),
        parent_transition_id: None,
        timestamp: Utc::now(),
    };

    let message_id = message.id.0.to_string();

    // Atomically enforce recipient mailbox capacity and enqueue under the mailbox write lock.
    let outcome = state
        .messaging
        .publish_bounded(message, to_cell.policy.mailbox_capacity)
        .await
        .map_err(ApiError::from)?;

    if matches!(
        outcome.status,
        azulejos_core::message::MessageDeliveryStatus::Dropped(
            azulejos_core::message::DropReason::MailboxFull
        )
    ) {
        return Ok((
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({ "error": "recipient mailbox is full" })),
        ));
    }

    tracing::debug!(
        message_id = %message_id,
        status = ?outcome.status,
        "message enqueued"
    );

    Ok((
        StatusCode::CREATED,
        Json(json!({ "message_id": message_id })),
    ))
}

/// `GET /cells/:id/mailbox`
///
/// Returns a snapshot of pending messages without consuming them.
pub async fn get_mailbox(
    State(state): State<Arc<AppState>>,
    Path(id_str): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let cell_id = parse_cell_id(&id_str)?;

    let messages = state
        .messaging
        .mailbox_snapshot(&cell_id)
        .await
        .map_err(ApiError::from)?;

    let summaries: Vec<MessageSummary> = messages.iter().map(MessageSummary::from).collect();
    Ok(Json(json!(summaries)))
}

fn parse_cell_id(s: &str) -> Result<CellId, ApiError> {
    let uuid = uuid::Uuid::parse_str(s)
        .map_err(|_| ApiError::bad_request(format!("invalid cell id: '{s}'")))?;
    Ok(CellId(uuid))
}
