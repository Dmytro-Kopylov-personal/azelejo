use crate::ids::{CellId, ChannelId, MessageId, SchemaId, TraceId, TransitionId};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// A message exchanged between cells through a governed channel.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    pub id: MessageId,
    pub channel_id: ChannelId,
    pub from: CellId,
    pub to: CellId,
    pub payload: Vec<u8>,
    /// BTreeMap for deterministic serialization if headers are digested.
    pub headers: BTreeMap<String, String>,
    pub trace_id: TraceId,
    /// The transition that emitted this message.
    pub parent_transition_id: Option<TransitionId>,
    pub timestamp: DateTime<Utc>,
}

/// A named, optionally schema-bound conduit declared on a graph edge.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Channel {
    pub id: ChannelId,
    pub name: String,
    pub schema: Option<SchemaId>,
    pub delivery: DeliveryPolicy,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DeliveryPolicy {
    /// Drop if target mailbox is full; log the drop. v0 default.
    BestEffort,
    /// Persist until acknowledged. Post-v0.
    AtLeastOnce,
}

/// The reason a message was not delivered.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DropReason {
    MailboxFull,
    /// Graph edge does not exist or was removed before delivery.
    RouteRejected,
    /// Target cell was Terminated when delivery was attempted.
    CellTerminated,
    /// Sender policy does not permit this channel.
    PolicyDenied,
}

/// Delivery outcome for a single emitted message. Recorded in the Receipt.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessageOutcome {
    pub message_id: MessageId,
    pub to: CellId,
    pub channel_id: ChannelId,
    pub status: MessageDeliveryStatus,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MessageDeliveryStatus {
    Delivered,
    Dropped(DropReason),
}
