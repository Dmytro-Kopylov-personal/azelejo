use azulejos_core::error::Result;
use azulejos_core::ids::CellId;
use azulejos_core::message::{DropReason, Message, MessageDeliveryStatus, MessageOutcome};

/// Trait for the messaging layer.
///
/// Routing enforces: graph edge active + channel in sender policy + channel in receiver policy.
/// All mailboxes are bounded (capacity set per-cell via Policy.mailbox_capacity).
/// Full mailbox → BestEffort drop + Audit log entry.
#[async_trait::async_trait]
pub trait MessagingLayer: Send + Sync {
    /// Route and enqueue a message. Returns the delivery outcome.
    async fn publish(&self, message: Message) -> Result<MessageOutcome>;

    /// Dequeue the next message for a cell (used by Cell Executor).
    async fn consume(&self, cell_id: &CellId) -> Result<Option<Message>>;
}

pub mod mailbox;
