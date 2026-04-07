use azulejos_core::error::Result;
use azulejos_core::ids::CellId;
use azulejos_core::message::{Message, MessageOutcome};

/// Trait for the messaging layer.
///
/// **Caller's responsibility:** graph-edge validation, channel policy enforcement, and
/// rate limiting must be performed by the caller (e.g. the HTTP handler) before calling
/// `publish`. This trait only enqueues and dequeues.
///
/// **Future work (not yet implemented):**
/// - Bounded mailboxes with per-cell capacity from `Policy.mailbox_capacity`
/// - `BestEffort` drop and audit log entry on full mailbox
#[async_trait::async_trait]
pub trait MessagingLayer: Send + Sync {
    /// Route and enqueue a message. Returns the delivery outcome.
    async fn publish(&self, message: Message) -> Result<MessageOutcome>;

    /// Dequeue the next message for a cell (used by Cell Executor).
    async fn consume(&self, cell_id: &CellId) -> Result<Option<Message>>;

    /// Return a snapshot of the cell's mailbox without consuming messages.
    async fn mailbox_snapshot(&self, cell_id: &CellId) -> Result<Vec<Message>>;
}

pub mod mailbox;
