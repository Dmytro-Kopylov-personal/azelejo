use azulejos_core::error::Result;
use azulejos_core::ids::CellId;
use azulejos_core::message::{Message, MessageOutcome};

/// Trait for the messaging layer.
///
/// **Caller's responsibility:** graph-edge validation, channel policy enforcement, and
/// rate limiting must be performed by the caller (e.g. the HTTP handler) before calling
/// `publish`. This trait only enqueues and dequeues.
#[async_trait::async_trait]
pub trait MessagingLayer: Send + Sync {
    /// Route and enqueue a message. Returns the delivery outcome.
    async fn publish(&self, message: Message) -> Result<MessageOutcome>;

    /// Atomically check mailbox capacity and enqueue if space is available.
    /// Returns `MessageDeliveryStatus::Dropped(DropReason::MailboxFull)` when full.
    async fn publish_bounded(&self, message: Message, capacity: usize) -> Result<MessageOutcome>;

    /// Dequeue the next message for a cell (used by Cell Executor).
    async fn consume(&self, cell_id: &CellId) -> Result<Option<Message>>;

    /// Drain **all** pending messages for a cell in FIFO order.
    /// Used by the tick engine to deliver the full inbox to WASM before execution.
    async fn consume_all(&self, cell_id: &CellId) -> Result<Vec<Message>>;

    /// Return a snapshot of the cell's mailbox without consuming messages.
    async fn mailbox_snapshot(&self, cell_id: &CellId) -> Result<Vec<Message>>;

    /// Return the current number of messages in a cell's mailbox.
    async fn mailbox_len(&self, cell_id: &CellId) -> Result<usize>;

    /// Dump all non-empty mailboxes in canonical `CellId` order.
    /// Used by the snapshot engine.
    async fn dump_all_mailboxes(&self) -> Result<std::collections::BTreeMap<CellId, Vec<Message>>>;

    /// Replace all mailboxes with the provided snapshot data.
    ///
    /// Clears all existing queued messages then restores from the provided map.
    /// Called exclusively by the snapshot restore path while the tick lock is held.
    async fn restore_mailboxes(
        &self,
        mailboxes: std::collections::BTreeMap<CellId, Vec<Message>>,
    ) -> Result<()>;
}

pub mod mailbox;
