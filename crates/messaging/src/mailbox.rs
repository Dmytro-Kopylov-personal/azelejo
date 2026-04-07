use azulejos_core::error::Result;
use azulejos_core::ids::CellId;
use azulejos_core::message::{DropReason, Message, MessageDeliveryStatus, MessageOutcome};
use tracing::debug;

/// In-process mailbox implementation. Full implementation in M5.
pub struct InProcessMessaging;

#[async_trait::async_trait]
impl crate::MessagingLayer for InProcessMessaging {
    async fn publish(&self, message: Message) -> Result<MessageOutcome> {
        debug!(
            from = %message.from,
            to = %message.to,
            channel = %message.channel_id.0,
            "publishing message (stub → drop all)"
        );
        Ok(MessageOutcome {
            message_id: message.id,
            to: message.to,
            channel_id: message.channel_id,
            status: MessageDeliveryStatus::Dropped(DropReason::RouteRejected),
        })
    }

    async fn consume(&self, cell_id: &CellId) -> Result<Option<Message>> {
        debug!(cell_id = %cell_id, "consuming message (stub → empty)");
        Ok(None)
    }
}
