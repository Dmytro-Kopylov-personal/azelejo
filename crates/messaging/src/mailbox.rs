use std::collections::{HashMap, VecDeque};
use std::sync::RwLock;

use azulejos_core::error::{AzulejosError, Result};
use azulejos_core::ids::CellId;
use azulejos_core::message::{DropReason, Message, MessageDeliveryStatus, MessageOutcome};
use tracing::debug;

/// Real in-process mailbox: each cell gets an unbounded VecDeque of Messages.
///
/// Graph-level route validation is NOT done here — that responsibility belongs
/// to the HTTP handler. This struct only enqueues and dequeues.
///
/// Uses `RwLock` so concurrent `mailbox_snapshot` calls do not block each other,
/// while `publish` and `consume` take an exclusive write lock.
pub struct InProcessMessaging {
    mailboxes: RwLock<HashMap<CellId, VecDeque<Message>>>,
}

impl InProcessMessaging {
    pub fn new() -> Self {
        Self {
            mailboxes: RwLock::new(HashMap::new()),
        }
    }
}

impl Default for InProcessMessaging {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl crate::MessagingLayer for InProcessMessaging {
    async fn publish(&self, message: Message) -> Result<MessageOutcome> {
        let outcome = MessageOutcome {
            message_id: message.id.clone(),
            to: message.to.clone(),
            channel_id: message.channel_id.clone(),
            status: MessageDeliveryStatus::Delivered,
        };

        debug!(
            from = %message.from,
            to = %message.to,
            channel = %message.channel_id.0,
            message_id = %message.id.0,
            "enqueuing message to mailbox"
        );

        let mut mailboxes = self
            .mailboxes
            .write()
            .map_err(|e| AzulejosError::Internal(format!("mailbox lock poisoned: {e}")))?;

        mailboxes
            .entry(message.to.clone())
            .or_default()
            .push_back(message);

        Ok(outcome)
    }

    async fn publish_bounded(&self, message: Message, capacity: usize) -> Result<MessageOutcome> {
        let mut mailboxes = self
            .mailboxes
            .write()
            .map_err(|e| AzulejosError::Internal(format!("mailbox lock poisoned: {e}")))?;

        let current_len = mailboxes.get(&message.to).map(|q| q.len()).unwrap_or(0);
        if current_len >= capacity {
            return Ok(MessageOutcome {
                message_id: message.id,
                to: message.to,
                channel_id: message.channel_id,
                status: MessageDeliveryStatus::Dropped(DropReason::MailboxFull),
            });
        }

        let outcome = MessageOutcome {
            message_id: message.id.clone(),
            to: message.to.clone(),
            channel_id: message.channel_id.clone(),
            status: MessageDeliveryStatus::Delivered,
        };
        mailboxes
            .entry(message.to.clone())
            .or_default()
            .push_back(message);
        Ok(outcome)
    }

    async fn consume(&self, cell_id: &CellId) -> Result<Option<Message>> {
        let mut mailboxes = self
            .mailboxes
            .write()
            .map_err(|e| AzulejosError::Internal(format!("mailbox lock poisoned: {e}")))?;

        let msg = mailboxes.get_mut(cell_id).and_then(|q| q.pop_front());
        if mailboxes.get(cell_id).is_some_and(|q| q.is_empty()) {
            mailboxes.remove(cell_id);
        }

        debug!(cell_id = %cell_id, found = msg.is_some(), "consume from mailbox");
        Ok(msg)
    }

    async fn consume_all(&self, cell_id: &CellId) -> Result<Vec<Message>> {
        let mut mailboxes = self
            .mailboxes
            .write()
            .map_err(|e| AzulejosError::Internal(format!("mailbox lock poisoned: {e}")))?;

        let msgs: Vec<Message> = mailboxes
            .remove(cell_id)
            .map(|q| q.into_iter().collect())
            .unwrap_or_default();

        debug!(cell_id = %cell_id, count = msgs.len(), "consume_all from mailbox");
        Ok(msgs)
    }

    async fn mailbox_snapshot(&self, cell_id: &CellId) -> Result<Vec<Message>> {
        let mailboxes = self
            .mailboxes
            .read()
            .map_err(|e| AzulejosError::Internal(format!("mailbox lock poisoned: {e}")))?;

        let snapshot: Vec<Message> = mailboxes
            .get(cell_id)
            .map(|q| q.iter().cloned().collect())
            .unwrap_or_default();

        debug!(cell_id = %cell_id, count = snapshot.len(), "mailbox snapshot");
        Ok(snapshot)
    }

    async fn mailbox_len(&self, cell_id: &CellId) -> Result<usize> {
        let mailboxes = self
            .mailboxes
            .read()
            .map_err(|e| AzulejosError::Internal(format!("mailbox lock poisoned: {e}")))?;
        Ok(mailboxes.get(cell_id).map(|q| q.len()).unwrap_or(0))
    }

    async fn dump_all_mailboxes(&self) -> Result<std::collections::BTreeMap<CellId, Vec<Message>>> {
        let mailboxes = self
            .mailboxes
            .read()
            .map_err(|e| AzulejosError::Internal(format!("mailbox lock poisoned: {e}")))?;

        Ok(mailboxes
            .iter()
            .filter(|(_, q)| !q.is_empty())
            .map(|(cell_id, q)| (cell_id.clone(), q.iter().cloned().collect()))
            .collect())
    }

    async fn restore_mailboxes(
        &self,
        mailboxes: std::collections::BTreeMap<CellId, Vec<Message>>,
    ) -> Result<()> {
        let mut guard = self
            .mailboxes
            .write()
            .map_err(|e| AzulejosError::Internal(format!("mailbox lock poisoned: {e}")))?;

        guard.clear();
        for (cell_id, messages) in mailboxes {
            if !messages.is_empty() {
                guard.insert(cell_id, messages.into_iter().collect());
            }
        }

        Ok(())
    }
}
