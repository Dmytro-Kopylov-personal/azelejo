use crate::ids::{CellId, ContentDigest, ModuleId, TransitionId};
use crate::message::MessageOutcome;
use crate::transition::TransitionStatus;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// A structured, auditable record of a completed transition.
/// The building block of the trust model.
///
/// `output_digest` covers the cell's declared intent (all emitted messages).
/// `message_outcomes` covers the runtime's actual delivery actions.
/// These are deliberately separate: intent ≠ delivery in a best-effort system.
///
/// v0: unsigned. Structure is ready for signing — see `signature` field placeholder.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Receipt {
    pub transition_id: TransitionId,
    pub cell_id: CellId,
    pub module_id: ModuleId,
    pub policy_digest: ContentDigest,
    pub input_digest: ContentDigest,
    pub state_before_digest: ContentDigest,
    pub state_after_digest: ContentDigest,
    /// Digest of the full `TransitionResult.emitted` — what the cell declared.
    pub output_digest: ContentDigest,
    pub status: TransitionStatus,
    /// Actual delivery outcome per emitted message.
    pub message_outcomes: Vec<MessageOutcome>,
    pub timestamp: DateTime<Utc>,
    // v0: unsigned
    // later: pub signature: Option<Signature>
}

#[derive(Serialize)]
struct CanonicalEmittedMessage<'a> {
    from: &'a CellId,
    to: &'a CellId,
    channel_id: &'a crate::ids::ChannelId,
    payload: &'a [u8],
    headers: &'a std::collections::BTreeMap<String, String>,
}

/// Deterministic digest of emitted messages, excluding non-deterministic
/// per-run IDs (`id`, `trace_id`, `parent_transition_id`) and wall-clock `timestamp`.
pub fn canonical_emitted_digest(
    emitted: &[crate::message::Message],
) -> crate::error::Result<ContentDigest> {
    let canonical: Vec<CanonicalEmittedMessage<'_>> = emitted
        .iter()
        .map(|m| CanonicalEmittedMessage {
            from: &m.from,
            to: &m.to,
            channel_id: &m.channel_id,
            payload: &m.payload,
            headers: &m.headers,
        })
        .collect();
    ContentDigest::of_json(&canonical).map_err(crate::error::AzulejosError::Serialization)
}
