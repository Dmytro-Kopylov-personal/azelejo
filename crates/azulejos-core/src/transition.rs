use crate::ids::{CellId, ContentDigest, ModuleId, TraceId, TransitionId};
use crate::message::Message;
use crate::policy::Policy;
use crate::state::{CellState, StatePatch};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// All information passed into a WASM transition.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransitionInput {
    pub cell_id: CellId,
    /// Revision loaded from State Store before execution.
    /// Used for optimistic concurrency check at commit time.
    pub state_revision_expected: u64,
    /// Current cell state snapshot (loaded from State Store before execution).
    /// Passed to the WASM module as the initial state document.
    pub state: CellState,
    /// Execution constraints: fuel limit, time limit, memory limit.
    pub policy: Policy,
    /// Set when transition is triggered by an incoming message.
    /// Holds all messages drained from the cell's mailbox before this transition.
    pub messages: Vec<Message>,
    /// Set when transition is triggered by a direct invocation.
    pub invocation: Option<InvocationPayload>,
    /// Set when transition is triggered by a global tick (epoch advance).
    /// The WASM module receives the epoch number as the `payload` in `WasmInput`.
    pub tick: Option<TickPayload>,
    pub context: ExecutionContext,
}

/// Payload for an epoch-based tick transition.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TickPayload {
    /// The global epoch this tick advances to.
    pub epoch: u64,
}

/// Raw payload for a direct cell invocation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InvocationPayload {
    pub bytes: Vec<u8>,
}

/// Contextual metadata injected into every transition.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecutionContext {
    pub trace_id: crate::ids::TraceId,
    pub parent_transition_id: Option<TransitionId>,
    pub triggered_at: DateTime<Utc>,
}

/// The result returned by the runtime after a WASM transition completes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransitionResult {
    pub transition_id: TransitionId,
    pub cell_id: CellId,
    pub module_id: ModuleId,
    pub trace_id: TraceId,
    /// Proposed state change. The runtime applies this after validation.
    pub state_patch: StatePatch,
    /// Messages the cell wants to emit. Validated against graph+policy before delivery.
    pub emitted: Vec<Message>,
    pub status: TransitionStatus,
    pub logs: Vec<LogEntry>,
    pub duration_ns: u64,
    /// Digest of state before this transition ran.
    /// Set by the runtime from `TransitionInput.state.digest`.
    pub state_before_digest: ContentDigest,
    /// Digest of state after this transition committed.
    /// Initialised to `state_before_digest` by the runtime (correct for non-Ok
    /// transitions where state is unchanged); the control-plane handler updates
    /// this to the real post-commit digest after a successful state commit.
    pub state_after_digest: ContentDigest,
}

/// The outcome status of a transition execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TransitionStatus {
    Ok,
    /// WASM function returned an error result.
    Failed {
        reason: String,
    },
    /// WASM execution trapped (e.g. unreachable instruction).
    Panicked {
        trap: String,
    },
    /// Fuel, memory, or time limit exceeded.
    LimitExceeded {
        limit: LimitKind,
    },
    /// State commit failed due to revision mismatch (optimistic concurrency).
    /// On direct-invocation path: returned to caller for retry.
    /// On message-triggered path: Cell Executor retries internally.
    Conflict {
        expected: u64,
        actual: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LimitKind {
    Memory,
    Fuel,
    Time,
}

/// A single structured log entry emitted by a cell during a transition.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub level: LogLevel,
    pub message: String,
    pub fields: std::collections::BTreeMap<String, serde_json::Value>,
    pub timestamp: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LogLevel {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
}
