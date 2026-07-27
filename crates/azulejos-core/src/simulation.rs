use crate::ids::{CellId, ChannelId};
use crate::message::DropReason;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

// ── Tick history ──────────────────────────────────────────────────────────────

/// A message that was dropped during a tick (by policy or by failure scenario).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DroppedMessage {
    pub cell_id: CellId,
    pub channel_id: ChannelId,
    pub reason: DropReason,
}

/// Per-epoch execution summary written to TickHistory at the end of each tick.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TickEpochRecord {
    pub epoch: u64,
    /// Per-cell outcomes (reuses the same shape as TickResponse.results).
    pub cell_results: Vec<CellEpochResult>,
    /// All messages dropped this epoch (policy rejections + scenario drops).
    pub dropped_messages: Vec<DroppedMessage>,
}

/// Minimal per-cell result stored in tick history.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CellEpochResult {
    pub cell_id: String,
    pub skipped: bool,
    pub failed: bool,
    /// The transition ID assigned to this cell's execution during the tick.
    /// `None` for skipped cells or records produced by diff/simulate runs.
    #[serde(default)]
    pub transition_id: Option<String>,
}

// ── Failure scenarios ─────────────────────────────────────────────────────────

/// A controlled failure injected into tick execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum FailureScenario {
    /// Drop ALL outgoing messages from the matched cell/channel (None = wildcard).
    MessageDrop {
        cell_id: Option<CellId>,
        channel_id: Option<ChannelId>,
    },
    /// Skip WASM execution for this cell for `remaining_ticks` ticks, marking it Failed.
    CellFault {
        cell_id: CellId,
        remaining_ticks: u32,
    },
    /// Suspend a cell for `remaining_ticks` ticks, then allow it to recover.
    CellSuspend {
        cell_id: CellId,
        remaining_ticks: u32,
    },
    /// Inject `count` synthetic messages into cell's mailbox at tick start.
    MailboxFlood {
        cell_id: CellId,
        channel_id: ChannelId,
        count: u32,
    },
    /// Multiply the cell's fuel_limit by `factor` (0.0–1.0) during this tick.
    FuelReduction { cell_id: CellId, factor: f64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ScenarioId(pub Uuid);

impl ScenarioId {
    pub fn new() -> Self {
        ScenarioId(Uuid::new_v4())
    }
}

impl Default for ScenarioId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for ScenarioId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::str::FromStr for ScenarioId {
    type Err = uuid::Error;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(ScenarioId(Uuid::parse_str(s)?))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisteredScenario {
    pub id: ScenarioId,
    pub scenario: FailureScenario,
    pub created_epoch: u64,
}

// ── Invariants ────────────────────────────────────────────────────────────────

/// An assertion about system behavior, evaluated against tick history.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum InvariantKind {
    /// No messages were dropped for the matched cell/channel (None = any).
    NoDroppedMessages {
        cell_id: Option<CellId>,
        channel_id: Option<ChannelId>,
    },
    /// `state[key] == expected_value` in the cell's current state.
    StateKeyEquals {
        cell_id: CellId,
        key: String,
        expected_value: serde_json::Value,
    },
    /// The cell never reached Terminated status (checked at eval time against registry).
    CellNotTerminated { cell_id: CellId },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct InvariantId(pub Uuid);

impl InvariantId {
    pub fn new() -> Self {
        InvariantId(Uuid::new_v4())
    }
}

impl Default for InvariantId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for InvariantId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::str::FromStr for InvariantId {
    type Err = uuid::Error;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(InvariantId(Uuid::parse_str(s)?))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisteredInvariant {
    pub id: InvariantId,
    pub name: String,
    pub kind: InvariantKind,
    pub created_epoch: u64,
}

/// A single invariant violation discovered during a check.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InvariantViolation {
    pub epoch: u64,
    pub description: String,
}

/// Result of evaluating an invariant.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InvariantCheckResult {
    pub invariant_id: InvariantId,
    pub pass: bool,
    pub violations: Vec<InvariantViolation>,
}
