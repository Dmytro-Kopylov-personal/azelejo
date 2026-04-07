use crate::ids::{CellId, ChannelId, EdgeId, SchemaId};
use serde::{Deserialize, Serialize};

/// The role of a node (cell) in the graph topology.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeRole {
    /// General computation cell.
    Worker,
    /// Manages lifecycle of other cells (can inspect, restart, terminate via Supervisory edge).
    Supervisor,
    /// External-facing; receives inbound invocations and events.
    Gateway,
    /// Read-only observer; emits data, never receives commands.
    Sensor,
    /// Write-only effector; receives commands, never emits data.
    Actuator,
}

/// A typed directed edge between two cells.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Edge {
    pub id: EdgeId,
    pub from: CellId,
    pub to: CellId,
    pub kind: EdgeKind,
    /// Soft-delete flag. Removed edges are marked inactive rather than deleted,
    /// to avoid TOCTOU issues with in-flight messages. The Cell Executor
    /// re-validates channel permission at dequeue time.
    pub active: bool,
}

/// The type of relationship an edge represents.
///
/// `DataFlow` is reserved for post-v0. Synchronous output-piping semantics
/// require a separate execution path not defined in this version.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EdgeKind {
    /// Cells may exchange messages on the listed channels.
    MessageChannel {
        channels: Vec<ChannelId>,
        direction: EdgeDirection,
    },
    /// Cell `to` depends on cell `from` being alive.
    DependsOn {
        /// If true, when `from` stops, `to` is transitioned to Suspended.
        lifecycle_coupled: bool,
    },
    /// Cell `from` may manage cell `to`.
    Supervisory {
        can_inspect: bool,
        can_restart: bool,
        can_terminate: bool,
    },
    // DataFlow reserved — not implemented in v0
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EdgeDirection {
    /// Messages flow from → to only.
    Unidirectional,
    /// Messages may flow in either direction.
    Bidirectional,
}
