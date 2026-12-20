use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use uuid::Uuid;

use crate::cell::Cell;
use crate::graph::{Edge, NodeRole};
use crate::ids::CellId;
use crate::message::Message;
use crate::state::CellState;

/// Unique identifier for a runtime snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SnapshotId(pub Uuid);

impl SnapshotId {
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

impl Default for SnapshotId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for SnapshotId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "snapshot:{}", self.0)
    }
}

/// A node in the graph as captured in a snapshot (cell_id + role).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphNode {
    pub cell_id: CellId,
    pub role: NodeRole,
}

/// Lightweight metadata about a snapshot (no payload).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotMeta {
    pub id: SnapshotId,
    /// Epoch value at the moment the snapshot was taken.
    pub epoch: u64,
    pub taken_at: DateTime<Utc>,
    pub cell_count: usize,
}

/// Full point-in-time capture of the entire runtime state.
///
/// A snapshot captures:
/// - the global epoch counter
/// - all registered cells (metadata + policy)
/// - current state for each cell
/// - graph nodes and active edges
/// - all pending mailbox messages
///
/// Restoring a snapshot rewinds the runtime to exactly this state, enabling
/// deterministic replay from any recorded checkpoint.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Snapshot {
    pub id: SnapshotId,
    /// Epoch value at the moment the snapshot was taken.
    pub epoch: u64,
    pub taken_at: DateTime<Utc>,
    /// All registered cells at snapshot time.
    pub cells: Vec<Cell>,
    /// Current state for each cell at snapshot time.
    pub cell_states: Vec<CellState>,
    /// Graph nodes (cell_id + role).
    pub graph_nodes: Vec<GraphNode>,
    /// Active graph edges at snapshot time.
    pub edges: Vec<Edge>,
    /// All non-empty mailboxes at snapshot time, keyed by recipient cell_id.
    pub mailboxes: BTreeMap<CellId, Vec<Message>>,
}

impl Snapshot {
    pub fn meta(&self) -> SnapshotMeta {
        SnapshotMeta {
            id: self.id.clone(),
            epoch: self.epoch,
            taken_at: self.taken_at,
            cell_count: self.cells.len(),
        }
    }
}
