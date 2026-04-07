use crate::ids::{CellId, ModuleId};
use crate::graph::NodeRole;
use crate::policy::Policy;
use serde::{Deserialize, Serialize};

/// The lifecycle status of a cell.
///
/// State machine:
///   create_cell()  → Idle
///   Idle           → Running   (transition begins)
///   Running        → Idle      (transition completes or fails gracefully)
///   Running        → Failed    (executor task panic caught)
///   Any            → Suspended (DependsOn supervisor stops, lifecycle_coupled=true)
///   Suspended      → Idle      (supervisor restarts cell)
///   Any            → Terminated (terminate_cell() called — terminal, no transitions)
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CellStatus {
    Idle,
    Running,
    Suspended,
    Failed,
    Terminated,
}

/// A deployed execution unit: module + policy + identity + graph position.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Cell {
    pub id: CellId,
    pub module_id: ModuleId,
    /// Full policy document. `policy.id` is the content-addressed PolicyId.
    pub policy: Policy,
    pub role: NodeRole,
    pub status: CellStatus,
}

/// Summary view of a cell for list endpoints.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CellSummary {
    pub id: CellId,
    pub module_id: ModuleId,
    pub role: NodeRole,
    pub status: CellStatus,
}

impl From<&Cell> for CellSummary {
    fn from(c: &Cell) -> Self {
        Self {
            id: c.id.clone(),
            module_id: c.module_id.clone(),
            role: c.role.clone(),
            status: c.status.clone(),
        }
    }
}

/// Request to create a new cell.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateCellRequest {
    pub module_id: ModuleId,
    pub policy: Policy,
    pub role: NodeRole,
    /// Optional initial state document. Defaults to empty if not provided.
    pub initial_state: Option<std::collections::BTreeMap<String, crate::state::StateValue>>,
}
