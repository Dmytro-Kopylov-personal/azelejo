use azulejos_core::error::Result;
use azulejos_core::graph::{Edge, EdgeKind, NodeRole};
use azulejos_core::ids::{CellId, ChannelId, EdgeId};

/// Trait for the graph topology layer.
///
/// Backends: SQLite (durable) + petgraph in-memory index (fast traversal).
/// The graph is rebuilt from SQLite on startup.
/// Default deny: no edge = no interaction.
#[async_trait::async_trait]
pub trait GraphStore: Send + Sync {
    /// Register a cell as a node in the graph.
    ///
    /// **Idempotent**: calling `add_node` twice with the same `cell_id` is a no-op —
    /// the second call succeeds silently without updating the stored role.
    /// This matches `INSERT OR IGNORE` semantics in the SQLite backend.
    async fn add_node(&self, cell_id: &CellId, role: NodeRole) -> Result<()>;
    /// Add a directed edge between two cells. Returns the new EdgeId.
    async fn add_edge(&self, from: CellId, to: CellId, kind: EdgeKind) -> Result<EdgeId>;
    /// Soft-deletes the edge (marks inactive). Does not hard-delete.
    async fn remove_edge(&self, edge_id: &EdgeId) -> Result<()>;
    /// Returns true if an active MessageChannel edge exists between from→to
    /// that includes the given channel, considering edge direction.
    async fn validate_message_route(
        &self,
        from: &CellId,
        to: &CellId,
        channel: &ChannelId,
    ) -> Result<bool>;
    /// All active outgoing and incoming edges for a cell.
    async fn get_neighbors(&self, cell_id: &CellId) -> Result<Vec<Edge>>;
    /// All active edges in the graph.
    async fn list_edges(&self) -> Result<Vec<Edge>>;
    /// Returns all cell IDs in a valid topological execution order (sources first).
    ///
    /// Used by the tick engine to ensure cells execute in dependency order so
    /// that upstream cells always run before downstream cells within the same epoch.
    ///
    /// Returns an error if the graph contains a cycle.
    async fn topological_order(&self) -> Result<Vec<CellId>>;

    /// Dump all registered graph nodes (cell_id + role).
    /// Used by the snapshot engine.
    async fn list_nodes(&self) -> Result<Vec<azulejos_core::snapshot::GraphNode>>;

    /// Replace all nodes and edges with the provided snapshot data.
    ///
    /// Clears all existing nodes and edges, then re-inserts the provided data verbatim.
    /// Called exclusively by the snapshot restore path while the tick lock is held.
    async fn restore_all(
        &self,
        nodes: Vec<azulejos_core::snapshot::GraphNode>,
        edges: Vec<Edge>,
    ) -> Result<()>;
}

pub mod schema;
pub mod store;
