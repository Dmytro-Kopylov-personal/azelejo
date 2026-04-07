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
    async fn add_node(&self, cell_id: CellId, role: NodeRole) -> Result<()>;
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
    async fn get_neighbors(&self, cell_id: &CellId) -> Result<Vec<Edge>>;
}

pub mod store;
