use azulejos_core::error::Result;
use azulejos_core::graph::{Edge, EdgeKind, NodeRole};
use azulejos_core::ids::{CellId, ChannelId, EdgeId};
use tracing::debug;

/// SQLite + petgraph-backed graph store. Full implementation in M4.
pub struct SqlitePetgraphStore;

#[async_trait::async_trait]
impl crate::GraphStore for SqlitePetgraphStore {
    async fn add_node(&self, cell_id: CellId, role: NodeRole) -> Result<()> {
        debug!(cell_id = %cell_id, ?role, "adding graph node (stub)");
        Ok(())
    }

    async fn add_edge(&self, from: CellId, to: CellId, _kind: EdgeKind) -> Result<EdgeId> {
        debug!(from = %from, to = %to, "adding graph edge (stub)");
        Ok(EdgeId::new())
    }

    async fn remove_edge(&self, edge_id: &EdgeId) -> Result<()> {
        debug!(?edge_id, "removing graph edge (stub)");
        Ok(())
    }

    async fn validate_message_route(
        &self,
        from: &CellId,
        to: &CellId,
        channel: &ChannelId,
    ) -> Result<bool> {
        debug!(from = %from, to = %to, channel = %channel.0, "validating route (stub → deny all)");
        Ok(false)
    }

    async fn get_neighbors(&self, cell_id: &CellId) -> Result<Vec<Edge>> {
        debug!(cell_id = %cell_id, "getting neighbors (stub)");
        Ok(vec![])
    }
}
