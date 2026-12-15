use azulejos_core::error::{AzulejosError, Result};
use azulejos_core::graph::{Edge, EdgeDirection, EdgeKind, NodeRole};
use azulejos_core::ids::{CellId, ChannelId, EdgeId};
use petgraph::stable_graph::{EdgeIndex, NodeIndex, StableDiGraph};
use rusqlite::params;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use tracing::debug;
use uuid::Uuid;

// ── Helper parsers ────────────────────────────────────────────────────────────

fn parse_cell_id(s: &str) -> Result<CellId> {
    Uuid::parse_str(s)
        .map(CellId)
        .map_err(|e| AzulejosError::Storage(format!("invalid cell_id UUID '{s}': {e}")))
}

fn parse_edge_id(s: &str) -> Result<EdgeId> {
    Uuid::parse_str(s)
        .map(EdgeId)
        .map_err(|e| AzulejosError::Storage(format!("invalid edge_id UUID '{s}': {e}")))
}

fn conn_err(e: impl std::fmt::Display) -> AzulejosError {
    AzulejosError::Storage(format!("conn lock poisoned: {e}"))
}

fn lock_err(label: &str, e: impl std::fmt::Display) -> AzulejosError {
    AzulejosError::Storage(format!("{label} lock poisoned: {e}"))
}

// ── SqlitePetgraphStore ───────────────────────────────────────────────────────

/// SQLite-backed graph store with an in-memory petgraph index for fast traversal.
///
/// SQLite is the durable source of truth; the petgraph `StableDiGraph` is rebuilt
/// from SQLite at construction and kept in sync with every write.
///
/// `StableDiGraph` is used (rather than `DiGraph`) so that `remove_edge` does not
/// invalidate the edge indices of other edges — this keeps `edge_index` correct.
pub struct SqlitePetgraphStore {
    conn: Arc<Mutex<rusqlite::Connection>>,
    graph: Arc<RwLock<StableDiGraph<CellId, EdgeId>>>,
    /// CellId → petgraph NodeIndex (O(1) lookup).
    node_index: Arc<RwLock<HashMap<CellId, NodeIndex>>>,
    /// EdgeId → petgraph EdgeIndex (O(1) lookup for removal).
    edge_index: Arc<RwLock<HashMap<EdgeId, EdgeIndex>>>,
}

impl SqlitePetgraphStore {
    pub fn new(conn: Arc<Mutex<rusqlite::Connection>>) -> Result<Self> {
        let store = Self {
            conn,
            graph: Arc::new(RwLock::new(StableDiGraph::new())),
            node_index: Arc::new(RwLock::new(HashMap::new())),
            edge_index: Arc::new(RwLock::new(HashMap::new())),
        };
        store.rebuild_from_db()?;
        Ok(store)
    }

    /// Reads all nodes and active edges from SQLite and populates the in-memory graph.
    fn rebuild_from_db(&self) -> Result<()> {
        // Phase 1: read from DB under conn lock, then release it.
        let (node_rows, edge_rows) = {
            let conn = self.conn.lock().map_err(conn_err)?;

            let node_rows: Vec<String> = {
                let mut stmt = conn
                    .prepare("SELECT cell_id FROM graph_nodes")
                    .map_err(|e| AzulejosError::Storage(e.to_string()))?;
                let rows = stmt
                    .query_map([], |row| row.get(0))
                    .map_err(|e| AzulejosError::Storage(e.to_string()))?
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(|e| AzulejosError::Storage(e.to_string()))?;
                rows
            };

            let edge_rows: Vec<(String, String, String)> = {
                let mut stmt = conn
                    .prepare("SELECT id, from_cell, to_cell FROM graph_edges WHERE active=1")
                    .map_err(|e| AzulejosError::Storage(e.to_string()))?;
                let rows = stmt
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                    .map_err(|e| AzulejosError::Storage(e.to_string()))?
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(|e| AzulejosError::Storage(e.to_string()))?;
                rows
            };

            (node_rows, edge_rows)
        };

        // Phase 2: populate in-memory graph (conn lock already released).
        let mut graph = self.graph.write().map_err(|e| lock_err("graph", e))?;
        let mut node_index = self
            .node_index
            .write()
            .map_err(|e| lock_err("node_index", e))?;
        let mut edge_index = self
            .edge_index
            .write()
            .map_err(|e| lock_err("edge_index", e))?;

        for cell_id_str in node_rows {
            let cell_id = match parse_cell_id(&cell_id_str) {
                Ok(id) => id,
                Err(e) => {
                    tracing::error!(raw = %cell_id_str, error = %e, "skipping malformed cell_id in graph_nodes during rebuild");
                    continue;
                }
            };
            let idx = graph.add_node(cell_id.clone());
            node_index.insert(cell_id, idx);
        }

        for (edge_id_str, from_str, to_str) in edge_rows {
            let edge_id = match parse_edge_id(&edge_id_str) {
                Ok(id) => id,
                Err(e) => {
                    tracing::error!(raw = %edge_id_str, error = %e, "skipping malformed edge_id in graph_edges during rebuild");
                    continue;
                }
            };
            let from = match parse_cell_id(&from_str) {
                Ok(id) => id,
                Err(e) => {
                    tracing::error!(raw = %from_str, error = %e, "skipping edge with malformed from_cell during rebuild");
                    continue;
                }
            };
            let to = match parse_cell_id(&to_str) {
                Ok(id) => id,
                Err(e) => {
                    tracing::error!(raw = %to_str, error = %e, "skipping edge with malformed to_cell during rebuild");
                    continue;
                }
            };

            if let (Some(&from_idx), Some(&to_idx)) = (node_index.get(&from), node_index.get(&to)) {
                let eidx = graph.add_edge(from_idx, to_idx, edge_id.clone());
                edge_index.insert(edge_id, eidx);
            } else {
                tracing::error!(edge_id = ?edge_id, %from, %to, "edge references unknown node during rebuild — skipping petgraph sync (SQLite record retained)");
            }
        }

        Ok(())
    }
}

#[async_trait::async_trait]
impl crate::GraphStore for SqlitePetgraphStore {
    async fn add_node(&self, cell_id: &CellId, role: NodeRole) -> Result<()> {
        let role_json = serde_json::to_string(&role)?;
        let cell_id_str = cell_id.0.to_string();

        {
            let conn = self.conn.lock().map_err(conn_err)?;
            conn.execute(
                "INSERT OR IGNORE INTO graph_nodes (cell_id, role) VALUES (?1, ?2)",
                params![cell_id_str, role_json],
            )
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;
        }

        // Mirror into petgraph if not already present.
        let mut graph = self.graph.write().map_err(|e| lock_err("graph", e))?;
        let mut node_index = self
            .node_index
            .write()
            .map_err(|e| lock_err("node_index", e))?;
        if !node_index.contains_key(cell_id) {
            let idx = graph.add_node(cell_id.clone());
            node_index.insert(cell_id.clone(), idx);
        }

        debug!(cell_id = %cell_id, "graph node added");
        Ok(())
    }

    async fn add_edge(&self, from: CellId, to: CellId, kind: EdgeKind) -> Result<EdgeId> {
        let edge_id = EdgeId::new();
        let kind_json = serde_json::to_string(&kind)?;
        let edge_id_str = edge_id.0.to_string();
        let from_str = from.0.to_string();
        let to_str = to.0.to_string();

        {
            let conn = self.conn.lock().map_err(conn_err)?;

            // Validate both nodes exist before inserting.
            let from_count: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM graph_nodes WHERE cell_id = ?1",
                    params![from_str],
                    |row| row.get(0),
                )
                .map_err(|e| AzulejosError::Storage(e.to_string()))?;
            if from_count == 0 {
                return Err(AzulejosError::CellNotFound(format!(
                    "from cell {from_str} is not a registered graph node"
                )));
            }

            let to_count: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM graph_nodes WHERE cell_id = ?1",
                    params![to_str],
                    |row| row.get(0),
                )
                .map_err(|e| AzulejosError::Storage(e.to_string()))?;
            if to_count == 0 {
                return Err(AzulejosError::CellNotFound(format!(
                    "to cell {to_str} is not a registered graph node"
                )));
            }

            conn.execute(
                "INSERT INTO graph_edges (id, from_cell, to_cell, kind_json, active) \
                 VALUES (?1, ?2, ?3, ?4, 1)",
                params![edge_id_str, from_str, to_str, kind_json],
            )
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;
        }

        // Mirror into petgraph.
        let mut graph = self.graph.write().map_err(|e| lock_err("graph", e))?;
        let node_index = self
            .node_index
            .read()
            .map_err(|e| lock_err("node_index", e))?;
        let mut edge_index = self
            .edge_index
            .write()
            .map_err(|e| lock_err("edge_index", e))?;
        if let (Some(&from_idx), Some(&to_idx)) = (node_index.get(&from), node_index.get(&to)) {
            let eidx = graph.add_edge(from_idx, to_idx, edge_id.clone());
            edge_index.insert(edge_id.clone(), eidx);
        } else {
            // Both nodes were just validated to exist in SQLite, so a missing
            // petgraph entry indicates a desync (e.g. prior lock-poison recovery).
            // The edge is durable in SQLite; log so an operator can investigate.
            tracing::error!(edge_id = ?edge_id, %from, %to, "petgraph node missing after SQLite validation — edge committed but petgraph not updated");
        }

        debug!(edge_id = ?edge_id, from = %from, to = %to, "graph edge added");
        Ok(edge_id)
    }

    async fn remove_edge(&self, edge_id: &EdgeId) -> Result<()> {
        let edge_id_str = edge_id.0.to_string();

        {
            let conn = self.conn.lock().map_err(conn_err)?;
            let updated = conn
                .execute(
                    "UPDATE graph_edges SET active=0 WHERE id=?1",
                    params![edge_id_str],
                )
                .map_err(|e| AzulejosError::Storage(e.to_string()))?;

            if updated == 0 {
                return Err(AzulejosError::EdgeNotFound(edge_id_str));
            }
        }

        // Remove from petgraph; StableDiGraph leaves other indices intact.
        let mut graph = self.graph.write().map_err(|e| lock_err("graph", e))?;
        let mut edge_index = self
            .edge_index
            .write()
            .map_err(|e| lock_err("edge_index", e))?;
        if let Some(eidx) = edge_index.remove(edge_id) {
            graph.remove_edge(eidx);
        }

        debug!(edge_id = ?edge_id, "graph edge removed");
        Ok(())
    }

    async fn validate_message_route(
        &self,
        from: &CellId,
        to: &CellId,
        channel: &ChannelId,
    ) -> Result<bool> {
        let from_str = from.0.to_string();
        let to_str = to.0.to_string();

        let conn = self.conn.lock().map_err(conn_err)?;

        // Fetch both direct (from→to) and reverse (to→from) edges so we can
        // honour Bidirectional edges for the reverse direction.
        let mut stmt = conn
            .prepare(
                "SELECT kind_json, from_cell FROM graph_edges \
                 WHERE ((from_cell=?1 AND to_cell=?2) \
                     OR (from_cell=?2 AND to_cell=?1)) \
                 AND active=1",
            )
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        let rows: Vec<(String, String)> = stmt
            .query_map(params![from_str, to_str], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .map_err(|e| AzulejosError::Storage(e.to_string()))?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        for (kind_json, edge_from_str) in rows {
            let kind: EdgeKind = serde_json::from_str(&kind_json)?;
            let is_direct = edge_from_str == from_str;

            if let EdgeKind::MessageChannel {
                channels,
                direction,
            } = kind
            {
                if is_direct && channels.contains(channel) {
                    return Ok(true);
                }
                // Reverse edge is valid only if Bidirectional.
                if !is_direct
                    && direction == EdgeDirection::Bidirectional
                    && channels.contains(channel)
                {
                    return Ok(true);
                }
            }
        }

        Ok(false)
    }

    async fn get_neighbors(&self, cell_id: &CellId) -> Result<Vec<Edge>> {
        let cell_id_str = cell_id.0.to_string();
        let conn = self.conn.lock().map_err(conn_err)?;
        query_edges(
            &conn,
            "SELECT id, from_cell, to_cell, kind_json FROM graph_edges \
             WHERE (from_cell=?1 OR to_cell=?1) AND active=1",
            params![cell_id_str],
        )
    }

    async fn list_edges(&self) -> Result<Vec<Edge>> {
        let conn = self.conn.lock().map_err(conn_err)?;
        query_edges(
            &conn,
            "SELECT id, from_cell, to_cell, kind_json FROM graph_edges WHERE active=1",
            params![],
        )
    }

    async fn topological_order(&self) -> Result<Vec<CellId>> {
        use petgraph::Direction;
        use std::collections::BTreeSet;

        let graph = self.graph.read().map_err(|e| lock_err("graph", e))?;
        let node_index = self
            .node_index
            .read()
            .map_err(|e| lock_err("node_index", e))?;

        // Build a reverse lookup: NodeIndex → CellId
        let index_to_cell: HashMap<NodeIndex, CellId> = node_index
            .iter()
            .map(|(cell, idx)| (*idx, cell.clone()))
            .collect();

        // Canonical Kahn's algorithm with a BTreeSet keyed by (Uuid, NodeIndex).
        // Unlike petgraph::algo::toposort (whose tie-breaking depends on NodeIndex
        // insertion order / DB row order), this guarantees an identical execution
        // order across restarts, replays, and snapshot restores.
        let mut in_degree: HashMap<NodeIndex, usize> = HashMap::with_capacity(graph.node_count());
        let mut ready: BTreeSet<(Uuid, NodeIndex)> = BTreeSet::new();

        for idx in graph.node_indices() {
            let deg = graph.neighbors_directed(idx, Direction::Incoming).count();
            in_degree.insert(idx, deg);
            if deg == 0 {
                if let Some(cell) = index_to_cell.get(&idx) {
                    ready.insert((cell.0, idx));
                }
            }
        }

        let mut result = Vec::with_capacity(graph.node_count());
        while let Some((uuid, idx)) = ready.pop_first() {
            result.push(CellId(uuid));
            for neighbor in graph.neighbors_directed(idx, Direction::Outgoing) {
                if let Some(deg) = in_degree.get_mut(&neighbor) {
                    *deg = deg.saturating_sub(1);
                    if *deg == 0 {
                        if let Some(cell) = index_to_cell.get(&neighbor) {
                            ready.insert((cell.0, neighbor));
                        }
                    }
                }
            }
        }

        if result.len() != graph.node_count() {
            let cycle_cell = in_degree
                .iter()
                .filter(|(_, &deg)| deg > 0)
                .filter_map(|(idx, _)| index_to_cell.get(idx).map(|c| c.0))
                .min()
                .map(|u| u.to_string())
                .unwrap_or_else(|| "unknown".into());
            return Err(AzulejosError::GraphCycle(cycle_cell));
        }

        Ok(result)
    }

    async fn list_nodes(&self) -> Result<Vec<azulejos_core::snapshot::GraphNode>> {
        let conn = self.conn.lock().map_err(conn_err)?;
        let mut stmt = conn
            .prepare("SELECT cell_id, role FROM graph_nodes")
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        let rows: Vec<(String, String)> = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .map_err(|e| AzulejosError::Storage(e.to_string()))?
            .collect::<std::result::Result<_, _>>()
            .map_err(|e| AzulejosError::Storage(e.to_string()))?;

        rows.into_iter()
            .map(|(cell_id_str, role_json)| {
                Ok(azulejos_core::snapshot::GraphNode {
                    cell_id: parse_cell_id(&cell_id_str)?,
                    role: serde_json::from_str(&role_json)?,
                })
            })
            .collect()
    }

    async fn restore_all(
        &self,
        nodes: Vec<azulejos_core::snapshot::GraphNode>,
        edges: Vec<azulejos_core::graph::Edge>,
    ) -> Result<()> {
        {
            let mut conn = self.conn.lock().map_err(conn_err)?;
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|e| AzulejosError::Storage(e.to_string()))?;

            tx.execute_batch("DELETE FROM graph_nodes; DELETE FROM graph_edges;")
                .map_err(|e| AzulejosError::Storage(e.to_string()))?;

            for node in &nodes {
                let cell_id_str = node.cell_id.0.to_string();
                let role_json = serde_json::to_string(&node.role)?;
                tx.execute(
                    "INSERT INTO graph_nodes (cell_id, role) VALUES (?, ?)",
                    params![cell_id_str, role_json],
                )
                .map_err(|e| AzulejosError::Storage(e.to_string()))?;
            }

            for edge in &edges {
                let edge_id_str = edge.id.0.to_string();
                let from_str = edge.from.0.to_string();
                let to_str = edge.to.0.to_string();
                let kind_json = serde_json::to_string(&edge.kind)?;
                tx.execute(
                    "INSERT INTO graph_edges (id, from_cell, to_cell, kind_json, active) \
                     VALUES (?, ?, ?, ?, 1)",
                    params![edge_id_str, from_str, to_str, kind_json],
                )
                .map_err(|e| AzulejosError::Storage(e.to_string()))?;
            }

            tx.commit()
                .map_err(|e| AzulejosError::Storage(e.to_string()))?;
        }

        // Rebuild the in-memory petgraph index from scratch.
        {
            let mut graph = self.graph.write().map_err(|e| lock_err("graph", e))?;
            let mut node_index = self
                .node_index
                .write()
                .map_err(|e| lock_err("node_index", e))?;
            let mut edge_index = self
                .edge_index
                .write()
                .map_err(|e| lock_err("edge_index", e))?;

            *graph = petgraph::stable_graph::StableDiGraph::new();
            node_index.clear();
            edge_index.clear();

            for node in &nodes {
                let idx = graph.add_node(node.cell_id.clone());
                node_index.insert(node.cell_id.clone(), idx);
            }

            for edge in &edges {
                if let (Some(&from_idx), Some(&to_idx)) =
                    (node_index.get(&edge.from), node_index.get(&edge.to))
                {
                    let eidx = graph.add_edge(from_idx, to_idx, edge.id.clone());
                    edge_index.insert(edge.id.clone(), eidx);
                }
            }
        }

        Ok(())
    }
}

/// Execute a parameterised SELECT and return a `Vec<Edge>`.
fn query_edges(
    conn: &rusqlite::Connection,
    sql: &str,
    params: impl rusqlite::Params,
) -> Result<Vec<Edge>> {
    let mut stmt = conn
        .prepare(sql)
        .map_err(|e| AzulejosError::Storage(e.to_string()))?;

    let edges = stmt
        .query_map(params, |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ))
        })
        .map_err(|e| AzulejosError::Storage(e.to_string()))?
        .map(|row| -> Result<Edge> {
            let (id_str, from_str, to_str, kind_json) =
                row.map_err(|e| AzulejosError::Storage(e.to_string()))?;
            Ok(Edge {
                id: parse_edge_id(&id_str)?,
                from: parse_cell_id(&from_str)?,
                to: parse_cell_id(&to_str)?,
                kind: serde_json::from_str(&kind_json)?,
                active: true,
            })
        })
        .collect::<Result<Vec<_>>>()?;

    Ok(edges)
}

// ── InMemoryGraphStore ────────────────────────────────────────────────────────

/// No-op graph store for integration tests that don't exercise graph functionality.
pub struct InMemoryGraphStore;

#[async_trait::async_trait]
impl crate::GraphStore for InMemoryGraphStore {
    async fn add_node(&self, cell_id: &CellId, role: NodeRole) -> Result<()> {
        debug!(cell_id = %cell_id, ?role, "add_node (no-op)");
        Ok(())
    }

    async fn add_edge(&self, from: CellId, to: CellId, _kind: EdgeKind) -> Result<EdgeId> {
        debug!(from = %from, to = %to, "add_edge (no-op)");
        Ok(EdgeId::new())
    }

    async fn remove_edge(&self, edge_id: &EdgeId) -> Result<()> {
        debug!(?edge_id, "remove_edge (no-op)");
        Ok(())
    }

    async fn validate_message_route(
        &self,
        from: &CellId,
        to: &CellId,
        channel: &ChannelId,
    ) -> Result<bool> {
        // IMPORTANT: This implementation always returns false (deny-all).
        // Do NOT use InMemoryGraphStore in tests that exercise message routing —
        // all route validation will silently fail. Use SqlitePetgraphStore instead.
        debug!(from = %from, to = %to, channel = %channel.0, "validate_message_route (no-op → deny)");
        Ok(false)
    }

    async fn get_neighbors(&self, cell_id: &CellId) -> Result<Vec<Edge>> {
        debug!(cell_id = %cell_id, "get_neighbors (no-op)");
        Ok(vec![])
    }

    async fn list_edges(&self) -> Result<Vec<Edge>> {
        debug!("list_edges (no-op)");
        Ok(vec![])
    }

    async fn topological_order(&self) -> Result<Vec<CellId>> {
        debug!("topological_order (no-op → empty)");
        Ok(vec![])
    }

    async fn list_nodes(&self) -> Result<Vec<azulejos_core::snapshot::GraphNode>> {
        debug!("list_nodes (no-op → empty)");
        Ok(vec![])
    }

    async fn restore_all(
        &self,
        _nodes: Vec<azulejos_core::snapshot::GraphNode>,
        _edges: Vec<azulejos_core::graph::Edge>,
    ) -> Result<()> {
        debug!("restore_all (no-op)");
        Ok(())
    }
}
