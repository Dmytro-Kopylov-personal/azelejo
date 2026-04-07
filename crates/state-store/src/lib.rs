use azulejos_core::error::Result;
use azulejos_core::ids::{CellId, TransitionId};
use azulejos_core::state::{CellState, StatePatch, StateRevision};

/// Trait for the cell state persistence layer.
///
/// Backend: SQLite (source of truth).
/// Concurrency: optimistic — commits are rejected if the stored revision
/// does not match `expected_revision`.
#[async_trait::async_trait]
pub trait StateStore: Send + Sync {
    /// Load the current state and revision for a cell.
    async fn load(&self, cell_id: &CellId) -> Result<CellState>;

    /// Apply a patch, committing only if `stored_revision == expected_revision`.
    /// On success, returns the new revision.
    async fn commit(
        &self,
        cell_id: &CellId,
        patch: StatePatch,
        expected_revision: u64,
        transition_id: TransitionId,
    ) -> Result<u64>;

    /// Full revision history for a cell.
    async fn history(&self, cell_id: &CellId) -> Result<Vec<StateRevision>>;
}

pub mod schema;
pub mod sqlite;
pub mod in_memory;
pub mod cell_registry;

pub use cell_registry::{CellRegistry, InMemoryCellRegistry, SqliteCellRegistry};
pub use in_memory::InMemoryStateStore;
pub use sqlite::SqliteStateStore;
