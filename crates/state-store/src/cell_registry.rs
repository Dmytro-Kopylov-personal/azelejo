use azulejos_core::cell::{Cell, CellStatus};
use azulejos_core::error::{AzulejosError, Result};
use azulejos_core::ids::CellId;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

/// Registry of deployed cells, keyed by `CellId`.
///
/// Provides lifecycle management: register new cells, look them up,
/// list all cells, and update status as cells transition through their
/// lifecycle state machine.
#[async_trait::async_trait]
pub trait CellRegistry: Send + Sync {
    /// Register a newly created cell.
    async fn register(&self, cell: Cell) -> Result<()>;

    /// Retrieve a cell by ID. Returns `CellNotFound` if absent.
    async fn get(&self, id: &CellId) -> Result<Cell>;

    /// List all registered cells.
    async fn list(&self) -> Result<Vec<Cell>>;

    /// Update the lifecycle status of a cell in place.
    async fn update_status(&self, id: &CellId, status: CellStatus) -> Result<()>;

    /// Atomically check that the cell is `Idle` and set it to `Running`.
    ///
    /// Returns `Ok(())` if the claim succeeded, or an error if the cell is not
    /// idle (status conflict) or not found. This prevents the TOCTOU race where
    /// two concurrent invoke requests both observe `Idle` before either sets `Running`.
    async fn try_claim_running(&self, id: &CellId) -> Result<()>;
}

/// In-memory `CellRegistry` backed by a `RwLock<HashMap>`.
///
/// Suitable for M1/testing. Not persistent across restarts.
pub struct InMemoryCellRegistry {
    cells: Arc<RwLock<HashMap<CellId, Cell>>>,
}

impl InMemoryCellRegistry {
    pub fn new() -> Self {
        Self {
            cells: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}

impl Default for InMemoryCellRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl CellRegistry for InMemoryCellRegistry {
    async fn register(&self, cell: Cell) -> Result<()> {
        self.cells.write().await.insert(cell.id.clone(), cell);
        Ok(())
    }

    async fn get(&self, id: &CellId) -> Result<Cell> {
        self.cells
            .read()
            .await
            .get(id)
            .cloned()
            .ok_or_else(|| AzulejosError::CellNotFound(id.to_string()))
    }

    async fn list(&self) -> Result<Vec<Cell>> {
        Ok(self.cells.read().await.values().cloned().collect())
    }

    async fn update_status(&self, id: &CellId, status: CellStatus) -> Result<()> {
        let mut map = self.cells.write().await;
        match map.get_mut(id) {
            Some(cell) => {
                cell.status = status;
                Ok(())
            }
            None => Err(AzulejosError::CellNotFound(id.to_string())),
        }
    }

    async fn try_claim_running(&self, id: &CellId) -> Result<()> {
        let mut map = self.cells.write().await;
        match map.get_mut(id) {
            None => Err(AzulejosError::CellNotFound(id.to_string())),
            Some(cell) if cell.status != CellStatus::Idle => {
                Err(AzulejosError::CellNotIdle(format!("{:?}", cell.status)))
            }
            Some(cell) => {
                cell.status = CellStatus::Running;
                Ok(())
            }
        }
    }
}
