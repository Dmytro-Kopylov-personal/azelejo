use azulejos_core::error::Result;
use azulejos_core::ids::CellId;
use tracing::debug;

/// Spawn a cell executor task for the given cell.
/// Full implementation in M5: will await mailbox, drive transitions, handle retries.
pub async fn spawn(_cell_id: CellId) -> Result<crate::CellExecutorHandle> {
    debug!("spawning cell executor (stub)");
    Ok(crate::CellExecutorHandle {
        cell_id: _cell_id,
    })
}
