use azulejos_core::error::Result;
use azulejos_core::ids::CellId;

/// The Cell Executor runs one tokio task per cell.
/// It awaits messages from the cell's mailbox and drives transitions.
///
/// Full implementation in M5. Stub here compiles the type boundary.
pub struct CellExecutorHandle {
    pub cell_id: CellId,
    // M5: tokio::task::JoinHandle<()>
}

pub mod executor;
