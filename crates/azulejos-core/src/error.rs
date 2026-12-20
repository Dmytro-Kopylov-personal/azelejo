use thiserror::Error;

#[derive(Debug, Error)]
pub enum AzulejosError {
    #[error("cell not found: {0}")]
    CellNotFound(String),

    #[error("module not found: {0}")]
    ModuleNotFound(String),

    #[error("edge not found: {0}")]
    EdgeNotFound(String),

    #[error("audit record not found: {0}")]
    AuditRecordNotFound(String),

    #[error("receipt not found: {0}")]
    ReceiptNotFound(String),

    #[error("snapshot not found: {0}")]
    SnapshotNotFound(String),

    #[error("interaction denied: {0}")]
    InteractionDenied(String),

    #[error("cell is not idle (current status: {0})")]
    CellNotIdle(String),

    #[error("invalid lifecycle transition: {0}")]
    InvalidLifecycleTransition(String),

    #[error("state revision conflict: expected {expected}, found {actual}")]
    RevisionConflict { expected: u64, actual: u64 },

    #[error("mailbox full for cell {0}")]
    MailboxFull(String),

    #[error("policy violation: {0}")]
    PolicyViolation(String),

    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("graph contains a cycle at cell {0}; tick mode requires a DAG")]
    GraphCycle(String),

    #[error("storage error: {0}")]
    Storage(String),

    #[error("wasm error: {0}")]
    Wasm(String),

    /// Module violates the replay/determinism contract (upload-time validation).
    #[error("determinism contract: {0}")]
    DeterminismContract(String),

    #[error("internal error: {0}")]
    Internal(String),
}

pub type Result<T> = std::result::Result<T, AzulejosError>;
