use crate::ids::{ChannelId, ContentDigest, PolicyId};
use serde::{Deserialize, Serialize};

/// Execution constraints and permissions for a cell.
/// Policy is content-addressed: same document → same digest.
/// A cell's policy is immutable for its lifetime. To change policy,
/// terminate the cell and create a new one.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Policy {
    pub id: PolicyId,
    pub memory_limit_bytes: u64,
    pub time_limit_ms: u64,
    /// WASM instruction budget (wasmtime fuel).
    pub fuel_limit: u64,
    /// Max messages in this cell's mailbox inbox. Default: 256.
    pub mailbox_capacity: usize,
    /// Channels this cell is permitted to send/receive on.
    pub allowed_channels: Vec<ChannelId>,
    pub state_permissions: StatePermissions,
    pub allowed_effects: Vec<EffectKind>,
    /// SHA-256 of the canonical JSON serialization of this policy.
    pub digest: ContentDigest,
}

impl Policy {
    /// Sensible defaults for a basic worker cell.
    pub fn default_worker() -> Self {
        let mut p = Policy {
            id: PolicyId(String::new()),
            memory_limit_bytes: 64 * 1024 * 1024, // 64 MiB
            time_limit_ms: 5_000,
            fuel_limit: 1_000_000_000,
            mailbox_capacity: 256,
            allowed_channels: vec![],
            state_permissions: StatePermissions::ReadWrite,
            allowed_effects: vec![],
            digest: ContentDigest(String::new()),
        };
        // Compute and assign digest
        let digest = ContentDigest::of_json(&p).expect("policy serialization is infallible");
        p.digest = digest.clone();
        p.id = PolicyId(digest.0);
        p
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum StatePermissions {
    None,
    Read,
    ReadWrite,
}

/// Declared side-effect kinds a cell may perform.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EffectKind {
    Log,
    Metric,
    ExternalHttp,
    // Extend as needed
}
