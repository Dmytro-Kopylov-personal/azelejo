use crate::ids::{ChannelId, ContentDigest, PolicyId};
use serde::{Deserialize, Serialize};

/// The verifiable constraint fields of a `Policy`.
///
/// This struct contains exactly the fields that are hashed to produce
/// `Policy::digest`. Exclude `id` and `digest` (self-referential) so that
/// external parties can verify a receipt's `policy_digest` by:
///
/// 1. Read the cell's policy from the API.
/// 2. Construct `PolicySpec` from the returned fields.
/// 3. `ContentDigest::of_json(&spec)` — must equal the receipt's `policy_digest`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PolicySpec {
    pub memory_limit_bytes: u64,
    pub time_limit_ms: u64,
    pub fuel_limit: u64,
    pub mailbox_capacity: usize,
    pub allowed_channels: Vec<ChannelId>,
    pub state_permissions: StatePermissions,
    pub allowed_effects: Vec<EffectKind>,
}

/// Execution constraints and permissions for a cell.
/// Policy is content-addressed: same document → same digest.
/// A cell's policy is immutable for its lifetime. To change policy,
/// terminate the cell and create a new one.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Policy {
    /// Derived from `digest`; equal to `digest.0`.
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
    /// SHA-256 of `ContentDigest::of_json(&PolicySpec { .. })`.
    /// Verifiable: reconstruct `PolicySpec` from these fields and re-hash.
    pub digest: ContentDigest,
}

impl Policy {
    /// Build a `Policy` from its constraint fields.
    ///
    /// Computes `digest = ContentDigest::of_json(&PolicySpec { .. })` so that
    /// the digest is verifiable without circular self-reference.
    pub fn new(spec: PolicySpec) -> Result<Self, serde_json::Error> {
        let digest = ContentDigest::of_json(&spec)?;
        Ok(Policy {
            id: PolicyId(digest.0.clone()),
            memory_limit_bytes: spec.memory_limit_bytes,
            time_limit_ms: spec.time_limit_ms,
            fuel_limit: spec.fuel_limit,
            mailbox_capacity: spec.mailbox_capacity,
            allowed_channels: spec.allowed_channels,
            state_permissions: spec.state_permissions,
            allowed_effects: spec.allowed_effects,
            digest,
        })
    }

    /// Returns the `PolicySpec` (the verifiable constraint fields).
    pub fn spec(&self) -> PolicySpec {
        PolicySpec {
            memory_limit_bytes: self.memory_limit_bytes,
            time_limit_ms: self.time_limit_ms,
            fuel_limit: self.fuel_limit,
            mailbox_capacity: self.mailbox_capacity,
            allowed_channels: self.allowed_channels.clone(),
            state_permissions: self.state_permissions.clone(),
            allowed_effects: self.allowed_effects.clone(),
        }
    }

    /// Sensible defaults for a basic worker cell.
    pub fn default_worker() -> Result<Self, serde_json::Error> {
        Self::new(PolicySpec {
            memory_limit_bytes: 64 * 1024 * 1024, // 64 MiB
            time_limit_ms: 5_000,
            fuel_limit: 1_000_000_000,
            mailbox_capacity: 256,
            allowed_channels: vec![],
            state_permissions: StatePermissions::ReadWrite,
            allowed_effects: vec![],
        })
    }

    /// Defaults for a Gateway cell: high mailbox capacity for front-door ingestion.
    pub fn default_gateway() -> Result<Self, serde_json::Error> {
        Self::new(PolicySpec {
            memory_limit_bytes: 64 * 1024 * 1024,
            time_limit_ms: 5_000,
            fuel_limit: 1_000_000_000,
            mailbox_capacity: 1024,
            allowed_channels: vec![],
            state_permissions: StatePermissions::ReadWrite,
            allowed_effects: vec![EffectKind::Log],
        })
    }

    /// Defaults for a Sensor cell: no inbox (mailbox_capacity = 0), emits only.
    pub fn default_sensor() -> Result<Self, serde_json::Error> {
        Self::new(PolicySpec {
            memory_limit_bytes: 32 * 1024 * 1024,
            time_limit_ms: 2_000,
            fuel_limit: 500_000_000,
            mailbox_capacity: 0,
            allowed_channels: vec![],
            state_permissions: StatePermissions::ReadWrite,
            allowed_effects: vec![EffectKind::Metric],
        })
    }

    /// Defaults for an Actuator cell: receive-heavy, no outbound messaging.
    pub fn default_actuator() -> Result<Self, serde_json::Error> {
        Self::new(PolicySpec {
            memory_limit_bytes: 64 * 1024 * 1024,
            time_limit_ms: 5_000,
            fuel_limit: 1_000_000_000,
            mailbox_capacity: 512,
            allowed_channels: vec![],
            state_permissions: StatePermissions::ReadWrite,
            allowed_effects: vec![EffectKind::ExternalHttp, EffectKind::Log],
        })
    }

    /// Defaults for a Supervisor cell: read-only state, lighter compute budget.
    pub fn default_supervisor() -> Result<Self, serde_json::Error> {
        Self::new(PolicySpec {
            memory_limit_bytes: 32 * 1024 * 1024,
            time_limit_ms: 2_000,
            fuel_limit: 500_000_000,
            mailbox_capacity: 64,
            allowed_channels: vec![],
            state_permissions: StatePermissions::Read,
            allowed_effects: vec![EffectKind::Log],
        })
    }

    /// Return the canonical default policy for the given `NodeRole`.
    pub fn default_for_role(role: &crate::graph::NodeRole) -> Result<Self, serde_json::Error> {
        use crate::graph::NodeRole;
        match role {
            NodeRole::Worker => Self::default_worker(),
            NodeRole::Gateway => Self::default_gateway(),
            NodeRole::Sensor => Self::default_sensor(),
            NodeRole::Actuator => Self::default_actuator(),
            NodeRole::Supervisor => Self::default_supervisor(),
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::ContentDigest;

    #[test]
    fn policy_digest_is_externally_verifiable() {
        // Build a policy
        let policy = Policy::default_worker().expect("default_worker");

        // Extract just the constraint fields (no id/digest)
        let spec = policy.spec();

        // An external verifier computes the digest from the spec only
        let recomputed = ContentDigest::of_json(&spec).expect("of_json");

        assert_eq!(
            policy.digest, recomputed,
            "policy digest must equal SHA256(PolicySpec) — no circular self-reference"
        );
    }

    #[test]
    fn policy_stored_and_retrieved_digest_matches() {
        // Simulate storing as JSON (as SQLite does) and re-reading
        let original = Policy::default_worker().expect("default_worker");
        let json = serde_json::to_string(&original).expect("serialize");
        let restored: Policy = serde_json::from_str(&json).expect("deserialize");

        // The restored policy's digest field must equal spec-hash of its own fields
        let spec = restored.spec();
        let recomputed = ContentDigest::of_json(&spec).expect("of_json");

        assert_eq!(
            restored.digest, recomputed,
            "round-trip: restored policy digest must still verify against its spec"
        );
    }
}
