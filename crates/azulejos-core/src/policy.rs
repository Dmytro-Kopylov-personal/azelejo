use crate::ids::{ChannelId, ContentDigest, PolicyId};
use serde::{Deserialize, Serialize};

/// A single evaluable rule attached to a policy.
/// Rules are evaluated by the PolicyEngine at runtime using PolicyEvalContext.
/// Empty rules list = same behaviour as today (no additional restrictions).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PolicyRule {
    /// Limit messages sent on a specific channel to at most N per tick.
    ChannelRateLimit {
        channel: ChannelId,
        max_per_tick: u32,
    },
    /// Drop state write ops for `key` when current value of `key` exceeds `max_value`.
    /// Applies only to Int state values; ignored for other types.
    StateWriteGuard {
        key: String,
        max_value: i64,
    },
    /// Explicitly allow send AND receive on this channel (additive, complements allowed_channels).
    ChannelAllow {
        channel: ChannelId,
    },
    /// Explicitly deny send AND receive on this channel (overrides allowed_channels).
    ChannelDeny {
        channel: ChannelId,
    },
}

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
    /// Additional evaluable rules. Default: empty (no extra restrictions).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rules: Vec<PolicyRule>,
    /// Scoped per-channel send/receive capabilities.
    /// If non-empty, takes precedence over `allowed_channels` for channels listed here.
    /// Channels NOT listed still fall back to `allowed_channels` logic.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub channel_capabilities: Vec<ChannelCapability>,
    /// Per-key state permission overrides.
    /// First matching key wins; falls back to `state_permissions` if no match.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub state_key_permissions: Vec<StateKeyPermission>,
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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rules: Vec<PolicyRule>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub channel_capabilities: Vec<ChannelCapability>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub state_key_permissions: Vec<StateKeyPermission>,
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
            rules: spec.rules,
            channel_capabilities: spec.channel_capabilities,
            state_key_permissions: spec.state_key_permissions,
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
            rules: self.rules.clone(),
            channel_capabilities: self.channel_capabilities.clone(),
            state_key_permissions: self.state_key_permissions.clone(),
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
            rules: vec![],
            channel_capabilities: vec![],
            state_key_permissions: vec![],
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
            rules: vec![],
            channel_capabilities: vec![],
            state_key_permissions: vec![],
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
            rules: vec![],
            channel_capabilities: vec![],
            state_key_permissions: vec![],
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
            rules: vec![],
            channel_capabilities: vec![],
            state_key_permissions: vec![],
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
            rules: vec![],
            channel_capabilities: vec![],
            state_key_permissions: vec![],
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

/// Scoped capability for a specific channel.
/// Takes precedence over the legacy `allowed_channels` field when non-empty.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChannelCapability {
    pub channel_id: ChannelId,
    pub can_send: bool,
    pub can_receive: bool,
}

/// Per-key state access override.
/// Evaluated before the global `state_permissions` field.
/// Only exact key matches are supported in Phase II.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StateKeyPermission {
    pub key: String,
    pub permission: StatePermissions,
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
