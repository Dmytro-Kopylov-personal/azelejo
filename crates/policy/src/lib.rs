use azulejos_core::error::Result;
use azulejos_core::ids::ChannelId;
use azulejos_core::policy::Policy;
use azulejos_core::state::StateValue;
use std::collections::{BTreeMap, HashMap};

/// Runtime context provided to the policy engine during rule evaluation.
pub struct PolicyEvalContext<'a> {
    /// Current cell state snapshot (for StateWriteGuard evaluation).
    pub current_state: &'a BTreeMap<String, StateValue>,
    /// How many messages have already been sent on each channel this tick.
    pub messages_sent_this_tick: &'a HashMap<ChannelId, u32>,
}

/// Describes a policy rule that was violated.
#[derive(Debug, Clone)]
pub struct PolicyViolation {
    pub rule: azulejos_core::policy::PolicyRule,
    pub reason: String,
}

/// Trait for policy evaluation.
#[async_trait::async_trait]
pub trait PolicyEngine: Send + Sync {
    /// Check whether a cell's policy permits sending on a given channel.
    async fn check_channel_send(
        &self,
        policy: &Policy,
        channel: &azulejos_core::ids::ChannelId,
    ) -> Result<bool>;

    /// Check whether a cell's policy permits receiving on a given channel.
    async fn check_channel_receive(
        &self,
        policy: &Policy,
        channel: &azulejos_core::ids::ChannelId,
    ) -> Result<bool>;

    /// Evaluate all PolicyRules against the given context.
    /// Returns a list of violations (empty = all rules satisfied).
    fn check_rules<'a>(
        &self,
        policy: &Policy,
        context: &PolicyEvalContext<'a>,
    ) -> Vec<PolicyViolation>;
}

pub mod engine;
