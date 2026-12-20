use azulejos_core::error::Result;
use azulejos_core::ids::ChannelId;
use azulejos_core::policy::{ChannelCapability, Policy, PolicyRule, StatePermissions};
use azulejos_core::state::{PatchOp, StatePatch, StateValue};
use std::collections::BTreeMap;

use crate::{PolicyEvalContext, PolicyViolation};

pub struct DefaultPolicyEngine;

/// Channel permission evaluation with deny-overrides precedence:
/// 1. Explicit `PolicyRule::ChannelDeny` always denies (overrides capabilities & allows).
/// 2. Matching `policy.channel_capabilities` entries combine with logical AND (deny wins).
/// 3. Explicit `PolicyRule::ChannelAllow` permits.
/// 4. Fallback to `policy.allowed_channels` (empty = permissive allow-all).
fn check_channel(
    policy: &Policy,
    channel: &ChannelId,
    check_cap: impl Fn(&ChannelCapability) -> bool,
) -> bool {
    for rule in &policy.rules {
        if let PolicyRule::ChannelDeny { channel: c } = rule {
            if c == channel {
                return false;
            }
        }
    }

    let mut matched_cap = false;
    let mut all_allowed = true;
    for cap in &policy.channel_capabilities {
        if &cap.channel_id == channel {
            matched_cap = true;
            if !check_cap(cap) {
                all_allowed = false;
            }
        }
    }
    if matched_cap {
        return all_allowed;
    }

    for rule in &policy.rules {
        if let PolicyRule::ChannelAllow { channel: c } = rule {
            if c == channel {
                return true;
            }
        }
    }

    policy.allowed_channels.is_empty() || policy.allowed_channels.contains(channel)
}

/// Enforce `state_permissions`, per-key `state_key_permissions`, and post-patch
/// `PolicyRule::StateWriteGuard` against a proposed `StatePatch`.
///
/// Returns `Err(reason)` if any operation in the patch is forbidden or invalid.
pub fn check_state_patch(
    policy: &Policy,
    current_state: &BTreeMap<String, StateValue>,
    patch: &StatePatch,
) -> std::result::Result<(), String> {
    let effective_permission = |key: &str| -> &StatePermissions {
        policy
            .state_key_permissions
            .iter()
            .find(|p| p.key == key)
            .map(|p| &p.permission)
            .unwrap_or(&policy.state_permissions)
    };

    for op in &patch.ops {
        let key = match op {
            PatchOp::Set { key, .. } => key.as_str(),
            PatchOp::Delete { key } => key.as_str(),
            PatchOp::Increment { key, .. } => key.as_str(),
            PatchOp::Append { key, .. } => key.as_str(),
        };

        if matches!(
            effective_permission(key),
            StatePermissions::None | StatePermissions::Read
        ) {
            return Err("state write forbidden by policy".into());
        }
    }

    let next_state = patch
        .apply_to_data(current_state)
        .map_err(|e| e.to_string())?;

    for op in &patch.ops {
        let key = match op {
            PatchOp::Set { key, .. } => key.as_str(),
            PatchOp::Delete { key } => key.as_str(),
            PatchOp::Increment { key, .. } => key.as_str(),
            PatchOp::Append { key, .. } => key.as_str(),
        };

        for rule in &policy.rules {
            if let PolicyRule::StateWriteGuard {
                key: guarded_key,
                max_value,
            } = rule
            {
                if guarded_key == key {
                    match next_state.get(key) {
                        Some(StateValue::Int(v)) if *v > *max_value => {
                            return Err(format!(
                                "state write guard: key '{key}' value {v} exceeds max {max_value}"
                            ));
                        }
                        Some(StateValue::Int(_)) | None => {}
                        Some(_) => {
                            return Err(format!("state write guard: key '{key}' must remain Int"));
                        }
                    }
                }
            }
        }
    }

    Ok(())
}

#[async_trait::async_trait]
impl crate::PolicyEngine for DefaultPolicyEngine {
    async fn check_channel_send(&self, policy: &Policy, channel: &ChannelId) -> Result<bool> {
        Ok(check_channel(policy, channel, |c| c.can_send))
    }

    async fn check_channel_receive(&self, policy: &Policy, channel: &ChannelId) -> Result<bool> {
        Ok(check_channel(policy, channel, |c| c.can_receive))
    }

    fn check_rules<'a>(
        &self,
        policy: &Policy,
        context: &PolicyEvalContext<'a>,
    ) -> Vec<PolicyViolation> {
        let mut violations = Vec::new();
        for rule in &policy.rules {
            match rule {
                PolicyRule::ChannelRateLimit {
                    channel,
                    max_per_tick,
                } => {
                    let sent = context
                        .messages_sent_this_tick
                        .get(channel)
                        .copied()
                        .unwrap_or(0);
                    if sent >= *max_per_tick {
                        violations.push(PolicyViolation {
                            rule: rule.clone(),
                            reason: format!(
                                "channel {} rate limit exceeded: sent={} max={}",
                                channel.0, sent, max_per_tick
                            ),
                        });
                    }
                }
                PolicyRule::StateWriteGuard { key, max_value } => {
                    if let Some(StateValue::Int(current)) = context.current_state.get(key) {
                        if *current > *max_value {
                            violations.push(PolicyViolation {
                                rule: rule.clone(),
                                reason: format!(
                                    "state write guard: key '{}' value {} exceeds max {}",
                                    key, current, max_value
                                ),
                            });
                        }
                    }
                }
                // ChannelAllow and ChannelDeny are handled by check_channel_send/receive, not here
                PolicyRule::ChannelAllow { .. } | PolicyRule::ChannelDeny { .. } => {}
            }
        }
        violations
    }
}
