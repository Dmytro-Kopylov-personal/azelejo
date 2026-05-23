use azulejos_core::error::Result;
use azulejos_core::ids::ChannelId;
use azulejos_core::policy::{Policy, PolicyRule};
use azulejos_core::state::StateValue;

use crate::{PolicyEvalContext, PolicyViolation};

pub struct DefaultPolicyEngine;

#[async_trait::async_trait]
impl crate::PolicyEngine for DefaultPolicyEngine {
    async fn check_channel_send(&self, policy: &Policy, channel: &ChannelId) -> Result<bool> {
        // channel_capabilities take precedence over rules and allowed_channels
        if let Some(cap) = policy
            .channel_capabilities
            .iter()
            .find(|c| &c.channel_id == channel)
        {
            return Ok(cap.can_send);
        }
        // Explicit deny overrides everything
        for rule in &policy.rules {
            if let PolicyRule::ChannelDeny { channel: c } = rule {
                if c == channel {
                    return Ok(false);
                }
            }
        }
        // Explicit allow
        for rule in &policy.rules {
            if let PolicyRule::ChannelAllow { channel: c } = rule {
                if c == channel {
                    return Ok(true);
                }
            }
        }
        // Fall back to allowed_channels.
        // Empty list = no restriction (permissive default).
        // Non-empty list = explicit allowlist; only listed channels are permitted.
        Ok(policy.allowed_channels.is_empty() || policy.allowed_channels.contains(channel))
    }

    async fn check_channel_receive(&self, policy: &Policy, channel: &ChannelId) -> Result<bool> {
        // channel_capabilities take precedence over rules and allowed_channels
        if let Some(cap) = policy
            .channel_capabilities
            .iter()
            .find(|c| &c.channel_id == channel)
        {
            return Ok(cap.can_receive);
        }
        // Explicit deny overrides everything
        for rule in &policy.rules {
            if let PolicyRule::ChannelDeny { channel: c } = rule {
                if c == channel {
                    return Ok(false);
                }
            }
        }
        // Explicit allow
        for rule in &policy.rules {
            if let PolicyRule::ChannelAllow { channel: c } = rule {
                if c == channel {
                    return Ok(true);
                }
            }
        }
        // Fall back to allowed_channels.
        // Empty list = no restriction (permissive default).
        Ok(policy.allowed_channels.is_empty() || policy.allowed_channels.contains(channel))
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
