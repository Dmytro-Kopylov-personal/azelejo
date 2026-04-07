use azulejos_core::error::Result;
use azulejos_core::ids::ChannelId;
use azulejos_core::policy::Policy;

pub struct DefaultPolicyEngine;

#[async_trait::async_trait]
impl crate::PolicyEngine for DefaultPolicyEngine {
    async fn check_channel_send(&self, policy: &Policy, channel: &ChannelId) -> Result<bool> {
        Ok(policy.allowed_channels.contains(channel))
    }

    async fn check_channel_receive(&self, policy: &Policy, channel: &ChannelId) -> Result<bool> {
        Ok(policy.allowed_channels.contains(channel))
    }
}
