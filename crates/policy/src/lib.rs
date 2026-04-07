use azulejos_core::error::Result;
use azulejos_core::ids::CellId;
use azulejos_core::policy::Policy;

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
}

pub mod engine;
