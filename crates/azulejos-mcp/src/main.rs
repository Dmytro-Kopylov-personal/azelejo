//! Stdio MCP server for Azulejos sandboxes.
//!
//! Logging goes to stderr — stdout is reserved for the MCP JSON-RPC stream.

use std::sync::Arc;

use anyhow::Result;
use azulejos_mcp::{mcp_stdio::StdioServe, AzulejosMcp};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("warn,azulejos_mcp=info")),
        )
        .with_writer(std::io::stderr)
        .without_time()
        .with_ansi(false)
        .init();

    tracing::info!("Azulejos MCP listening on stdio (logging on stderr)");

    StdioServe::new(Arc::new(AzulejosMcp::new())).run().await?;

    Ok(())
}
