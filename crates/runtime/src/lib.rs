use azulejos_core::error::Result;
use azulejos_core::ids::{CellId, ModuleId};
use azulejos_core::transition::{TransitionInput, TransitionResult};

/// Trait for the WASM execution layer.
///
/// Implementations load WASM modules, enforce policy limits, and execute transitions.
/// Compiled `wasmtime::Module` objects must be cached keyed by `ModuleId` —
/// re-instantiation per transition is cheap; re-compilation is not.
#[async_trait::async_trait]
pub trait WasmRuntime: Send + Sync {
    /// Execute a single transition for the given cell.
    async fn execute(&self, input: TransitionInput, wasm: &[u8]) -> Result<TransitionResult>;
}

pub mod engine;
