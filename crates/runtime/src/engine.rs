use azulejos_core::error::Result;
use azulejos_core::transition::{TransitionInput, TransitionResult, TransitionStatus};
use tracing::debug;

/// Stub wasmtime-backed runtime engine.
/// M1 will replace this with a real wasmtime implementation.
pub struct WasmtimeEngine;

#[async_trait::async_trait]
impl crate::WasmRuntime for WasmtimeEngine {
    async fn execute(&self, input: TransitionInput, _wasm: &[u8]) -> Result<TransitionResult> {
        debug!(cell_id = %input.cell_id, "executing transition (stub)");
        Ok(TransitionResult {
            transition_id: azulejos_core::ids::TransitionId::new(),
            cell_id: input.cell_id,
            state_patch: azulejos_core::state::StatePatch::empty(),
            emitted: vec![],
            status: TransitionStatus::Ok,
            logs: vec![],
            duration_ns: 0,
        })
    }
}
