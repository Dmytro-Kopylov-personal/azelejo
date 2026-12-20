//! Upload-time validation for replay-friendly WASM modules.
//!
//! Allows only modules that do not import host functions (including any WASI
//! snapshot), matching the runtime determinism contract.

use azulejos_core::error::{AzulejosError, Result};

/// Shared wasmtime configuration enforcing Azulejos' deterministic sandbox
/// contract across both upload validation and runtime execution.
pub(crate) fn deterministic_wasmtime_config() -> wasmtime::Config {
    let mut config = wasmtime::Config::new();
    config.consume_fuel(true);
    config.epoch_interruption(true);
    config.cranelift_nan_canonicalization(true);
    config.wasm_threads(false);
    config.wasm_relaxed_simd(false);
    config.wasm_multi_memory(false);
    config
}

/// Rejects modules that import host functions (WASI or any other host module).
///
/// The Azulejos host surface is `memory` + `alloc` + `run` only; host imports
/// (clock, random, I/O, or arbitrary host calls) break snapshot/replay
/// determinism and cannot be linked at runtime.
pub fn validate_wasm_replay_contract(wasm: &[u8]) -> Result<()> {
    let config = deterministic_wasmtime_config();
    let engine = wasmtime::Engine::new(&config)
        .map_err(|e| AzulejosError::Internal(format!("wasmtime engine init: {e}")))?;
    let module = wasmtime::Module::new(&engine, wasm)
        .map_err(|e| AzulejosError::Wasm(format!("module validation failed: {e}")))?;
    if let Some(imp) = module
        .imports()
        .find(|imp| imp.module().to_lowercase().contains("wasi"))
    {
        return Err(AzulejosError::DeterminismContract(format!(
            "module imports host module '{}' (WASI is not allowed; use memory/alloc/run only)",
            imp.module()
        )));
    }
    if let Some(imp) = module.imports().next() {
        return Err(AzulejosError::DeterminismContract(format!(
            "module imports host function '{}::{}' (host imports are not allowed; use memory/alloc/run only)",
            imp.module(),
            imp.name()
        )));
    }
    Ok(())
}
