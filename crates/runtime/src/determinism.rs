//! Upload-time validation for replay-friendly WASM modules.
//!
//! Allows only modules whose import sets do not rely on nondeterministic or
//! non-replayable host interfaces (currently: any WASI snapshot).

use azulejos_core::error::{AzulejosError, Result};

/// Rejects modules that import from WASI (clock, random, I/O).
///
/// The Azulejos host surface is `memory` + `alloc` + `run` only; WASI would
/// break snapshot/replay guarantees for typical programs.
pub fn validate_wasm_replay_contract(wasm: &[u8]) -> Result<()> {
    let mut config = wasmtime::Config::new();
    config.consume_fuel(true);
    let engine = wasmtime::Engine::new(&config)
        .map_err(|e| AzulejosError::Internal(format!("wasmtime engine init: {e}")))?;
    let module = wasmtime::Module::new(&engine, wasm)
        .map_err(|e| AzulejosError::Wasm(format!("module validation failed: {e}")))?;
    for imp in module.imports() {
        let m = imp.module();
        if m.to_lowercase().contains("wasi") {
            return Err(AzulejosError::DeterminismContract(format!(
                "module imports host module '{m}' (WASI is not allowed; use memory/alloc/run only)"
            )));
        }
    }
    Ok(())
}
