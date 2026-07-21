use azulejos_core::error::{AzulejosError, Result};
use azulejos_core::ids::{ModuleId, TransitionId};
use azulejos_core::state::{PatchOp, StatePatch, StateValue};
use azulejos_core::transition::{
    LimitKind, LogEntry, LogLevel, TransitionInput, TransitionResult, TransitionStatus,
};
use base64::Engine as _;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tracing::debug;

// ── WASM I/O types ──────────────────────────────────────────────────────────

/// A single incoming message as seen by the WASM cell.
#[derive(Serialize)]
struct WasmMessage {
    from: String,
    channel: String,
    /// Base64-encoded payload bytes.
    payload: String,
}

/// A single outgoing message emitted by the WASM cell.
#[derive(Deserialize)]
struct WasmMessageOut {
    to: String,
    channel: String,
    /// Base64-encoded payload bytes.
    payload: String,
}

/// JSON payload written into WASM linear memory before calling `run`.
#[derive(Serialize)]
struct WasmInput {
    state: BTreeMap<String, StateValue>,
    /// Base64-encoded invocation bytes, or null.
    payload: Option<String>,
    /// Present when the transition was triggered by a global tick; contains
    /// the epoch number. WASM modules can check this field to distinguish
    /// tick-triggered transitions from direct invocations.
    #[serde(skip_serializing_if = "Option::is_none")]
    tick_epoch: Option<u64>,
    /// Messages drained from this cell's mailbox before execution.
    /// Old cells that don't read this field can safely ignore it.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    messages: Vec<WasmMessage>,
}

/// JSON payload read from WASM linear memory after `run` returns.
#[derive(Deserialize)]
struct WasmOutput {
    ops: Vec<PatchOp>,
    logs: Vec<String>,
    /// Messages the cell wants to emit to other cells.
    /// Validated against graph+policy before delivery by the tick handler.
    #[serde(default)]
    messages: Vec<WasmMessageOut>,
}

// ── Execution outcome (returned from spawn_blocking) ────────────────────────

enum ExecOutcome {
    /// WASM ran to completion and returned a valid output.
    Success {
        ops: Vec<PatchOp>,
        logs: Vec<String>,
        /// Raw emitted messages from WasmOutput (unvalidated — routing is the caller's job).
        emitted: Vec<WasmMessageOut>,
    },
    /// WASM trapped or the host detected a limit was exceeded.
    Limited { status: TransitionStatus },
    /// Host-level error (bad module bytes, missing export, etc.).
    HostError(String),
}

// ── Engine ───────────────────────────────────────────────────────────────────

/// wasmtime-backed WASM runtime.
///
/// Compiled `wasmtime::Module` objects are cached by `ModuleId` in a `Mutex<HashMap>`.
/// Instantiation is cheap and occurs fresh per transition; compilation is expensive
/// and is cached across transitions.
pub struct WasmtimeEngine {
    engine: wasmtime::Engine,
    module_cache: Arc<Mutex<HashMap<ModuleId, Arc<wasmtime::Module>>>>,
}

impl WasmtimeEngine {
    /// Create a new engine with fuel metering enabled.
    pub fn new() -> Result<Self> {
        let mut config = wasmtime::Config::new();
        config.consume_fuel(true);
        let engine = wasmtime::Engine::new(&config)
            .map_err(|e| AzulejosError::Internal(format!("wasmtime engine init failed: {e}")))?;
        Ok(Self {
            engine,
            module_cache: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Enforce the deterministic module contract at runtime.
    ///
    /// Azulejos modules must not import host functions. This prevents non-
    /// replayable dependencies on wall-clock time, randomness, filesystem,
    /// networking, and any external side effects.
    fn ensure_deterministic_module(module: &wasmtime::Module) -> Result<()> {
        let imports: Vec<String> = module
            .imports()
            .map(|i| format!("{}::{}", i.module(), i.name()))
            .collect();

        if imports.is_empty() {
            return Ok(());
        }

        Err(AzulejosError::Wasm(format!(
            "determinism violation: module imports are not allowed; found {}",
            imports.join(", ")
        )))
    }
}

#[async_trait::async_trait]
impl crate::WasmRuntime for WasmtimeEngine {
    async fn execute(&self, input: TransitionInput, wasm: &[u8]) -> Result<TransitionResult> {
        let start_total = Instant::now();
        let cell_id = input.cell_id.clone();
        let fuel_limit = input.policy.fuel_limit;
        let time_limit = Duration::from_millis(input.policy.time_limit_ms);
        let state_before_digest = input.state.digest.clone();
        let trace_id = input.context.trace_id.clone();

        debug!(cell_id = %cell_id, revision = input.state_revision_expected, "executing WASM transition");

        // Build WasmInput
        let payload_b64 = input.invocation.as_ref().and_then(|inv| {
            if inv.bytes.is_empty() {
                None
            } else {
                Some(base64::engine::general_purpose::STANDARD.encode(&inv.bytes))
            }
        });
        let tick_epoch = input.tick.as_ref().map(|t| t.epoch);

        // Convert drained mailbox messages into WasmMessage records.
        let wasm_messages: Vec<WasmMessage> = input
            .messages
            .iter()
            .map(|m| WasmMessage {
                from: m.from.0.to_string(),
                channel: m.channel_id.0.clone(),
                payload: base64::engine::general_purpose::STANDARD.encode(&m.payload),
            })
            .collect();

        let wasm_input = WasmInput {
            state: input.state.data.clone(),
            payload: payload_b64,
            tick_epoch,
            messages: wasm_messages,
        };
        let input_json = serde_json::to_vec(&wasm_input).map_err(AzulejosError::Serialization)?;

        // Get or compile module (check cache first, compile in spawn_blocking if missing)
        let module_id = ModuleId::from_wasm_bytes(wasm);
        let cached = {
            let cache = self
                .module_cache
                .lock()
                .map_err(|_| AzulejosError::Internal("module cache lock poisoned".into()))?;
            cache.get(&module_id).cloned()
        };

        let module: Arc<wasmtime::Module> = if let Some(m) = cached {
            m
        } else {
            let engine_clone = self.engine.clone();
            let wasm_bytes = wasm.to_vec();
            let module_id_clone = module_id.clone();
            let cache_ref = Arc::clone(&self.module_cache);

            let compiled = tokio::task::spawn_blocking(move || {
                wasmtime::Module::new(&engine_clone, &wasm_bytes)
            })
            .await
            .map_err(|e| AzulejosError::Internal(format!("spawn_blocking join error: {e}")))?
            .map_err(|e| AzulejosError::Wasm(format!("module compilation failed: {e}")))?;

            let m = Arc::new(compiled);
            // Re-check cache in case another task compiled concurrently
            let mut cache = cache_ref
                .lock()
                .map_err(|_| AzulejosError::Internal("module cache lock poisoned".into()))?;
            cache
                .entry(module_id_clone)
                .or_insert_with(|| Arc::clone(&m));
            m
        };

        Self::ensure_deterministic_module(&module)?;

        // Execute synchronously in a blocking thread, wrapped in a time-limit future
        let engine_clone = self.engine.clone();
        let memory_limit_bytes = input.policy.memory_limit_bytes;
        let exec_future = tokio::task::spawn_blocking(move || {
            run_in_wasm(
                engine_clone,
                module,
                input_json,
                fuel_limit,
                memory_limit_bytes,
            )
        });

        let join_result = tokio::time::timeout(time_limit, exec_future).await;

        let duration_ns = start_total.elapsed().as_nanos() as u64;

        let outcome = match join_result {
            Err(_elapsed) => ExecOutcome::Limited {
                status: TransitionStatus::LimitExceeded {
                    limit: LimitKind::Time,
                },
            },
            Ok(Err(join_err)) => {
                ExecOutcome::HostError(format!("spawn_blocking panic: {join_err}"))
            }
            Ok(Ok(outcome)) => outcome,
        };

        let (state_patch, logs, status, raw_emitted) = match outcome {
            ExecOutcome::Success { ops, logs, emitted } => {
                let log_entries: Vec<LogEntry> = logs
                    .into_iter()
                    .map(|msg| LogEntry {
                        level: LogLevel::Info,
                        message: msg,
                        fields: BTreeMap::new(),
                        timestamp: Utc::now(),
                    })
                    .collect();
                (
                    StatePatch { ops },
                    log_entries,
                    TransitionStatus::Ok,
                    emitted,
                )
            }
            ExecOutcome::Limited { status } => (StatePatch::empty(), vec![], status, vec![]),
            ExecOutcome::HostError(msg) => {
                return Err(AzulejosError::Wasm(msg));
            }
        };

        // Convert raw WasmMessageOut into core Message values.
        // We set `from = input.cell_id` and parse `to` / `channel` from the cell's output.
        // Route validation against the graph is the tick handler's responsibility.
        let transition_id = TransitionId::new();

        let emitted_messages: Vec<azulejos_core::message::Message> = raw_emitted
            .into_iter()
            .filter_map(|m| {
                // Parse destination cell UUID — skip malformed entries rather than failing.
                let to_uuid = uuid::Uuid::parse_str(&m.to).ok()?;
                let payload = base64::engine::general_purpose::STANDARD
                    .decode(&m.payload)
                    .ok()?;
                Some(azulejos_core::message::Message {
                    id: azulejos_core::ids::MessageId::new(),
                    channel_id: azulejos_core::ids::ChannelId(m.channel),
                    from: cell_id.clone(),
                    to: azulejos_core::ids::CellId(to_uuid),
                    payload,
                    headers: std::collections::BTreeMap::new(),
                    trace_id: trace_id.clone(),
                    parent_transition_id: Some(transition_id.clone()),
                    timestamp: Utc::now(),
                })
            })
            .collect();

        Ok(TransitionResult {
            transition_id,
            cell_id,
            module_id: module_id.clone(),
            trace_id,
            state_patch,
            emitted: emitted_messages,
            status,
            logs,
            duration_ns,
            state_before_digest: state_before_digest.clone(),
            // Initialised to before-digest; the handler overrides this with the
            // real post-commit digest once the state store confirms the write.
            state_after_digest: state_before_digest,
        })
    }
}

/// wasmtime `ResourceLimiter` that enforces a per-Store memory cap.
///
/// Wired via `Store::limiter(|state| state as &mut dyn ResourceLimiter)` so
/// that every `memory.grow` instruction checks the budget before proceeding.
struct MemoryLimiter {
    limit_bytes: usize,
}

impl wasmtime::ResourceLimiter for MemoryLimiter {
    fn memory_growing(
        &mut self,
        _current: usize,
        desired: usize,
        _maximum: Option<usize>,
    ) -> anyhow::Result<bool> {
        Ok(desired <= self.limit_bytes)
    }

    fn table_growing(
        &mut self,
        _current: u32,
        _desired: u32,
        _maximum: Option<u32>,
    ) -> anyhow::Result<bool> {
        Ok(true) // no table-size limit
    }
}

/// Run the WASM module synchronously (called inside `spawn_blocking`).
fn run_in_wasm(
    engine: wasmtime::Engine,
    module: Arc<wasmtime::Module>,
    input_json: Vec<u8>,
    fuel_limit: u64,
    memory_limit_bytes: u64,
) -> ExecOutcome {
    // Enforce memory limit via wasmtime ResourceLimiter.
    let mut store = wasmtime::Store::new(
        &engine,
        MemoryLimiter {
            limit_bytes: memory_limit_bytes as usize,
        },
    );
    store.limiter(|state| state as &mut dyn wasmtime::ResourceLimiter);
    if let Err(e) = store.set_fuel(fuel_limit) {
        return ExecOutcome::HostError(format!("set_fuel failed: {e}"));
    }

    let instance = match wasmtime::Instance::new(&mut store, &module, &[]) {
        Ok(i) => i,
        Err(e) => return ExecOutcome::HostError(format!("Instance::new failed: {e}")),
    };

    let memory = match instance.get_memory(&mut store, "memory") {
        Some(m) => m,
        None => return ExecOutcome::HostError("WASM module missing 'memory' export".into()),
    };

    let alloc = match instance.get_typed_func::<i32, i32>(&mut store, "alloc") {
        Ok(f) => f,
        Err(e) => return ExecOutcome::HostError(format!("missing 'alloc' export: {e}")),
    };

    let run_fn = match instance.get_typed_func::<(i32, i32), i64>(&mut store, "run") {
        Ok(f) => f,
        Err(e) => return ExecOutcome::HostError(format!("missing 'run' export: {e}")),
    };

    // Write WasmInput into WASM memory
    let input_len = input_json.len() as i32;
    let input_ptr = match alloc.call(&mut store, input_len) {
        Ok(p) => p,
        Err(e) => return classify_wasm_error(e),
    };
    if let Err(e) = memory.write(&mut store, input_ptr as usize, &input_json) {
        return ExecOutcome::HostError(format!("memory write failed: {e}"));
    }

    // Execute
    let packed_result = match run_fn.call(&mut store, (input_ptr, input_len)) {
        Ok(r) => r,
        Err(e) => return classify_wasm_error(e),
    };

    // Unpack output pointer and length from packed i64
    let out_ptr = ((packed_result as u64) >> 32) as usize;
    let out_len = (packed_result as u64 & 0xFFFF_FFFF) as usize;

    // Cap output size before allocating — an adversarial module could return a huge length.
    const MAX_WASM_OUTPUT_BYTES: usize = 1024 * 1024; // 1 MiB
    if out_len > MAX_WASM_OUTPUT_BYTES {
        return ExecOutcome::HostError(format!(
            "WASM output length {out_len} exceeds {MAX_WASM_OUTPUT_BYTES}-byte limit"
        ));
    }

    let mut out_bytes = vec![0u8; out_len];
    if let Err(e) = memory.read(&store, out_ptr, &mut out_bytes) {
        return ExecOutcome::HostError(format!("memory read failed: {e}"));
    }

    let wasm_output: WasmOutput = match serde_json::from_slice(&out_bytes) {
        Ok(o) => o,
        Err(e) => return ExecOutcome::HostError(format!("WasmOutput deserialise failed: {e}")),
    };

    ExecOutcome::Success {
        ops: wasm_output.ops,
        logs: wasm_output.logs,
        emitted: wasm_output.messages,
    }
}

/// Classify a wasmtime error into an `ExecOutcome`.
///
/// Uses the typed `TrapCode` API — not string matching — so this is stable
/// across wasmtime version upgrades.
fn classify_wasm_error(e: anyhow::Error) -> ExecOutcome {
    use wasmtime::Trap;
    let status = if e
        .downcast_ref::<Trap>()
        .map(|t| *t == Trap::OutOfFuel)
        .unwrap_or(false)
    {
        TransitionStatus::LimitExceeded {
            limit: LimitKind::Fuel,
        }
    } else {
        TransitionStatus::Panicked {
            trap: e.to_string(),
        }
    };
    ExecOutcome::Limited { status }
}
