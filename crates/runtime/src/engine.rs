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
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};
use tracing::debug;

/// Resolution of the wasmtime epoch-interruption ticker.
const EPOCH_TICK_MS: u64 = 10;

/// Maximum number of compiled WASM modules retained in the in-process JIT cache.
const MAX_CACHED_MODULES: usize = 256;

/// Upper bounds on structured items returned in a single `WasmOutput`.
const MAX_OPS_PER_TRANSITION: usize = 1_024;
const MAX_LOGS_PER_TRANSITION: usize = 256;
const MAX_EMITTED_MESSAGES_PER_TRANSITION: usize = 256;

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

#[derive(Default)]
struct EpochTickerState {
    active: usize,
    shutdown: bool,
}

struct EpochGuard {
    ticker: Arc<(Mutex<EpochTickerState>, Condvar)>,
}

impl EpochGuard {
    fn acquire(ticker: Arc<(Mutex<EpochTickerState>, Condvar)>) -> Self {
        if let Ok(mut guard) = ticker.0.lock() {
            let was_idle = guard.active == 0;
            guard.active += 1;
            if was_idle {
                ticker.1.notify_one();
            }
        }
        Self { ticker }
    }
}

impl Drop for EpochGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.ticker.0.lock() {
            guard.active = guard.active.saturating_sub(1);
        }
    }
}

/// wasmtime-backed WASM runtime.
///
/// Compiled `wasmtime::Module` objects are cached by `ModuleId` in a `Mutex<HashMap>`.
/// Instantiation is cheap and occurs fresh per transition; compilation is expensive
/// and is cached across transitions.
///
/// Wall-time limits are enforced via wasmtime epoch interruption: a lightweight
/// background thread increments the engine epoch every [`EPOCH_TICK_MS`] while at
/// least one execution is active, and parks when idle.
pub struct WasmtimeEngine {
    engine: wasmtime::Engine,
    module_cache: Arc<Mutex<HashMap<ModuleId, Arc<wasmtime::Module>>>>,
    epoch_ticker: Arc<(Mutex<EpochTickerState>, Condvar)>,
    epoch_thread: Option<std::thread::JoinHandle<()>>,
}

impl Drop for WasmtimeEngine {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.epoch_ticker.0.lock() {
            guard.shutdown = true;
            self.epoch_ticker.1.notify_one();
        }
        if let Some(handle) = self.epoch_thread.take() {
            let _ = handle.join();
        }
    }
}

impl WasmtimeEngine {
    /// Create a new engine with deterministic configuration, fuel metering, and epoch interruption.
    pub fn new() -> Result<Self> {
        let config = crate::determinism::deterministic_wasmtime_config();
        let engine = wasmtime::Engine::new(&config)
            .map_err(|e| AzulejosError::Internal(format!("wasmtime engine init failed: {e}")))?;

        let epoch_ticker = Arc::new((Mutex::new(EpochTickerState::default()), Condvar::new()));
        let ticker_clone = Arc::clone(&epoch_ticker);
        let engine_clone = engine.clone();
        let tick_interval = Duration::from_millis(EPOCH_TICK_MS);
        let epoch_thread = std::thread::Builder::new()
            .name("azulejos-wasm-epoch".into())
            .spawn(move || {
                let (lock, cvar) = &*ticker_clone;
                let mut guard = match lock.lock() {
                    Ok(g) => g,
                    Err(_) => return,
                };
                loop {
                    while !guard.shutdown && guard.active == 0 {
                        guard = match cvar.wait(guard) {
                            Ok(g) => g,
                            Err(_) => return,
                        };
                    }
                    if guard.shutdown {
                        break;
                    }
                    let next_tick = Instant::now() + tick_interval;
                    while !guard.shutdown && guard.active > 0 {
                        let now = Instant::now();
                        if now >= next_tick {
                            engine_clone.increment_epoch();
                            break;
                        }
                        let remaining = next_tick.saturating_duration_since(now);
                        let (g, _) = match cvar.wait_timeout(guard, remaining) {
                            Ok(res) => res,
                            Err(_) => return,
                        };
                        guard = g;
                    }
                }
            })
            .map_err(|e| AzulejosError::Internal(format!("epoch ticker spawn failed: {e}")))?;

        Ok(Self {
            engine,
            module_cache: Arc::new(Mutex::new(HashMap::new())),
            epoch_ticker,
            epoch_thread: Some(epoch_thread),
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
            Self::ensure_deterministic_module(&m)?;
            // Re-check cache in case another task compiled concurrently
            let mut cache = cache_ref
                .lock()
                .map_err(|_| AzulejosError::Internal("module cache lock poisoned".into()))?;
            if cache.len() >= MAX_CACHED_MODULES && !cache.contains_key(&module_id_clone) {
                cache.clear();
            }
            cache
                .entry(module_id_clone)
                .or_insert_with(|| Arc::clone(&m));
            m
        };

        // Re-check in case a cached module was somehow inserted without validation.
        Self::ensure_deterministic_module(&module)?;

        // Execute synchronously in a blocking thread with wasmtime epoch interruption
        // so wall-time limits actually cancel runaway WASM loops instead of leaking threads.
        let engine_clone = self.engine.clone();
        let memory_limit_bytes = input.policy.memory_limit_bytes;
        let epoch_ticks = input
            .policy
            .time_limit_ms
            .div_ceil(EPOCH_TICK_MS)
            .saturating_add(1);
        let epoch_guard = EpochGuard::acquire(Arc::clone(&self.epoch_ticker));
        let exec_future = tokio::task::spawn_blocking(move || {
            let _epoch_guard = epoch_guard;
            run_in_wasm(
                engine_clone,
                module,
                input_json,
                fuel_limit,
                memory_limit_bytes,
                epoch_ticks,
            )
        });

        // Belt-and-suspenders outer timeout with small grace window so epoch
        // interruption normally triggers first and cleans up the blocking thread.
        let join_result = tokio::time::timeout(
            time_limit.saturating_add(Duration::from_millis(EPOCH_TICK_MS * 5)),
            exec_future,
        )
        .await;

        let duration_ns = u64::try_from(start_total.elapsed().as_nanos()).unwrap_or(u64::MAX);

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
                let to_uuid = match uuid::Uuid::parse_str(&m.to) {
                    Ok(u) => u,
                    Err(e) => {
                        tracing::warn!(cell_id = %cell_id, raw_to = %m.to, error = %e, "dropping emitted message with invalid destination UUID");
                        return None;
                    }
                };
                let payload = match base64::engine::general_purpose::STANDARD.decode(&m.payload) {
                    Ok(p) => p,
                    Err(e) => {
                        tracing::warn!(cell_id = %cell_id, channel = %m.channel, error = %e, "dropping emitted message with invalid base64 payload");
                        return None;
                    }
                };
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

/// Upper bound on total WASM table elements across all tables in a Store.
const MAX_TABLE_ELEMENTS: u32 = 10_000;

/// wasmtime `ResourceLimiter` that enforces per-Store memory, table, and instance caps.
///
/// Wired via `Store::limiter(|state| state as &mut dyn ResourceLimiter)` so
/// that every initial allocation and `memory.grow` / `table.grow` instruction
/// checks the budget before proceeding.
struct MemoryLimiter {
    limit_bytes: usize,
    allocated_bytes: usize,
    last_memory_delta: usize,
    allocated_table_elements: u32,
    memory_denied: bool,
}

impl wasmtime::ResourceLimiter for MemoryLimiter {
    fn memory_growing(
        &mut self,
        current: usize,
        desired: usize,
        _maximum: Option<usize>,
    ) -> anyhow::Result<bool> {
        let delta = desired.saturating_sub(current);
        let next_total = self.allocated_bytes.saturating_add(delta);
        if desired <= self.limit_bytes && next_total <= self.limit_bytes {
            self.allocated_bytes = next_total;
            self.last_memory_delta = delta;
            Ok(true)
        } else {
            self.last_memory_delta = 0;
            self.memory_denied = true;
            Ok(false)
        }
    }

    fn memory_grow_failed(&mut self, _error: anyhow::Error) -> anyhow::Result<()> {
        self.allocated_bytes = self.allocated_bytes.saturating_sub(self.last_memory_delta);
        self.last_memory_delta = 0;
        Ok(())
    }

    fn table_growing(
        &mut self,
        current: u32,
        desired: u32,
        _maximum: Option<u32>,
    ) -> anyhow::Result<bool> {
        let delta = desired.saturating_sub(current);
        let next_total = self.allocated_table_elements.saturating_add(delta);
        if desired <= MAX_TABLE_ELEMENTS && next_total <= MAX_TABLE_ELEMENTS {
            self.allocated_table_elements = next_total;
            Ok(true)
        } else {
            self.memory_denied = true;
            Ok(false)
        }
    }

    fn instances(&self) -> usize {
        1
    }

    fn memories(&self) -> usize {
        1
    }

    fn tables(&self) -> usize {
        4
    }
}

/// Run the WASM module synchronously (called inside `spawn_blocking`).
fn run_in_wasm(
    engine: wasmtime::Engine,
    module: Arc<wasmtime::Module>,
    input_json: Vec<u8>,
    fuel_limit: u64,
    memory_limit_bytes: u64,
    epoch_ticks: u64,
) -> ExecOutcome {
    // Enforce memory and table limits via wasmtime ResourceLimiter.
    let mut store = wasmtime::Store::new(
        &engine,
        MemoryLimiter {
            limit_bytes: usize::try_from(memory_limit_bytes).unwrap_or(usize::MAX),
            allocated_bytes: 0,
            last_memory_delta: 0,
            allocated_table_elements: 0,
            memory_denied: false,
        },
    );
    store.limiter(|state| state as &mut dyn wasmtime::ResourceLimiter);
    store.set_epoch_deadline(epoch_ticks);
    store.epoch_deadline_trap();
    if let Err(e) = store.set_fuel(fuel_limit) {
        return ExecOutcome::HostError(format!("set_fuel failed: {e}"));
    }

    let instance = match wasmtime::Instance::new(&mut store, &module, &[]) {
        Ok(i) => i,
        Err(e) => {
            let is_resource_limit =
                store.data().memory_denied || e.to_string().contains("resource limit exceeded");
            if is_resource_limit {
                return ExecOutcome::Limited {
                    status: TransitionStatus::LimitExceeded {
                        limit: LimitKind::Memory,
                    },
                };
            }
            if e.downcast_ref::<wasmtime::Trap>().is_some() {
                return classify_wasm_error(e, store.data().memory_denied);
            }
            return ExecOutcome::HostError(format!("Instance::new failed: {e}"));
        }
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
    let input_len = match i32::try_from(input_json.len()) {
        Ok(n) => n,
        Err(_) => {
            return ExecOutcome::HostError(format!(
                "WasmInput length {} exceeds i32::MAX",
                input_json.len()
            ));
        }
    };
    let input_ptr = match alloc.call(&mut store, input_len) {
        Ok(p) => p,
        Err(e) => return classify_wasm_error(e, store.data().memory_denied),
    };
    if input_len > 0 && input_ptr == 0 {
        return ExecOutcome::Limited {
            status: TransitionStatus::LimitExceeded {
                limit: LimitKind::Memory,
            },
        };
    }
    let input_offset = (input_ptr as u32) as usize;
    if let Err(e) = memory.write(&mut store, input_offset, &input_json) {
        return ExecOutcome::HostError(format!("memory write failed: {e}"));
    }

    // Execute
    let packed_result = match run_fn.call(&mut store, (input_ptr, input_len)) {
        Ok(r) => r,
        Err(e) => return classify_wasm_error(e, store.data().memory_denied),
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

    if wasm_output.ops.len() > MAX_OPS_PER_TRANSITION {
        return ExecOutcome::Limited {
            status: TransitionStatus::Failed {
                reason: format!(
                    "WasmOutput ops count {} exceeds limit {MAX_OPS_PER_TRANSITION}",
                    wasm_output.ops.len()
                ),
            },
        };
    }
    if wasm_output.logs.len() > MAX_LOGS_PER_TRANSITION {
        return ExecOutcome::Limited {
            status: TransitionStatus::Failed {
                reason: format!(
                    "WasmOutput logs count {} exceeds limit {MAX_LOGS_PER_TRANSITION}",
                    wasm_output.logs.len()
                ),
            },
        };
    }
    if wasm_output.messages.len() > MAX_EMITTED_MESSAGES_PER_TRANSITION {
        return ExecOutcome::Limited {
            status: TransitionStatus::Failed {
                reason: format!(
                    "WasmOutput emitted messages count {} exceeds limit {MAX_EMITTED_MESSAGES_PER_TRANSITION}",
                    wasm_output.messages.len()
                ),
            },
        };
    }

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
fn classify_wasm_error(e: anyhow::Error, memory_denied: bool) -> ExecOutcome {
    use wasmtime::Trap;
    let status = match e.downcast_ref::<Trap>() {
        Some(Trap::OutOfFuel) => TransitionStatus::LimitExceeded {
            limit: LimitKind::Fuel,
        },
        Some(Trap::Interrupt) => TransitionStatus::LimitExceeded {
            limit: LimitKind::Time,
        },
        _ if memory_denied => TransitionStatus::LimitExceeded {
            limit: LimitKind::Memory,
        },
        _ => TransitionStatus::Panicked {
            trap: e.to_string(),
        },
    };
    ExecOutcome::Limited { status }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::WasmRuntime;
    use azulejos_core::ids::{CellId, ContentDigest, TraceId};
    use azulejos_core::policy::Policy;
    use azulejos_core::state::CellState;
    use azulejos_core::transition::ExecutionContext;

    #[tokio::test]
    async fn wall_time_limit_interrupts_infinite_loop() {
        let engine = WasmtimeEngine::new().expect("engine init");
        // Infinite loop in `run` with high fuel budget so epoch interruption must trigger first.
        let wat = r#"
            (module
              (memory (export "memory") 1)
              (func (export "alloc") (param i32) (result i32)
                i32.const 1024)
              (func (export "run") (param i32 i32) (result i64)
                (loop $l
                  br $l)
                i64.const 0))
        "#;

        let cell_id = CellId::new();
        let mut spec = Policy::default_worker().expect("default policy").spec();
        spec.fuel_limit = u64::MAX / 2;
        spec.time_limit_ms = 30;
        let policy = Policy::new(spec).expect("policy");

        let state = CellState {
            cell_id: cell_id.clone(),
            revision: 0,
            data: BTreeMap::new(),
            digest: ContentDigest::of_json(&BTreeMap::<String, StateValue>::new()).expect("digest"),
            updated_at: Utc::now(),
            updated_by: TransitionId::new(),
        };

        let input = TransitionInput {
            cell_id,
            state_revision_expected: 0,
            state,
            policy,
            messages: vec![],
            invocation: None,
            tick: None,
            context: ExecutionContext {
                trace_id: TraceId::new(),
                parent_transition_id: None,
                triggered_at: Utc::now(),
            },
        };

        let result = engine
            .execute(input, wat.as_bytes())
            .await
            .expect("execute returns Ok(TransitionResult)");

        assert_eq!(
            result.status,
            TransitionStatus::LimitExceeded {
                limit: LimitKind::Time
            }
        );
    }

    #[tokio::test]
    async fn initial_memory_exceeding_limit_reports_memory_limit_exceeded() {
        let engine = WasmtimeEngine::new().expect("engine init");
        // Requests 4 pages (256 KiB) initial memory while policy allows only 64 KiB.
        let wat = r#"
            (module
              (memory (export "memory") 4)
              (func (export "alloc") (param i32) (result i32) i32.const 1024)
              (func (export "run") (param i32 i32) (result i64) i64.const 0))
        "#;

        let cell_id = CellId::new();
        let mut spec = Policy::default_worker().expect("default policy").spec();
        spec.memory_limit_bytes = 64 * 1024;
        let policy = Policy::new(spec).expect("policy");

        let state = CellState {
            cell_id: cell_id.clone(),
            revision: 0,
            data: BTreeMap::new(),
            digest: ContentDigest::of_json(&BTreeMap::<String, StateValue>::new()).expect("digest"),
            updated_at: Utc::now(),
            updated_by: TransitionId::new(),
        };

        let input = TransitionInput {
            cell_id,
            state_revision_expected: 0,
            state,
            policy,
            messages: vec![],
            invocation: None,
            tick: None,
            context: ExecutionContext {
                trace_id: TraceId::new(),
                parent_transition_id: None,
                triggered_at: Utc::now(),
            },
        };

        let result = engine
            .execute(input, wat.as_bytes())
            .await
            .expect("execute returns Ok(TransitionResult)");

        assert_eq!(
            result.status,
            TransitionStatus::LimitExceeded {
                limit: LimitKind::Memory
            }
        );
    }

    #[tokio::test]
    async fn table_growth_beyond_cap_is_denied() {
        let engine = WasmtimeEngine::new().expect("engine init");
        // Attempt to allocate a table larger than MAX_TABLE_ELEMENTS (10_000).
        let wat = r#"
            (module
              (memory (export "memory") 1)
              (table 20000 funcref)
              (func (export "alloc") (param i32) (result i32) i32.const 1024)
              (func (export "run") (param i32 i32) (result i64) i64.const 0))
        "#;

        let cell_id = CellId::new();
        let policy = Policy::default_worker().expect("default policy");
        let state = CellState {
            cell_id: cell_id.clone(),
            revision: 0,
            data: BTreeMap::new(),
            digest: ContentDigest::of_json(&BTreeMap::<String, StateValue>::new()).expect("digest"),
            updated_at: Utc::now(),
            updated_by: TransitionId::new(),
        };

        let input = TransitionInput {
            cell_id,
            state_revision_expected: 0,
            state,
            policy,
            messages: vec![],
            invocation: None,
            tick: None,
            context: ExecutionContext {
                trace_id: TraceId::new(),
                parent_transition_id: None,
                triggered_at: Utc::now(),
            },
        };

        let result = engine
            .execute(input, wat.as_bytes())
            .await
            .expect("execute returns Ok(TransitionResult)");

        assert_eq!(
            result.status,
            TransitionStatus::LimitExceeded {
                limit: LimitKind::Memory
            }
        );
    }

    fn make_test_input(cell_id: CellId, policy: Policy) -> TransitionInput {
        let state = CellState {
            cell_id: cell_id.clone(),
            revision: 0,
            data: BTreeMap::new(),
            digest: ContentDigest::of_json(&BTreeMap::<String, StateValue>::new()).expect("digest"),
            updated_at: Utc::now(),
            updated_by: TransitionId::new(),
        };
        TransitionInput {
            cell_id,
            state_revision_expected: 0,
            state,
            policy,
            messages: vec![],
            invocation: None,
            tick: None,
            context: ExecutionContext {
                trace_id: TraceId::new(),
                parent_transition_id: None,
                triggered_at: Utc::now(),
            },
        }
    }

    #[tokio::test]
    async fn shared_memory_threads_rejected() {
        let wat = r#"
            (module
              (memory (export "memory") 1 2 shared)
              (func (export "alloc") (param i32) (result i32) i32.const 1024)
              (func (export "run") (param i32 i32) (result i64) i64.const 0))
        "#;
        assert!(crate::determinism::validate_wasm_replay_contract(wat.as_bytes()).is_err());

        let engine = WasmtimeEngine::new().expect("engine init");
        let input = make_test_input(CellId::new(), Policy::default_worker().expect("policy"));
        assert!(engine.execute(input, wat.as_bytes()).await.is_err());
    }

    #[tokio::test]
    async fn multi_memory_and_relaxed_simd_rejected() {
        let multi_mem_wat = r#"
            (module
              (memory (export "memory") 1)
              (memory 1)
              (func (export "alloc") (param i32) (result i32) i32.const 1024)
              (func (export "run") (param i32 i32) (result i64) i64.const 0))
        "#;
        assert!(
            crate::determinism::validate_wasm_replay_contract(multi_mem_wat.as_bytes()).is_err()
        );

        let relaxed_simd_wat = r#"
            (module
              (memory (export "memory") 1)
              (func (export "alloc") (param i32) (result i32) i32.const 1024)
              (func (export "run") (param i32 i32) (result i64)
                (drop (f32x4.relaxed_madd
                  (v128.const f32x4 1.0 2.0 3.0 4.0)
                  (v128.const f32x4 1.0 2.0 3.0 4.0)
                  (v128.const f32x4 1.0 2.0 3.0 4.0)))
                i64.const 0))
        "#;
        assert!(
            crate::determinism::validate_wasm_replay_contract(relaxed_simd_wat.as_bytes()).is_err()
        );

        let engine = WasmtimeEngine::new().expect("engine init");
        let input1 = make_test_input(CellId::new(), Policy::default_worker().expect("policy"));
        assert!(engine
            .execute(input1, multi_mem_wat.as_bytes())
            .await
            .is_err());
        let input2 = make_test_input(CellId::new(), Policy::default_worker().expect("policy"));
        assert!(engine
            .execute(input2, relaxed_simd_wat.as_bytes())
            .await
            .is_err());
    }

    #[tokio::test]
    async fn cumulative_table_elements_and_count_capped() {
        let engine = WasmtimeEngine::new().expect("engine init");

        // Two tables each below MAX_TABLE_ELEMENTS (10_000), but sum is 12_000 > 10_000.
        let cumulative_wat = r#"
            (module
              (memory (export "memory") 1)
              (table 6000 funcref)
              (table 6000 funcref)
              (func (export "alloc") (param i32) (result i32) i32.const 1024)
              (func (export "run") (param i32 i32) (result i64) i64.const 0))
        "#;
        let input = make_test_input(CellId::new(), Policy::default_worker().expect("policy"));
        let res = engine
            .execute(input, cumulative_wat.as_bytes())
            .await
            .expect("returns LimitExceeded");
        assert_eq!(
            res.status,
            TransitionStatus::LimitExceeded {
                limit: LimitKind::Memory
            }
        );

        // Five tables exceeds tables() == 4.
        let too_many_tables_wat = r#"
            (module
              (memory (export "memory") 1)
              (table 1 funcref)
              (table 1 funcref)
              (table 1 funcref)
              (table 1 funcref)
              (table 1 funcref)
              (func (export "alloc") (param i32) (result i32) i32.const 1024)
              (func (export "run") (param i32 i32) (result i64) i64.const 0))
        "#;
        let input2 = make_test_input(CellId::new(), Policy::default_worker().expect("policy"));
        let res2 = engine
            .execute(input2, too_many_tables_wat.as_bytes())
            .await
            .expect("returns LimitExceeded or HostError");
        assert_eq!(
            res2.status,
            TransitionStatus::LimitExceeded {
                limit: LimitKind::Memory
            }
        );
    }

    #[tokio::test]
    async fn start_function_trap_is_classified_not_host_error() {
        let engine = WasmtimeEngine::new().expect("engine init");
        let wat = r#"
            (module
              (memory (export "memory") 1)
              (func $boom unreachable)
              (start $boom)
              (func (export "alloc") (param i32) (result i32) i32.const 1024)
              (func (export "run") (param i32 i32) (result i64) i64.const 0))
        "#;
        let input = make_test_input(CellId::new(), Policy::default_worker().expect("policy"));
        let res = engine
            .execute(input, wat.as_bytes())
            .await
            .expect("start trap should yield TransitionResult, not HostError");
        assert!(matches!(res.status, TransitionStatus::Panicked { .. }));
    }

    #[tokio::test]
    async fn null_alloc_pointer_is_rejected() {
        let engine = WasmtimeEngine::new().expect("engine init");
        let wat = r#"
            (module
              (memory (export "memory") 1)
              (func (export "alloc") (param i32) (result i32) i32.const 0)
              (func (export "run") (param i32 i32) (result i64) i64.const 0))
        "#;
        let input = make_test_input(CellId::new(), Policy::default_worker().expect("policy"));
        let res = engine
            .execute(input, wat.as_bytes())
            .await
            .expect("null alloc should return LimitExceeded::Memory");
        assert_eq!(
            res.status,
            TransitionStatus::LimitExceeded {
                limit: LimitKind::Memory
            }
        );
    }
}
