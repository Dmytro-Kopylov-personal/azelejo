use azulejos_core::error::Result;
use azulejos_core::transition::{TransitionInput, TransitionResult};

/// Trait for the WASM execution layer.
///
/// # WASM Module ABI
///
/// Every module uploaded to Azulejos must export the following symbols:
///
/// - `memory`: the WASM linear memory (exported, not imported)
/// - `alloc(size: i32) -> i32`: allocate `size` bytes in WASM memory; returns pointer
/// - `run(input_ptr: i32, input_len: i32) -> i64`: execute a transition
///
/// ## Execution protocol (host side)
///
/// 1. Host serialises `WasmInput` to JSON bytes.
/// 2. Host calls `alloc(len)` to obtain a writable buffer pointer.
/// 3. Host writes the JSON bytes to `memory[ptr..ptr+len]`.
/// 4. Host calls `run(ptr, len)`.
/// 5. `run` returns a packed `i64`: **high 32 bits** = output pointer,
///    **low 32 bits** = output length.
/// 6. Host reads `memory[out_ptr..out_ptr+out_len]` and deserialises as `WasmOutput`.
///
/// ## WasmInput (JSON written into WASM memory before `run`)
///
/// ```json
/// {
///   "state":      { "<key>": <StateValue>, ... },
///   "payload":    "<base64-encoded bytes>" | null,
///   "tick_epoch": 1,
///   "messages":   [ { "from": "<uuid>", "channel": "<id>", "payload": "<base64>" } ]
/// }
/// ```
///
/// - `state`: the cell's current state document (`BTreeMap<String, StateValue>`)
/// - `payload`: the raw invocation payload, base64-encoded; `null` if absent or empty
/// - `tick_epoch`: present on tick transitions, omitted on direct invocations
/// - `messages`: drained mailbox messages; omitted when empty
///
/// ## WasmOutput (JSON read from WASM memory after `run`)
///
/// ```json
/// {
///   "ops":      [ { "op": "set"|"delete"|"increment"|"append", ... } ],
///   "logs":     [ "<message>", ... ],
///   "messages": [ { "to": "<uuid>", "channel": "<id>", "payload": "<base64>" } ]
/// }
/// ```
///
/// - `ops`: `PatchOp` variants serialised with `#[serde(tag = "op", rename_all = "snake_case")]`
/// - `logs`: human-readable log strings emitted during the transition
/// - `messages`: optional (defaults to `[]`); outgoing messages routed on tick transitions
///
/// ## Limits
///
/// - **Fuel**: the host sets a wasmtime fuel budget from `Policy.fuel_limit`. Exhaustion
///   causes a trap which the host converts to `TransitionStatus::LimitExceeded { Fuel }`.
/// - **Time**: the host enforces `policy.time_limit_ms` via wasmtime epoch interruption
///   (with an outer timeout guard), mapping interrupts to `TransitionStatus::LimitExceeded { Time }`.
///
/// ## Compiled module caching
///
/// Implementations MUST cache compiled `wasmtime::Module` objects keyed by `ModuleId`.
/// `Module::new()` (compilation) is expensive; `Instance::new()` (instantiation) is cheap.
/// A new instance is created per transition; the compiled module is reused.
#[async_trait::async_trait]
pub trait WasmRuntime: Send + Sync {
    /// Execute a single transition for the given cell.
    async fn execute(&self, input: TransitionInput, wasm: &[u8]) -> Result<TransitionResult>;
}

pub mod determinism;
pub mod engine;
pub mod module_store;
