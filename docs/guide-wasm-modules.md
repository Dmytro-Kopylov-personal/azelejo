# WASM Module Guide

Every cell in Azulejos executes a WebAssembly module under Wasmtime (`crates/runtime/src/engine.rs`). This guide documents the exact ABI contract, input/output JSON schemas, resource limits, and host restrictions.

---

## Required exports & zero-import contract

Every module must export these three symbols and **must not import any host functions** (no WASI, no custom host imports — rejected both at `POST /modules` upload and before execution):

| Export | Signature | Purpose |
|---|---|---|
| `memory` | exported linear memory | Shared address space for host↔module I/O |
| `alloc` | `(i32) -> i32` | Allocate a writable buffer of `size` bytes; returns linear memory offset |
| `run` | `(i32, i32) -> i64` | Execute one transition; returns packed `(out_ptr << 32) \| out_len` |

---

## Execution protocol (host side)

1. Host serializes `WasmInput` to UTF-8 JSON bytes.
2. Host calls `alloc(json_len)` and interprets the returned `i32` as an unsigned 32-bit linear memory offset (`(ptr as u32) as usize`).
3. Host writes `input_json` to `memory[offset .. offset + len]`.
4. Host calls `run(input_ptr, input_len)` and unpacks the `i64`:
   - `out_ptr = ((packed as u64) >> 32) as usize`
   - `out_len = ((packed as u64) & 0xFFFF_FFFF) as usize`
5. Host rejects `out_len > 1_048_576` (1 MiB cap).
6. Host reads `memory[out_ptr .. out_ptr + out_len]` and deserializes `WasmOutput`.

---

## `WasmInput` (JSON)

```json
{
  "state": {
    "count": 42,
    "flag": true,
    "name": "alice"
  },
  "payload": "SGVsbG8=",
  "tick_epoch": 7,
  "messages": [
    {
      "from": "550e8400-e29b-41d4-a716-446655440000",
      "channel": "events",
      "payload": "eyJhY3Rpb24iOiJwaW5nIn0="
    }
  ]
}
```

| Field | Type | Present when |
|---|---|---|
| `state` | `{ [key: string]: StateValue }` | Always (`BTreeMap`, sorted keys) |
| `payload` | `string \| null` | Non-empty base64 invocation payload (`null` on tick or empty invoke) |
| `tick_epoch` | `u64` | Present on `POST /tick`; omitted on direct `POST /cells/:id/invoke` |
| `messages` | `WasmMessage[]` | Present when drained mailbox is non-empty; omitted if empty |

Each `WasmMessage` has `{ "from": "<sender-uuid>", "channel": "<channel-name>", "payload": "<base64>" }`. Modules that do not use messaging may ignore `messages`.

### `StateValue` mapping (untagged JSON)

| Rust variant | JSON |
|---|---|
| `Bool(bool)` | `true` / `false` |
| `Int(i64)` | `42`, `-7` |
| `Float(f64)` | `3.14` |
| `Text(String)` | `"hi"` |
| `List(Vec<StateValue>)` | `[...]` |
| `Map(BTreeMap<String, StateValue>)` | `{...}` |

There is **no `Null` variant** — do not emit `null` as a `StateValue` in `set` or `append`; use `delete` to remove a key.

---

## `WasmOutput` (JSON)

```json
{
  "ops": [
    { "op": "increment", "key": "count", "delta": 1 },
    { "op": "set", "key": "last_epoch", "value": 7 },
    { "op": "append", "key": "events", "value": "tick" }
  ],
  "logs": ["processed tick 7"],
  "messages": [
    {
      "to": "660f9511-e29b-41d4-a716-446655440000",
      "channel": "events",
      "payload": "eyJjb3VudCI6NDN9"
    }
  ]
}
```

| Field | Required | Description |
|---|---|---|
| `ops` | Yes | Array of `PatchOp` (`set`, `delete`, `increment`, `append`) |
| `logs` | Yes | Array of strings mapped to `LogEntry { level: Info, ... }` on `TransitionResult` |
| `messages` | No (default `[]`) | Outbound `WasmMessageOut[]` (`to` UUID, `channel`, base64 `payload`); validated and routed during `POST /tick` |

### `ops` — patch operations

| `op` | Fields | Semantics |
|---|---|---|
| `set` | `key`, `value` | Insert or replace `key` with any `StateValue` |
| `delete` | `key` | Remove `key` (no-op if absent) |
| `increment` | `key`, `delta: i64` | Checked integer addition on `Int` (initializes absent key to `0`). Type mismatch or `i64` overflow fails the commit (`500` on invoke, `CommitFailed` on tick). |
| `append` | `key`, `value` | Push onto `List` (initializes absent key to `[]`). Type mismatch fails the commit. |

> **Note:** Outbound `messages` emitted by WASM are routed during `POST /tick` (validated against roles, active graph edges, mailbox capacity, channel policies, rate limits, and failure scenarios). On direct `POST /cells/:id/invoke`, emitted messages are hashed into `receipt.output_digest` but are not automatically routed to peer mailboxes.

---

## Limits & isolation

Limits come from the cell's current `Policy` (set at creation, updatable via `PUT /cells/:id/policy`):

| Limit | Policy field | Worker default | Enforcement |
|---|---|---|---|
| Fuel | `fuel_limit` | `1_000_000_000` | Wasmtime fuel metering; exhaustion traps → `TransitionStatus::LimitExceeded { limit: Fuel }` |
| Wall time | `time_limit_ms` | `5_000` ms | Wasmtime epoch interruption (10 ms ticker) + outer timeout guard → `TransitionStatus::LimitExceeded { limit: Time }` |
| Linear memory | `memory_limit_bytes` | `67_108_864` (64 MiB) | `ResourceLimiter` caps allocated bytes (`memories=1`, `instances=1`) with rollback on failed growth → `TransitionStatus::LimitExceeded { limit: Memory }` |
| WASM tables | *(fixed host cap)* | `4` tables / `10_000` elements total | `ResourceLimiter` caps table count (`4`) and cumulative elements (`10_000`) → `LimitExceeded { limit: Memory }` |
| Null `alloc` pointer | *(fixed ABI rule)* | non-zero for `input_len > 0` | Returning `0` when input is non-empty yields `LimitExceeded { limit: Memory }` |
| Output buffer | *(fixed host cap)* | `1 MiB` | Returning `out_len > 1_048_576` fails as a host WASM error |
| Output items | *(fixed host cap)* | `1024` ops / `256` logs / `256` messages | Exceeding any count fails the transition with `TransitionStatus::Failed { reason }` |

- Each transition instantiates a **fresh WASM instance** (compiled `wasmtime::Module` is cached by `ModuleId`, bounded to `256` entries).
- Deterministic Wasmtime config disables `wasm_threads`, `wasm_relaxed_simd`, and `wasm_multi_memory`, and enables `cranelift_nan_canonicalization(true)`.
- Transitions that hit a limit or trap (including in a WASM `start` function) do **not** commit state patches, and the cell returns to `Idle`.

---

## Minimal static WAT module

See [`cell-modules/counter.wat`](../cell-modules/counter.wat):

```wat
(module
  (memory (export "memory") 2)

  ;; Static output at address 0 — 68 bytes exact.
  (data (i32.const 0)
    "{\"ops\":[{\"op\":\"increment\",\"key\":\"count\",\"delta\":1}],\"logs\":[\"tick\"]}"
  )

  (func (export "alloc") (param $size i32) (result i32)
    i32.const 65536
  )

  (func (export "run") (param $ptr i32) (param $len i32) (result i64)
    i64.const 68
  )
)
```

---

## Dynamic Rust (`cdylib`) module

See the complete, buildable `no_std` example in [`cell-modules/counter-rs/`](../cell-modules/counter-rs/). To compile it for WASM:

```bash
cd cell-modules/counter-rs
rustup target add wasm32-unknown-unknown
cargo build --release --target wasm32-unknown-unknown
# Output: target/wasm32-unknown-unknown/release/counter_rs.wasm
```

When writing a Rust cell module:
- Always emit valid `StateValue` JSON (avoid serializing `Option::None` as `null` inside `PatchOp::Set`).
- Keep `alloc` bounds-checked (see `cell-modules/counter-rs/src/lib.rs`).
- Do not depend on `std::time`, randomness, or WASI crates — they introduce host imports that fail `POST /modules` validation.

---

## See also

- [guide-determinism.md](./guide-determinism.md) — Determinism contract and replay rules
- [guide-cells.md](./guide-cells.md) — Policy, roles, and cell lifecycle
- [quickstart.md](./quickstart.md) — End-to-end `curl` walkthrough
