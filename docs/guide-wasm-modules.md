# WASM Module Guide

Every cell in Azulejos executes a WASM module.
This guide covers the full ABI contract: what your module must export,
how the host passes state in and reads patch ops out, and how limits are enforced.

---

## The three required exports

Every WASM module must export exactly these three things:

| Export | Signature | Purpose |
|--------|-----------|---------|
| `memory` | (linear memory) | Shared address space for host↔module I/O |
| `alloc` | `(i32) -> i32` | Allocate a write buffer; host writes input here |
| `run` | `(i32, i32) -> i64` | Execute the transition; return output location |

---

## Execution protocol (step by step)

The host (wasmtime) drives every transition:

```
1.  Serialise WasmInput  →  JSON bytes
2.  Call alloc(json_len) →  ptr
3.  Write JSON bytes to  memory[ptr .. ptr+len]
4.  Call run(ptr, len)   →  packed_i64
5.  out_ptr = packed_i64 >> 32
    out_len = packed_i64 & 0xFFFF_FFFF
6.  Read memory[out_ptr .. out_ptr+out_len]
7.  Deserialise WasmOutput JSON
8.  Apply ops to cell state
```

---

## WasmInput (JSON)

The host writes this JSON into your module's memory before calling `run`:

```json
{
  "state": {
    "count": 42,
    "flag": true,
    "name": "alice"
  },
  "payload": "SGVsbG8=",
  "tick_epoch": 7
}
```

| Field | Type | Present when |
|-------|------|--------------|
| `state` | `{ [key: string]: StateValue }` | Always |
| `payload` | `string \| null` | Non-empty invocation payload (base64) |
| `tick_epoch` | `number \| null` | Tick-triggered transition; omitted for direct invokes |

**StateValue** is untagged JSON — the Rust type maps to JSON as:

| Rust variant | JSON |
|---|---|
| `Bool(true)` | `true` |
| `Int(42)` | `42` |
| `Float(3.14)` | `3.14` |
| `Text("hi")` | `"hi"` |
| `List([…])` | `[…]` |
| `Map({…})` | `{…}` |

> **Caution:** JSON deserialisation resolves ambiguity in declaration order.
> `Bool` is tried before `Int`; `Int` before `Float`. Never rely on `null` —
> use `PatchOp::Delete` instead (there is no `Null` variant).

---

## WasmOutput (JSON)

Your module writes this JSON into linear memory and encodes its location in the `run` return value:

```json
{
  "ops": [
    { "op": "increment", "key": "count", "delta": 1 },
    { "op": "set",       "key": "last_seen", "value": "2026-04-09" },
    { "op": "append",    "key": "events",    "value": "tick" }
  ],
  "logs": ["processed tick 7", "count is now 43"]
}
```

### ops — patch operations

| `op` | Additional fields | Semantics |
|------|------------------|-----------|
| `set` | `key`, `value` | Insert or replace a key with any StateValue |
| `delete` | `key` | Remove a key (no error if absent) |
| `increment` | `key`, `delta: i64` | Add `delta` to an Int key (creates key=0 first if absent) |
| `append` | `key`, `value` | Push value onto a List key (creates empty list if absent) |

`increment` on a non-Int key → transition fails with `TransitionStatus::Failed`.
`append` on a non-List key → same.

### logs

Strings in `logs` become `LogEntry { level: Info, message, … }` records attached to
the `TransitionResult`. They appear in tick response logs and are queryable via
`GET /transitions/:id`.

---

## Packing the output pointer into i64

```
packed_i64 = (out_ptr as u64) << 32 | (out_len as u64)
```

In WAT:

```wat
;; Assume output is at address 1000 and 64 bytes long.
(func (export "run") (param $ptr i32) (param $len i32) (result i64)
  ;; (1000 << 32) | 64
  i64.const 1000
  i64.const 32
  i64.shl
  i64.const 64
  i64.or
)
```

The host caps output at **1 MiB**. Returning a length above that is a host error,
not a trap — the transition is rejected and logged as `HostError`.

---

## Limits

All limits come from the cell's `Policy` (set at creation time, immutable):

| Limit | Policy field | Default | What happens when exceeded |
|-------|-------------|---------|---------------------------|
| Fuel | `fuel_limit` | 1,000,000,000 instructions | `TransitionStatus::LimitExceeded { limit: Fuel }` — wasmtime `OutOfFuel` trap |
| Wall time | `time_limit_ms` | 5,000 ms | `TransitionStatus::LimitExceeded { limit: Time }` — future cancelled, cell reset to Idle |
| Memory | `memory_limit_bytes` | 64 MiB | `memory.grow` returns -1; any write past the limit segfaults inside WASM |

Limit-exceeded transitions **do not commit** state changes. The cell reverts to Idle.

---

## Minimal static WAT module

The counter example from the quickstart — returns a constant output regardless of input:

```wat
(module
  (memory (export "memory") 2)

  ;; Static output at address 0, length 71 bytes
  (data (i32.const 0)
    "{\"ops\":[{\"op\":\"increment\",\"key\":\"count\",\"delta\":1}],\"logs\":[\"tick\"]}"
  )

  (func (export "alloc") (param $size i32) (result i32)
    i32.const 65536   ;; scratch area at page 1; host writes input here
  )

  (func (export "run") (param $ptr i32) (param $len i32) (result i64)
    i64.const 71      ;; ptr=0 (high 32 bits = 0), len=71
  )
)
```

> This pattern is fine for demos. A production module must read the input pointer,
> parse state, and compute output dynamically. See the dynamic pattern below.

---

## Dynamic WAT pattern

A module that reads `state["count"]` and branches is too complex for inline WAT —
use the **Rust → `wasm32-unknown-unknown`** target instead.

### Rust module skeleton

```toml
# Cargo.toml
[package]
name = "my-cell"
version = "0.1.0"
edition = "2021"

[lib]
crate-type = ["cdylib"]

[dependencies]
serde = { version = "1", features = ["derive"] }
serde_json = "1"
```

```rust
// src/lib.rs
use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;

// ── Minimal bump-allocator ABI ────────────────────────────────────────────────

#[no_mangle]
pub extern "C" fn alloc(size: i32) -> i32 {
    let layout = Layout::from_size_align(size as usize, 8).unwrap();
    unsafe { System.alloc(layout) as i32 }
}

// ── WASM I/O types (mirror the host's schema) ─────────────────────────────────

#[derive(serde::Deserialize)]
struct Input {
    state: BTreeMap<String, serde_json::Value>,
    #[serde(default)]
    tick_epoch: Option<u64>,
    #[serde(default)]
    payload: Option<String>,
}

#[derive(serde::Serialize)]
struct Output {
    ops: Vec<Op>,
    logs: Vec<String>,
}

#[derive(serde::Serialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Op {
    Increment { key: String, delta: i64 },
    Set { key: String, value: serde_json::Value },
}

// ── Transition logic ──────────────────────────────────────────────────────────

#[no_mangle]
pub extern "C" fn run(ptr: i32, len: i32) -> i64 {
    // Safety: host guarantees ptr/len point to valid WasmInput JSON in our memory.
    let input_bytes = unsafe {
        std::slice::from_raw_parts(ptr as *const u8, len as usize)
    };
    let input: Input = serde_json::from_slice(input_bytes).expect("invalid WasmInput");

    let count = input.state
        .get("count")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);

    let output = Output {
        ops: vec![
            Op::Increment { key: "count".into(), delta: 1 },
            Op::Set {
                key: "last_epoch".into(),
                value: serde_json::json!(input.tick_epoch),
            },
        ],
        logs: vec![format!("count was {count}, incremented")],
    };

    let out_bytes = serde_json::to_vec(&output).expect("serialise output");
    let out_ptr = out_bytes.as_ptr() as i32;
    let out_len = out_bytes.len() as i32;
    std::mem::forget(out_bytes); // keep alive until host reads it

    ((out_ptr as i64) << 32) | (out_len as i64)
}
```

Compile:

```bash
cargo build --target wasm32-unknown-unknown --release
# output: target/wasm32-unknown-unknown/release/my_cell.wasm
```

Upload via `POST /modules` as in the quickstart.

---

## Module identity

`ModuleId` is the **SHA-256 of the raw WASM bytes**.
Two identical WASM binaries always produce the same `module_id`.
This means a module is content-addressed: you cannot mutate a module after upload.
To change behaviour, compile a new binary and register it as a new module,
then create a new cell pointing to the new `module_id`.

---

## Wasmtime caching model

The engine caches compiled `wasmtime::Module` objects by `ModuleId` in a `Mutex<HashMap>`.
The first execution of a module triggers JIT compilation (slow); all subsequent executions
reuse the compiled artifact (fast). Each transition gets a **fresh instance** — no shared
mutable globals between ticks.

---

## See also

- [guide-cells.md](./guide-cells.md) — Policy limits, NodeRole, cell lifecycle
- [quickstart.md](./quickstart.md) — End-to-end example with `curl`
