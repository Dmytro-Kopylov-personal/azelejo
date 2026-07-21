# Quickstart — Build and Run Your First Cell

This guide walks you from zero to a running cell in about 5 minutes.
You will compile a minimal WASM module, register it, create a cell, trigger a tick,
and read back the execution receipt — all using `curl` against the running HTTP API.

---

## Prerequisites

- Rust toolchain (`rustup default stable`)
- `wat2wasm` from the [WebAssembly Binary Toolkit](https://github.com/WebAssembly/wabt)
  (or use the Rust `wat` crate — see [WASM Modules guide](./guide-wasm-modules.md))
- The control-plane running locally (see below)

---

## 1. Start the control-plane

The easiest way is via the `viz-3d` example, which embeds the full control-plane:

```bash
cargo run -p viz-3d
# Server ready → http://localhost:7777
```

Or start a bare control-plane (no UI) if you have one wired up:

```bash
export AZULEJOS_AUTH_TOKEN=dev-local-token
cargo run -p control-plane
# Listens on http://localhost:3000 by default
```

All `curl` examples below use `http://localhost:7777`. Adjust the port as needed.
If you run `control-plane` directly (not `viz-3d`), add:

```bash
AUTH_HEADER="Authorization: Bearer $AZULEJOS_AUTH_TOKEN"
```

and include `-H "$AUTH_HEADER"` on state-changing requests.

---

## 2. Write a minimal WASM module (WAT)

Create a file `counter.wat`:

```wat
;; A counter cell: on every tick, increments state["count"] by 1.
;; Emits a log message so you can see it in the tick response.

(module
  ;; ── Output (written at compile time into the data section) ──────────────
  ;; The module always returns the same JSON — a real module would
  ;; read state from the input pointer and compute dynamically.
  ;; See guide-wasm-modules.md for the full dynamic pattern.

  (memory (export "memory") 2)

  ;; Static output payload — place it at address 0 in the data section.
  (data (i32.const 0)
    "{\"ops\":[{\"op\":\"increment\",\"key\":\"count\",\"delta\":1}],\"logs\":[\"counted\"]}"
  )

  ;; alloc: the host calls this to request a write buffer.
  ;; For a static module we can ignore the size and return a scratch area
  ;; at page 1 (offset 65536) — the host writes the input there.
  (func (export "alloc") (param $size i32) (result i32)
    i32.const 65536
  )

  ;; run: called with (input_ptr, input_len).
  ;; Returns packed i64: high 32 bits = output pointer, low 32 bits = output length.
  ;; Our output is at address 0; its length is 71 bytes.
  (func (export "run") (param $ptr i32) (param $len i32) (result i64)
    ;; high 32: ptr=0, low 32: len=71
    ;; packed = (0 << 32) | 71 = 71
    i64.const 71
  )
)
```

Compile it to binary WASM:

```bash
wat2wasm counter.wat -o counter.wasm
```

---

## 3. Upload the module

```bash
curl -s -X POST http://localhost:7777/modules \
  --data-binary @counter.wasm \
  -H "Content-Type: application/wasm"
```

Response:

```json
{ "module_id": "a3f8c2d1..." }
```

The `module_id` is the SHA-256 of your WASM bytes — content-addressed, so identical
modules always produce the same ID.

---

## 4. Create a cell

```bash
curl -s -X POST http://localhost:7777/cells \
  -H "Content-Type: application/json" \
  -d '{
    "module_id": "a3f8c2d1...",
    "policy": {
      "id": "...",
      "memory_limit_bytes": 67108864,
      "time_limit_ms": 5000,
      "fuel_limit": 1000000000,
      "mailbox_capacity": 256,
      "allowed_channels": [],
      "state_permissions": "ReadWrite",
      "allowed_effects": [],
      "digest": "..."
    },
    "role": "Worker",
    "initial_state": null
  }'
```

> **Tip:** Instead of constructing the policy JSON by hand, use `Policy::default_worker()`
> in Rust and serialize it. The policy fields must match exactly because the `digest`
> field is SHA-256 of the constraint fields — see [guide-cells.md](./guide-cells.md).

Response:

```json
{ "cell_id": "550e8400-e29b-41d4-a716-446655440000" }
```

---

## 5. Trigger a tick

A tick executes all Idle cells in topological order, advancing the global epoch:

```bash
curl -s -X POST http://localhost:7777/tick
```

Response:

```json
{
  "epoch": 1,
  "results": [
    {
      "cell_id": "550e8400-...",
      "transition_id": "7f3d9a1b-...",
      "status": "Ok",
      "skipped": false
    }
  ]
}
```

The cell ran, incremented its `count` state key, and produced a transition receipt.

---

## 6. Inspect the receipt

```bash
curl -s http://localhost:7777/transitions/7f3d9a1b-.../receipt
```

```json
{
  "transition_id": "7f3d9a1b-...",
  "cell_id": "550e8400-...",
  "module_id": "a3f8c2d1...",
  "policy_digest": "...",
  "input_digest": "...",
  "state_before_digest": "...",
  "state_after_digest": "...",
  "output_digest": "...",
  "status": "Ok",
  "message_outcomes": [],
  "timestamp": "2026-04-09T03:00:00Z"
}
```

Every digest is a SHA-256. You can verify `state_after_digest` independently by:
1. Re-applying the patch (`increment count by 1`) to the pre-state
2. Serialising the result as canonical JSON (BTreeMap order)
3. Computing SHA-256

See [guide-state.md](./guide-state.md) for the full verification walkthrough.

---

## Next steps

| Guide | What you will learn |
|-------|---------------------|
| [guide-wasm-modules.md](./guide-wasm-modules.md) | Full ABI, dynamic state reads, Rust target |
| [guide-cells.md](./guide-cells.md) | NodeRole, Policy design, invoke vs tick |
| [guide-topologies.md](./guide-topologies.md) | Wiring cells with edges, topology patterns |
| [guide-state.md](./guide-state.md) | StateValue, PatchOp semantics, digest verification |
| [api-reference.md](./api-reference.md) | Complete HTTP endpoint reference |
