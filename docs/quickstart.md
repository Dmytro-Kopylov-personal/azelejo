# Quickstart — Build and Run Your First Cell

This guide covers both zero-setup in-process demos and a full `wat2wasm` + `curl` walkthrough against the HTTP control plane.

---

## 0. Zero-setup in-process demos

To see cells ticking, receipts verifying, and topologies running without installing `wat2wasm` or starting a server, run any of these from the repository root:

```bash
# 5x5 WASM DAG ticking 7 epochs and verifying a 7-link Merkle audit chain:
cargo run -p epoch-grid

# Loads compiled cell-modules/counter-rs WASM (or inline WAT fallback) and ticks 3 epochs:
cargo run -p standalone-cell

# Interactive 3D browser visualizer on http://localhost:7777 (unauthenticated local demo):
TOPOLOGY=assembly-line:3 cargo run -p viz-3d
```

To drive the HTTP API directly with a compiled WASM module, continue below.

---

## Prerequisites

- Rust **1.95+** (see [`rust-toolchain.toml`](../rust-toolchain.toml))
- `wat2wasm` from the [WebAssembly Binary Toolkit](https://github.com/WebAssembly/wabt) — or skip straight to `cargo run -p standalone-cell`, which compiles inline WAT in-process using the `wat` crate

---

## 1. Start the control plane

### Option A — Standalone control-plane server (`azulejos`)

```bash
export AZULEJOS_AUTH_TOKEN=dev-local-token
cargo run -p control-plane
# Listening on http://127.0.0.1:3000 (SQLite DB: ./azulejos.db)
```

Set convenience variables in a second terminal:

```bash
export BASE_URL=http://127.0.0.1:3000
export AUTH_HEADER="Authorization: Bearer dev-local-token"
```

### Option B — Embedded 3D visualizer (`viz-3d`, unauthenticated local demo)

```bash
cargo run -p viz-3d
# Server ready -> http://localhost:7777
```

With Option B, use `BASE_URL=http://localhost:7777/api` and omit `-H "$AUTH_HEADER"` (`http://localhost:7777` serves the 3D UI, while the embedded control-plane API is mounted at `/api`).

---

## 2. Write a minimal WASM module (WAT)

You can use the repository's [`cell-modules/counter.wat`](../cell-modules/counter.wat), or create a file `counter.wat`:

```wat
(module
  (memory (export "memory") 2)

  ;; Static WasmOutput JSON at address 0 — 71 bytes exact.
  (data (i32.const 0)
    "{\"ops\":[{\"op\":\"increment\",\"key\":\"count\",\"delta\":1}],\"logs\":[\"counted\"]}"
  )

  ;; Return page-1 start (65536) as scratch buffer for host-written WasmInput.
  (func (export "alloc") (param $size i32) (result i32)
    i32.const 65536
  )

  ;; Packed i64 return: (out_ptr << 32) | out_len = (0 << 32) | 71 = 71.
  (func (export "run") (param $ptr i32) (param $len i32) (result i64)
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
MODULE_ID=$(curl -s -X POST "$BASE_URL/modules" \
  -H "$AUTH_HEADER" \
  -H "Content-Type: application/wasm" \
  --data-binary @counter.wasm | jq -r '.module_id')
echo "MODULE_ID=$MODULE_ID"
```

`module_id` is `SHA-256(wasm_bytes)`. Upload validation rejects modules that import WASI or any other host functions.

---

## 4. Create a cell

```bash
CELL_ID=$(curl -s -X POST "$BASE_URL/cells" \
  -H "$AUTH_HEADER" \
  -H "Content-Type: application/json" \
  -d "{
    \"module_id\": \"$MODULE_ID\",
    \"policy\": {
      \"id\": \"\",
      \"memory_limit_bytes\": 67108864,
      \"time_limit_ms\": 5000,
      \"fuel_limit\": 1000000000,
      \"mailbox_capacity\": 256,
      \"allowed_channels\": [],
      \"state_permissions\": \"ReadWrite\",
      \"allowed_effects\": [],
      \"digest\": \"\"
    },
    \"role\": \"Worker\",
    \"initial_state\": null
  }" | jq -r '.cell_id')
echo "CELL_ID=$CELL_ID"
```

The server recomputes `policy.id` and `policy.digest` canonically from the policy constraint fields (`PolicySpec`). In Rust code, you can construct role defaults directly with `Policy::default_worker()?` or `Policy::default_for_role(&role)?`.

---

## 5. Trigger a tick

A tick advances the global epoch and executes all `Idle` cells in canonical topological order:

```bash
TICK=$(curl -s -X POST "$BASE_URL/tick" -H "$AUTH_HEADER")
echo "$TICK" | jq .
```

Example response:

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

Check the updated cell state:

```bash
curl -s "$BASE_URL/cells/$CELL_ID/state" | jq .
```

`data.count` is now `1` at `revision: 1`.

---

## 6. Inspect the receipt

```bash
TXN_ID=$(echo "$TICK" | jq -r '.results[0].transition_id')
curl -s "$BASE_URL/transitions/$TXN_ID/receipt" | jq .
```

```json
{
  "transition_id": "7f3d9a1b-...",
  "cell_id": "550e8400-...",
  "module_id": "a3f8c2d1...",
  "policy_digest": "...",
  "input_digest": "...",
  "state_before_digest": "44136fa355b3678a...",
  "state_after_digest": "...",
  "output_digest": "4f53cda18c2baa0c...",
  "status": "Ok",
  "message_outcomes": [],
  "timestamp": "2026-04-09T03:00:00Z"
}
```

Receipts are unsigned in v0; every digest is a SHA-256 that can be verified independently (see [guide-state.md](./guide-state.md)).

You can also open `$BASE_URL/recorder` in a browser to inspect the graph, state revisions, and tick history visually.

---

## Next steps

| Guide | What you will learn |
|---|---|
| [guide-wasm-modules.md](./guide-wasm-modules.md) | Full ABI (`WasmInput` / `WasmOutput`, messages, limits, Rust `cdylib`) |
| [guide-cells.md](./guide-cells.md) | `NodeRole`, `Policy` rules & capabilities, lifecycle, invoke vs tick |
| [guide-topologies.md](./guide-topologies.md) | Wiring cells with edges, DAG ordering, route validation |
| [guide-state.md](./guide-state.md) | `StateValue`, `PatchOp`, optimistic concurrency, external digest verification |
| [guide-determinism.md](./guide-determinism.md) | Determinism contract and snapshot replay verification |
| [api-reference.md](./api-reference.md) | Complete HTTP endpoint reference |
