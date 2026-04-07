# Azulejos Examples

Three runnable demos that exercise the full in-process stack
(wasmtime + SQLite + petgraph + messaging) without needing a running server.
Each binary spins up an `AppState`, wires a real `axum::Router`, and drives it
via `tower::ServiceExt::oneshot` — the same pattern used in integration tests.

---

## hello-cell

The simplest possible demo: one WASM cell that sets a state key and emits a log.

```
cargo run -p hello-cell
```

What it shows:
- Module registration (`POST /modules`)
- Cell creation (`POST /cells`)
- Invocation (`POST /cells/:id/invoke`) with a base64-encoded payload
- Transition receipt: `state_before_digest`, `state_after_digest`, `output_digest`

---

## ping-pong

Two cells connected by a **Bidirectional** `MessageChannel` edge on `ch-ping-pong`.

```
cargo run -p ping-pong
```

What it shows:
- Graph edge creation (`POST /graph/edges`, Bidirectional)
- `POST /messages` — graph-validated routing: allowed A→B and B→A
- `GET /cells/:id/mailbox` — non-destructive mailbox snapshot
- A 403 would appear if the edge were missing or direction wrong

---

## small-swarm

Three cells in a supervisor/worker topology:

```
coordinator (Supervisor)
    │── [ch-dispatch] ──▶ worker-a (Worker)
    │── [ch-dispatch] ──▶ worker-b (Worker)
    ◀── [ch-report]  ──── worker-a
    ◀── [ch-report]  ──── worker-b
```

```
cargo run -p small-swarm
```

What it shows:
- Multi-cell graph with 4 directed edges
- Unidirectional edges gating direction of message flow
- Coordinator dispatching work to both workers
- Workers reporting back; coordinator mailbox accumulates two reports
- `GET /graph/edges` showing the full topology

---

## Architecture note

The WASM modules in these examples are inlined as WAT (WebAssembly Text Format)
and compiled at runtime via the `wat` crate. They always return a static JSON
`WasmOutput { ops, logs }` — suitable for demonstrating state transitions without
requiring a full Rust→WASM toolchain.

For the full WASM ABI contract, see [`docs/architecture.md`](../docs/architecture.md).
