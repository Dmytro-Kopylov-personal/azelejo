# Azulejos Examples

Seven runnable demos exercising the in-process stack (Wasmtime + SQLite + petgraph + messaging + audit) without requiring an external server.

| Example | Command | What it demonstrates |
|---|---|---|
| `hello-cell` | `cargo run -p hello-cell` | Module upload, cell creation, `POST /cells/:id/invoke`, transition receipt digests |
| `ping-pong` | `cargo run -p ping-pong` | Two cells wired by a `Bidirectional` `MessageChannel` edge, `POST /messages`, `GET /cells/:id/mailbox` |
| `small-swarm` | `cargo run -p small-swarm` | `Supervisor` + 2 `Worker` cells with 4 unidirectional `MessageChannel` edges |
| `standalone-cell` | `cargo run -p standalone-cell` | Loads compiled `cell-modules/counter-rs` WASM (or inline WAT fallback), runs 3 ticks, prints receipts |
| `epoch-grid` | `cargo run -p epoch-grid` | 5×5 DAG grid ticking 7 epochs with Merkle audit chain verification |
| `viz-terminal` | `TOPOLOGY=grid:4x4 cargo run -p viz-terminal` | Interactive `ratatui` TUI topology explorer |
| `viz-3d` | `TOPOLOGY=assembly-line:3 cargo run -p viz-3d` | Interactive 3D browser visualizer (embedded local HTTP server on `http://localhost:7777`, override via `PORT`) |

See [`docs/demo-topologies.md`](../docs/demo-topologies.md) for all supported `TOPOLOGY` specs and [`docs/guide-wasm-modules.md`](../docs/guide-wasm-modules.md) for the WASM ABI.
