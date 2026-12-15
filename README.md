# Azulejos

[![CI](https://github.com/Dmytro-Kopylov-personal/azelejo/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Dmytro-Kopylov-personal/azelejo/actions/workflows/ci.yml)

**Azulejos** is an experimental **deterministic cellular graph runtime** written in Rust with content-addressed execution receipts (unsigned in v0, structured for future signing and attestation).

Small WebAssembly modules execute as isolated **cells**, cells are wired into typed **graphs**, and system behavior emerges through explicit **state transitions**, **graph- and policy-governed messaging**, and **epoch ticks**.

---

## Status

Early prototype / research codebase (`v0.1.0`).

Azulejos is built to explore and test cellular execution semantics, deterministic replay, policy governance, and failure simulation — not as a hardened multi-tenant production platform.

---

## Quick start

Requires **Rust 1.95+** (see [`rust-toolchain.toml`](rust-toolchain.toml)).

### Run an in-process example

```bash
cargo run -p hello-cell
cargo run -p ping-pong
cargo run -p small-swarm
cargo run -p standalone-cell
cargo run -p epoch-grid
```

### Run the interactive visualizers

```bash
# Terminal TUI (ratatui)
TOPOLOGY=grid:4x4 cargo run -p viz-terminal

# Browser 3D viewer (embeds an unauthenticated local control-plane on http://localhost:7777)
TOPOLOGY=assembly-line:3 cargo run -p viz-3d
```

See [docs/demo-topologies.md](docs/demo-topologies.md) for all supported `TOPOLOGY` specs.

### Run the control-plane HTTP server (`azulejos`)

```bash
export AZULEJOS_AUTH_TOKEN=dev-local-token
export AZULEJOS_ADDR=127.0.0.1:3000   # optional (default: 127.0.0.1:3000)
export AZULEJOS_DB=azulejos.db        # optional (default: azulejos.db)
cargo run -p control-plane
```

- State-changing routes (`POST`, `PUT`, `DELETE`) require `Authorization: Bearer <AZULEJOS_AUTH_TOKEN>` (validated via constant-time SHA-256 digest comparison).
- Read-only routes (`GET`) — including the built-in Visual Flight Recorder dashboard at `GET /recorder` — remain accessible without a token.
- Modules, cells, state revisions, graph topology, and audit records/receipts are persisted in SQLite (`WAL` mode). In the standalone `azulejos` binary, snapshots, tick history, failure scenarios, invariants, and mailboxes use in-memory stores (and the global epoch counter starts at `0` on restart).

### Run the test suite

```bash
./scripts/ci.sh
# Equivalent to:
#   cargo fmt --all -- --check
#   cargo clippy --workspace --all-targets -- -D warnings
#   cargo test --workspace
```

---

## Documentation

| Guide | Description |
|-------|-------------|
| [docs/quickstart.md](docs/quickstart.md) | 5-minute walkthrough: compile a WAT module, register it, create a cell, tick, and inspect the receipt |
| [docs/guide-wasm-modules.md](docs/guide-wasm-modules.md) | WASM ABI (`memory`/`alloc`/`run`), `WasmInput`/`WasmOutput`, limits, and Rust `cdylib` example |
| [docs/guide-cells.md](docs/guide-cells.md) | `CreateCellRequest`, `NodeRole` enforcement, `Policy` / `PolicySpec`, lifecycle, invoke vs tick |
| [docs/guide-topologies.md](docs/guide-topologies.md) | `EdgeKind` variants (`MessageChannel`, `DependsOn`, `Supervisory`), DAG tick ordering, route checks |
| [docs/guide-state.md](docs/guide-state.md) | `StateValue`, `PatchOp`, optimistic concurrency, and external receipt digest verification |
| [docs/guide-determinism.md](docs/guide-determinism.md) | Module determinism contract, upload/runtime host-import rejection, and snapshot replay verification |
| [docs/api-reference.md](docs/api-reference.md) | Complete HTTP API reference — every route, request/response schema, and status code |
| [docs/demo-topologies.md](docs/demo-topologies.md) | Implemented `TOPOLOGY=` presets for `viz-3d` and `viz-terminal` |
| [docs/architecture.md](docs/architecture.md) | Architecture specification — concepts, layers, schemas, execution model, and trust model |
| [docs/roadmap.md](docs/roadmap.md) | As-built status and post-v0 strategic roadmap |
| [docs/project-ideas.md](docs/project-ideas.md) | Extension ideas and experiments on top of Azulejos |

---

## Model Context Protocol (MCP)

The `azulejos-mcp` crate is a **stdio** [Model Context Protocol](https://modelcontextprotocol.io/) server (`protocolVersion: "2024-11-05"`). It manages isolated in-process Azulejos sandboxes (each with its own SQLite database and control-plane router).

### Run

```bash
cargo run -p azulejos-mcp
```

`stdout` is reserved for newline-delimited JSON-RPC; logs are written to `stderr` only (controlled via `RUST_LOG`, default `warn,azulejos_mcp=info`).

### Environment variables

| Variable | Default | Purpose |
|----------|---------|---------|
| `AZULEJOS_MCP_SANDBOX_DATA` | *(unset — in-memory `:memory:` SQLite)* | Writable directory for durable sandboxes (`{uuid}.db` in WAL mode, `{uuid}.meta.json`, `{uuid}.sandbox.lock`). On startup, scans the directory and reopens unlocked sessions, recovering the highest persisted epoch. |
| `AZULEJOS_MCP_AUDIT_DB` | *(unset)* | Optional SQLite path recording each completed MCP JSON-RPC request/response pair (`mcp_exchange` table; fields truncated at 16 KiB). |

### Tools (18)

| Category | Tools |
|----------|-------|
| Sandboxes | `sandbox_create`, `sandbox_destroy`, `sandbox_list` |
| Modules & Cells | `module_upload_base64`, `cell_create`, `cell_list`, `cell_get`, `cell_get_state`, `cell_get_state_history`, `cell_invoke` |
| Ticks & Snapshots | `tick_once`, `tick_history_get`, `snapshot_take`, `snapshot_list`, `snapshot_get` |
| Audit & Docs | `transition_get`, `transition_receipt`, `docs_get` (`quickstart` \| `wasm_modules` \| `determinism`) |

HTTP-backed tools return JSON `{ "http_status": <code>, "body": <json> }`; validation or protocol errors return `{ "error": "..." }`.

Example MCP client snippet:

```json
{
  "mcpServers": {
    "azulejos": {
      "command": "cargo",
      "args": ["run", "-p", "azulejos-mcp", "--quiet"],
      "cwd": "/absolute/path/to/azelejo"
    }
  }
}
```

---

## Execution model

- **Direct invocation (`POST /cells/:id/invoke`)** — claims a single `Idle` cell as `Running`, executes its WASM module with an optional base64 payload, enforces state write policies (`state_permissions`, `state_key_permissions`, `StateWriteGuard`), commits the state patch with optimistic revision checking, resets to `Idle`, and records an unsigned content-addressed receipt.
- **Tick / epoch mode (`POST /tick`)** — serialized by `tick_lock` (`423 Locked` on concurrent tick). Increments the global epoch counter, drains each cell's mailbox, and executes all `Idle` cells in canonical topological order (Kahn's algorithm tie-broken by `CellId` UUID; cyclic graphs return `409 Conflict`). Validates and routes emitted messages against roles, active graph edges, mailbox capacity, channel policies, rate limits, and active failure scenarios.
- **Snapshots, replay, and simulation** — `POST /snapshots` captures epoch, cells, states, graph nodes/edges, and mailboxes at tick boundaries; `POST /snapshots/:id/restore` and `POST /replay` rewind and re-execute deterministically; `POST /simulate` dry-runs policy variants; `POST /diff-run` compares baseline vs scenario/policy-override branches; `/scenarios` and `/invariants` support fault injection and post-run assertions.
- **Reactive cell executor (`crates/cell-executor`)** — currently a compile-time stub. Background wake-on-message tasks are not wired in v0; queued messages are consumed on `POST /tick`.

---

## Trust model (v0)

- **Content-addressed modules:** `ModuleId = SHA-256(wasm_bytes)`. Upload-time and execution-time checks reject all host imports (including WASI); Cranelift NaN canonicalization is enabled.
- **Canonical policy digests:** `Policy.digest = SHA-256(JSON(PolicySpec))` is recomputed server-side on cell creation and policy updates.
- **Unsigned receipts & Merkle audit chain:** every transition records a `Receipt` (`module_id`, `policy_digest`, `input_digest`, `state_before_digest`, `state_after_digest`, `output_digest`, `status`, `message_outcomes`, `timestamp`) and an `AuditRecord` linked to the cell's previous record via `prev_record_digest`. Cryptographic signing and remote attestation are not implemented in v0.

---

## Non-goals (v0)

- Remote attestation or TEE/confidential computing
- Signed modules/policies/receipts (schema has a signing extension point; receipts are unsigned in v0)
- Production multi-tenancy or internet-scale clustering
- Exactly-once distributed messaging or multi-node federation
- Generalized workflow DSL or graph query language

---

## Repository structure

```text
azelejo/
├── Cargo.toml                 # Workspace root (excludes cell-modules/counter-rs)
├── rust-toolchain.toml        # Rust 1.95.0 toolchain pin
├── crates/
│   ├── azulejos-core/         # Shared domain types (Cell, Policy, State, Graph, Message, Receipt, Snapshot, Simulation)
│   ├── control-plane/         # Axum HTTP API (`azulejos` binary) + embedded Visual Flight Recorder (`/recorder`)
│   ├── runtime/               # Wasmtime engine, fuel/memory/table/epoch-time limits, module store, determinism check
│   ├── state-store/           # SQLite & in-memory cell registry and versioned KV state store
│   ├── graph/                 # SQLite persistence + petgraph StableDiGraph index + canonical Kahn topo-sort
│   ├── messaging/             # In-process per-cell mailboxes (RwLock<HashMap<CellId, VecDeque<Message>>>)
│   ├── cell-executor/         # Stub reserved for future reactive per-cell waker tasks
│   ├── policy/                # Channel capability/rule evaluation and PolicyRule checks
│   ├── audit/                 # SQLite & in-memory append-only Merkle-chained audit records and receipts
│   └── azulejos-mcp/          # Stdio MCP server managing isolated ephemeral or durable sandboxes
├── cell-modules/
│   ├── counter.wat            # Minimal static WAT counter module
│   └── counter-rs/            # Standalone no_std Rust -> wasm32-unknown-unknown counter module
├── examples/
│   ├── hello-cell/            # Single-cell direct invocation + receipt
│   ├── ping-pong/             # Bidirectional MessageChannel between two cells
│   ├── small-swarm/           # Supervisor + 2 workers graph messaging demo
│   ├── standalone-cell/       # Loads counter-rs WASM (or inline WAT fallback) and ticks 3 epochs
│   ├── epoch-grid/            # 5x5 DAG grid ticking 7 epochs with Merkle audit chain verification
│   ├── viz-terminal/          # Interactive ratatui TUI graph visualizer
│   └── viz-3d/                # Interactive 3D browser graph visualizer (port 7777)
├── tests/
│   └── integration/           # End-to-end HTTP integration test suites (m1..m16)
├── docs/                      # Guides, API reference, architecture, roadmap
└── scripts/
    └── ci.sh                  # Local CI runner (fmt, clippy -D warnings, test)
```

---

## License

Dual-licensed under either of [Apache License 2.0](LICENSE-APACHE) or [MIT License](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this work by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
