<p align="center">
  <img src="docs/assets/banner.svg" alt="Azulejos — Experimental Deterministic Cellular Graph Runtime" width="100%"/>
</p>

<p align="center">
  <a href="https://github.com/Dmytro-Kopylov-personal/azelejo/actions/workflows/ci.yml"><img src="https://github.com/Dmytro-Kopylov-personal/azelejo/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"/></a>
  <a href="LICENSE-MIT"><img src="https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg" alt="License: MIT OR Apache-2.0"/></a>
</p>

---

## Overview

> ***Azulejos*** *(Portuguese/Spanish for glazed ceramic tilework)* is an experimental **deterministic cellular graph runtime** written in Rust. It explores an execution model where isolated, zero-import WebAssembly (WASM) modules act as cells wired into a typed graph and evolve solely through explicit, auditable state transitions.

Each **cell** pairs a zero-import WASM module with its own versioned JSON state (`BTreeMap`), a content-addressed policy, a graph role (`Worker`, `Supervisor`, `Gateway`, `Sensor`, `Actuator`), and a bounded mailbox. Cells never share memory or read peer state directly. Instead, they advance through explicit transitions (`POST /tick` or `POST /cells/:id/invoke`), exchange messages over typed graph edges, and emit **content-addressed execution receipts** (unsigned in v0) recorded alongside a per-cell SHA-256 Merkle audit chain. Built on that core loop are full state snapshots, deterministic replay, policy dry-runs, fault injection, differential branch runs, invariant checks, an MCP server, and three interactive visualizers (3D web, terminal TUI, and a browser flight recorder).

Azulejos (`v0.1.0`) is an **early research prototype** built to explore deterministic cellular execution, policy governance, and failure simulation — not a hardened multi-tenant production platform.

---

## Visual showcase

<table>
  <tr>
    <td width="50%" valign="top">
      <b>Canonical Epoch Waves &amp; Merkle Receipts</b><br/>
      <code>POST /tick</code> executes every <code>Idle</code> cell in canonical Kahn topological order (<code>BTreeSet&lt;(Uuid, NodeIndex)&gt;</code>) and records content-addressed receipts alongside a per-cell SHA-256 Merkle audit chain.<br/><br/>
      <img src="docs/assets/epoch-tick-wave.gif" alt="Canonical Topological Epoch Wave and Receipt Telemetry"/>
    </td>
    <td width="50%" valign="top">
      <b>Fault Injection &amp; Differential Runs</b><br/>
      <code>POST /diff-run</code> restores a snapshot into two isolated in-memory runtime branches, applies failure scenarios (<code>CellFault</code>, <code>MessageDrop</code>, etc.) or policy overrides to the variant, and reports per-epoch diffs without mutating live state.<br/><br/>
      <img src="docs/assets/chaos-diff-run.gif" alt="Differential Run Baseline vs Fault Variant"/>
    </td>
  </tr>
</table>

<p align="center">
  <img src="docs/assets/terminal-merkle-demo.gif" alt="cargo run -p epoch-grid live terminal output" width="88%"/><br/>
  <sub>Live walkthrough of <code>cargo run -p epoch-grid</code>: 25 WASM cells ticking 7 epochs and verifying a 7-link Merkle audit chain.</sub>
</p>

---

## Quick start

Requires **Rust 1.95+** (see [`rust-toolchain.toml`](rust-toolchain.toml)).

### 1. Zero-prerequisite in-process demos

No server, no database setup, no `wat2wasm` needed:

```bash
cargo run -p epoch-grid         # 5×5 DAG grid ticking 7 epochs + Merkle chain verification
cargo run -p standalone-cell    # Loads cell-modules/counter-rs WASM (or inline WAT fallback)
cargo run -p hello-cell         # Single cell invoke + receipt digests
cargo run -p ping-pong          # Bidirectional MessageChannel between two cells
cargo run -p small-swarm        # Supervisor + 2 Workers graph messaging demo
```

### 2. Interactive visualizers (3D web + Terminal TUI)

```bash
# Browser 3D viewer (embeds an unauthenticated local control-plane on http://localhost:7777)
TOPOLOGY=assembly-line:3 cargo run -p viz-3d

# Terminal TUI (ratatui)
TOPOLOGY=grid:4x4 cargo run -p viz-terminal
```

Supports `grid[:RxC]`, `ring[:N]`, `star[:N]`, `chain[:N]`, `pipeline[:N]` (`viz-3d` only), `watchdog[:N]`, and `assembly-line[:N]`. See [docs/demo-topologies.md](docs/demo-topologies.md).

### 3. Standalone control-plane HTTP server (`azulejos`)

```bash
export AZULEJOS_AUTH_TOKEN=dev-local-token
export AZULEJOS_ADDR=127.0.0.1:3000   # optional (default: 127.0.0.1:3000)
export AZULEJOS_DB=azulejos.db        # optional (default: azulejos.db)
cargo run -p control-plane
```

- All state-changing routes (`POST`, `PUT`, `DELETE`) require `Authorization: Bearer <AZULEJOS_AUTH_TOKEN>` (validated via constant-time SHA-256 digest comparison).
- Read-only `GET` routes — including the embedded **Visual Flight Recorder** dashboard at `http://127.0.0.1:3000/recorder` — work without a token (and `/recorder` includes a token box for triggering `POST /tick`).
- See [Persistence matrix](docs/architecture.md#persistence-matrix) for exactly what survives restarts in the `azulejos` binary vs durable `azulejos-mcp` sandboxes.

### 4. Run the full CI suite

```bash
./scripts/ci.sh
# Runs:
#   cargo fmt --all -- --check
#   cargo clippy --workspace --all-targets -- -D warnings
#   cargo test --workspace
```

---

## How it fits together

```mermaid
flowchart LR
    Caller["HTTP / MCP / Visualizers"] --> CP["control-plane (Axum + Auth)"]
    CP --> Graph["graph (SQLite + petgraph DAG)"]
    CP --> Policy["policy (Caps + Rules)"]
    CP --> Msg["messaging (In-Process Mailboxes)"]
    CP --> Runtime["runtime (Wasmtime: Fuel + Epoch + Memory Caps)"]
    Runtime -->|"StatePatch"| State["state-store (SQLite Optimistic Revision)"]
    CP -->|"Receipt + prev_record_digest"| Audit["audit (SQLite Merkle Chain)"]
```

---

## Documentation

### Start here

| Guide | What's inside |
|---|---|
| [docs/quickstart.md](docs/quickstart.md) | Zero-setup in-process demos + full `wat2wasm` / `curl` / receipt walkthrough |
| [docs/demo-topologies.md](docs/demo-topologies.md) | All implemented `TOPOLOGY=` presets for `viz-3d` and `viz-terminal` |

### Core guides

| Guide | What's inside |
|---|---|
| [docs/guide-cells.md](docs/guide-cells.md) | `CreateCellRequest`, mechanical `NodeRole` rules, `Policy` / `PolicySpec`, lifecycle, invoke vs tick |
| [docs/guide-wasm-modules.md](docs/guide-wasm-modules.md) | WASM ABI (`memory`/`alloc`/`run`), `WasmInput`/`WasmOutput`, limits, and Rust `no_std` `cdylib` |
| [docs/guide-state.md](docs/guide-state.md) | `StateValue`, `PatchOp`, optimistic concurrency, and external Python receipt digest verification |
| [docs/guide-topologies.md](docs/guide-topologies.md) | `EdgeKind` (`MessageChannel`, `DependsOn`, `Supervisory`), DAG ordering, route validation |
| [docs/guide-determinism.md](docs/guide-determinism.md) | Zero-host-import enforcement, NaN canonicalization, and snapshot replay verification |

### Reference & design

| Guide | What's inside |
|---|---|
| [docs/api-reference.md](docs/api-reference.md) | Complete HTTP API reference — all 43 live routes, schemas, and status codes |
| [docs/architecture.md](docs/architecture.md) | As-built architecture, SQLite schemas, persistence matrix, execution flows, trust model |
| [docs/roadmap.md](docs/roadmap.md) | What is built today (Phases I–III) vs long-term research (Phase IV) |
| [docs/project-ideas.md](docs/project-ideas.md) | Concrete experiments and extensions you can build on top of Azulejos |

---

## Model Context Protocol (`azulejos-mcp`)

The `azulejos-mcp` crate is a **stdio** [Model Context Protocol](https://modelcontextprotocol.io/) server (`protocolVersion: "2024-11-05"`). It spins up isolated in-process Azulejos sandboxes (each with its own SQLite catalog and Axum control-plane router) so an LLM can upload WASM, tick graphs, snapshot/replay, and verify receipts.

```bash
cargo run -p azulejos-mcp
```

`stdout` is strictly reserved for newline-delimited JSON-RPC; logs go to `stderr` (`RUST_LOG`, default `warn,azulejos_mcp=info`).

### Environment variables

| Variable | Default | Purpose |
|---|---|---|
| `AZULEJOS_MCP_SANDBOX_DATA` | *(unset — `:memory:` SQLite)* | Directory for durable WAL SQLite sandboxes (`{uuid}.db`, `{uuid}.meta.json`, `{uuid}.sandbox.lock` with exclusive `flock`). Rescans unlocked DBs on startup and recovers persisted max `epoch`. |
| `AZULEJOS_MCP_AUDIT_DB` | *(unset)* | Optional SQLite path logging every completed MCP JSON-RPC request/response (`mcp_exchange` table; fields truncated at 16 KiB). |

### Tools (18)

| Category | Tools |
|---|---|
| Sandboxes | `sandbox_create`, `sandbox_destroy`, `sandbox_list` |
| Modules & Cells | `module_upload_base64`, `cell_create`, `cell_list`, `cell_get`, `cell_get_state`, `cell_get_state_history`, `cell_invoke` |
| Ticks & Snapshots | `tick_once`, `tick_history_get`, `snapshot_take`, `snapshot_list`, `snapshot_get` |
| Audit & Docs | `transition_get`, `transition_receipt`, `docs_get` (`quickstart` \| `wasm_modules` \| `determinism`) |

HTTP-backed tools return `{ "http_status": <code>, "body": <json> }` (setting MCP `isError: true` when `http_status >= 400`); validation or protocol errors return `{ "error": "..." }` with `isError: true`.

Example MCP client config:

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

- **Direct invocation (`POST /cells/:id/invoke`)** — atomically claims an `Idle` cell as `Running`, executes its WASM module with an optional base64 payload, enforces `state_permissions` / `state_key_permissions` / `StateWriteGuard`, commits the state patch with optimistic revision checking, resets to `Idle`, and writes an unsigned content-addressed receipt.
- **Tick / epoch mode (`POST /tick`)** — serialized by `tick_lock` (`423 Locked` on concurrent tick). Validates the DAG (`409 Conflict` on cycle before incrementing the epoch), increments the global epoch counter, drains mailboxes, and executes all `Idle` cells in canonical topological order (Kahn's algorithm tie-broken by `CellId` UUID). Validates and routes emitted messages against roles, active graph edges, `Terminated` recipient check, atomic bounded mailbox capacity, channel policies, rate limits, and active failure scenarios.
- **Snapshots, replay & fault simulation** — `POST /snapshots` captures epoch, cells, states, graph nodes/edges, and mailboxes; `POST /snapshots/:id/restore` and `POST /replay` restore and re-execute deterministically; `POST /simulate` dry-runs policy variants; `POST /diff-run` compares baseline vs scenario/policy-override branches in isolated in-memory runtimes; `/scenarios` and `/invariants` inject failure scenarios and check execution invariants.
- **Reactive cell executor (`crates/cell-executor`)** — currently a compile-time stub. Background wake-on-message tasks are not wired in v0; queued messages are consumed on `POST /tick`.

---

## Trust model (v0)

- **Content-addressed modules:** `ModuleId = SHA-256(wasm_bytes)`. Upload-time and execution-time guards enforce the same deterministic Wasmtime config: reject **all** host imports (including WASI), disable `wasm_threads`, `wasm_relaxed_simd`, and `wasm_multi_memory`, enable Cranelift NaN canonicalization, cap `instances=1`, `memories=1`, `tables=4`, cumulative table elements (`10_000`), module cache (`256`), and `WasmOutput` item counts (`ops<=1024`, `logs<=256`, `messages<=256`).
- **Canonical policy digests:** `Policy.digest = SHA-256(JSON(PolicySpec))` is recomputed server-side on cell creation and policy updates.
- **Unsigned receipts & Merkle audit chain:** every transition records an **unsigned** `Receipt` (`module_id`, `policy_digest`, `input_digest`, `state_before_digest`, `state_after_digest`, deterministic `output_digest`, `status`, `message_outcomes`, `timestamp`) and an `AuditRecord` containing `receipt_digest` chained via `prev_record_digest`. Cryptographic signing and remote attestation are explicitly out of scope for v0.

---

## Non-goals

Out of scope for v0:

- Remote attestation or TEE / confidential computing
- Cryptographically signed modules, policies, or receipts (`Receipt` has a reserved signing extension point; v0 receipts are unsigned)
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
│   ├── messaging/             # In-process bounded per-cell mailboxes (RwLock<HashMap<CellId, VecDeque<Message>>>)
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
├── docs/                      # Guides, API reference, architecture, roadmap, visual assets
└── scripts/
    └── ci.sh                  # Local CI runner (fmt, clippy -D warnings, test)
```

---

## License

Dual-licensed under either of [Apache License 2.0](LICENSE-APACHE) or [MIT License](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this work by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
