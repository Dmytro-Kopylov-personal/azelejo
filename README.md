# Azulejos

[![CI](https://github.com/Dmytro-Kopylov-personal/azelejo/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Dmytro-Kopylov-personal/azelejo/actions/workflows/ci.yml)

**Azulejos** is an experimental **deterministic cellular graph runtime** with content-addressed execution receipts (unsigned in v0, structured for future signing and attestation).

It explores a runtime model where small WASM programs execute as isolated **cells**, cells form governed **graphs**, and system behavior emerges through explicit **state transitions**, **messaging**, and **policy-bound interaction**.

This repository is the first cut of that idea.

---

## Status

Early prototype / research project.

Azulejos is intended to help answer architectural questions, not to present a finished production platform.

Current focus:

- validate the core cell model
- define execution semantics
- build a minimal runtime loop
- test graph-constrained messaging
- create a path toward stronger trust and attestation

---

## Documentation

| Guide | Description |
|-------|-------------|
| [docs/quickstart.md](docs/quickstart.md) | 5-minute end-to-end walkthrough: compile a WASM module, create a cell, run a tick |
| [docs/guide-wasm-modules.md](docs/guide-wasm-modules.md) | Full WASM ABI contract — `memory`/`alloc`/`run` exports, `WasmInput`/`WasmOutput`, limits |
| [docs/guide-cells.md](docs/guide-cells.md) | `CreateCellRequest`, `NodeRole` semantics, `Policy` design, invoke vs tick |
| [docs/guide-topologies.md](docs/guide-topologies.md) | `EdgeKind` variants, building grid/ring/star/chain topologies, tick constraints |
| [docs/guide-state.md](docs/guide-state.md) | `StateValue`, `PatchOp` semantics, digest verification, receipt walkthrough |
| [docs/api-reference.md](docs/api-reference.md) | Complete HTTP API reference — all endpoints, schemas, status codes, curl examples |
| [docs/architecture.md](docs/architecture.md) | Architecture whitepaper — concepts, execution model, trust model |
| [docs/roadmap.md](docs/roadmap.md) | Strategic roadmap — phases, priorities, design principles, success criteria |

### Model Context Protocol (MCP)

The `azulejos-mcp` crate is a **stdio** [Model Context Protocol](https://modelcontextprotocol.io/) server for LLM-assisted workflows. Tools create isolated sandboxes (SQLite catalog + full control-plane in-process): module upload, cells, invoke, ticks, snapshots, transition receipts, and bundled doc excerpts.

**Durable sandboxes:** set `AZULEJOS_MCP_SANDBOX_DATA` to a writable directory. Each session writes `{session_id}.db` (SQLite WAL) with catalog, WASM blobs, snapshots, **tick epoch history**, **failure scenarios**, and **invariants** in the same file. Beside it: `{session_id}.meta.json` (label + `created_at`) and `{session_id}.sandbox.lock` holding an exclusive OS lock so **only one MCP process attaches** that DB — a rescanned directory skips `.db` files whose lock is already held. Creating a sandbox also fails cleanly if something else owns the lock. `sandbox_destroy` deletes the `.db`, meta, and lock sidecar after releasing the lock.

**Ephemeral (default):** if the variable is unset, sandboxes use in-memory SQLite and disappear when the process exits.

In-memory **Wasmtime** JIT cache is always per process; WASM **bytes** and the cell/graph/audit catalog survive restarts only when stored in the session DB (durable mode).

Run from the repository root:

```bash
cargo run -p azulejos-mcp
```

Keep **stdout** dedicated to MCP JSON-RPC. Logs use **stderr** only.

Optional: append each JSON-RPC **request/response pair** (large fields truncated) to a **file-backed SQLite** database:

```bash
export AZULEJOS_MCP_AUDIT_DB=/tmp/azulejos-mcp-audit.db
cargo run -p azulejos-mcp
```

That persists an MCP **traffic** audit trail across restarts (separate from the sandbox DB).

To persist **sandbox state** itself, use **`AZULEJOS_MCP_SANDBOX_DATA`** (see above) instead.

Example Cursor-style server snippet (adapt `cwd` and config location to your client):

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

HTTP-backed tools return JSON with `http_status` and `body`; protocol or validation failures return `{ "error": "..." }`.

---

## Goals

The first implementation should prove a small number of important ideas.

### Primary goals
- run small WebAssembly modules safely
- represent running units as **cells**
- give each cell:
  - identity
  - local state
  - policy
  - graph relationships
- support explicit transitions
- support simple message passing between cells
- constrain interactions through graph topology
- capture structured execution records
- leave a clear path toward signed artifacts, receipts, and attestation

### Secondary goals
- support concurrent execution
- support both stateless and stateful cells
- support async execution first
- support tick/epoch execution
- make architecture easy to inspect and reason about

---

## Non-goals

To keep the first cut focused, Azulejos does **not** aim to solve all runtime problems.

Not in scope for v0:

- full remote attestation
- confidential computing / TEE support
- full workflow orchestration language
- generalized graph query engine
- arbitrary semantic reasoning
- exactly-once distributed messaging
- production multi-tenancy
- internet-scale clustering
- full enterprise governance stack

---

## Core concepts

### Module
A WebAssembly artifact that defines behavior.

### Cell
A deployed execution unit:
- module + local state + policy + identity

### Graph
A typed topology describing which cells may interact and how.

### Transition
A single execution step of a cell:
- inputs + current state + context -> proposed outputs/state change

### Message
A signal or payload exchanged between cells through governed channels.

### Policy
Execution constraints and capabilities:
- memory/time limits
- allowed messaging
- allowed state access
- allowed effects

### Receipt
A structured record of a transition or execution event.

---

## Architecture

The initial architecture should stay small and explicit.

### 1. Control Plane
Responsible for:
- registering modules
- creating cells
- defining graph topology
- invoking cells
- inspecting runtime state

### 2. Runtime / Worker
Responsible for:
- loading WASM modules
- executing transitions
- enforcing basic limits
- returning outputs and execution metadata

### 3. State Store
Responsible for:
- local cell state
- state revision tracking
- transition persistence

### 4. Graph Layer
Responsible for:
- storing cell relationships
- validating allowed interactions
- constraining message routes / dependency edges

### 5. Messaging Layer
Responsible for:
- simple publish / deliver model
- bounded delivery semantics
- policy-aware message routing

### 6. Audit / Trace Layer
Responsible for:
- structured execution records
- transition logs
- parent/child trace links
- eventual receipt generation

---

## Execution model

Azulejos is built around **cells** and **transitions**.

A cell executes against:
- current local state
- input message(s) or invocation payload
- execution context
- policy constraints

Execution produces a transition result, which may include:
- next state or state patch
- emitted messages
- effect intents
- logs / metrics
- status

### Execution modes (v0 status)

In v0, execution is driven explicitly through the HTTP control plane:

- **Direct invocation (`POST /cells/:id/invoke`)** — executes a single cell against its current state and an invocation payload, commits the resulting patch, and records an unsigned content-addressed receipt.
- **Tick / epoch mode (`POST /tick`)** — advances a global epoch counter and executes all `Idle` cells in topological order (sources before sinks), draining each cell's mailbox before execution. Each cell receives a `TickPayload { epoch }` so WASM modules can distinguish tick-triggered transitions from direct invocations. Ticks are serialized (`423 Locked` on concurrent tick) and return per-cell results including transition IDs and skip reasons.
- **Autonomous reactive executor (`crates/cell-executor`)** — currently a stub. Automatic background wake-on-message tasks are designed in `docs/architecture.md` but not yet wired in v0; messages enqueued via `POST /messages` or emitted during transitions are consumed on `POST /tick`.

---

## Trust model

Azulejos is designed for **layered trust**.

The first implementation should prepare for stronger trust without requiring full attestation on day one.

### v0 trust expectations
- module identity by digest
- explicit policy objects
- structured execution records
- clear boundaries between code, state, and messaging

### Later trust layers
- signed artifacts
- signed manifests
- signed receipts
- replayable execution profiles
- measured runtime identity
- attested environments

---

## Suggested repository structure

Example only; adjust as implementation evolves.

```text
azulejos/
├── README.md
├── docs/
│   ├── vision.md
│   ├── architecture.md
│   ├── execution-model.md
│   └── trust-model.md
├── crates/ or packages/
│   ├── control-plane/
│   ├── runtime/
│   ├── graph/
│   ├── messaging/
│   ├── state-store/
│   ├── policy/
│   └── audit/
├── examples/
│   ├── hello-cell/
│   ├── ping-pong/
│   └── small-swarm/
└── tests/
```

If the implementation is monorepo-style, keep component boundaries visible even if they start simple.

---

## Milestones

### Milestone 0 — Skeleton
- repository structure
- basic docs
- minimal runtime scaffold
- ability to load one WASM module

### Milestone 1 — Single-cell execution
- register module
- create cell
- invoke cell with input
- return output
- basic limits and error handling

### Milestone 2 — Local state
- attach state to a cell
- load/update state through transitions
- track state revision

### Milestone 3 — Structured transitions
- standard transition input/output format
- transition logging
- execution IDs
- state/input/output digests where practical

### Milestone 4 — Graph model
- define cells as nodes
- define typed edges
- enforce simple interaction constraints

### Milestone 5 — Messaging
- basic topic/channel model
- publish/consume between graph-connected cells
- at-least-once or simple best-effort delivery
- route only where policy allows

### Milestone 6 — Swarm examples
- multi-cell example flows
- parent/child or graph-triggered execution
- trace graph for a small swarm

### Milestone 7 — Trust metadata
- module digests
- policy digests
- structured execution records
- early receipt format draft

### Milestone 8 — Tick / epoch mode ✓
- global epoch counter with atomic increment
- topological execution order (sources before sinks)
- per-cell tick payload; WASM modules can distinguish tick vs invocation
- serialized execution (423 Locked on concurrent tick)
- full pipeline: mailbox drain → execute → state commit → message routing → receipt

---

## Suggested implementation order

If using agents or multiple contributors, this order is likely practical:

1. runtime scaffold
2. module loader and executor
3. cell abstraction
4. state model
5. transition schema
6. graph model
7. messaging layer
8. audit records
9. trust metadata
10. tick-mode experiment

---

## Development principles

When working on Azulejos, prefer:

### Clarity over cleverness
Execution semantics matter more than abstraction tricks.

### Small primitives over broad frameworks
Build the smallest useful runtime first.

### Explicit over implicit
State, messaging, policy, and topology should be visible and inspectable.

### Governed interactions over convenience shortcuts
Avoid ambient access and hidden coupling.

### Evolvability toward trust
Even if attestation is not implemented yet, the architecture should leave space for it.

---

## Open questions

This repository exists partly to answer these:

- What is the minimal useful cell abstraction?
- Should transitions return full next state or patches?
- How much graph semantics should exist in v0?
- How simple can the messaging layer be?
- Is async execution sufficient for the first useful prototype?
- What evidence should every execution produce by default?
- Which trust metadata should be present from day one?

---

## Contributing guidance

Contributions should help validate the model.

Good contributions:
- make core semantics clearer
- simplify the runtime
- improve execution visibility
- add small examples that test key ideas
- document tradeoffs

Less useful early contributions:
- big framework integrations
- heavy optimization before semantics are stable
- complex distributed systems features
- production hardening before core model is proven

---

## Example project thesis

Azulejos is based on this thesis:

> As software becomes more autonomous, generated, and distributed across many small tools, we need a new runtime model: one where code runs as isolated cells inside a governed graph, evolves through explicit transitions, and can produce evidence of what ran, how it ran, and why.

---

## Near-term deliverable

A successful early version of Azulejos should be able to:

1. load a WASM module
2. create a cell around it
3. attach local state
4. execute a transition
5. send a message to another cell through an allowed graph edge
6. record the transition in a structured, inspectable way

If that works cleanly, the project has a solid foundation.

---

## License / notes

Licensed under either of [Apache License 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this work by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.

---
