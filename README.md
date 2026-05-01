# Azulejos

**Azulejos** is an experimental implementation of an **attested cellular graph runtime**.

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

### Initial execution mode
The first implementation should use **async/reactive execution**:

- a cell is triggered by a message or invocation
- it runs against current state
- it proposes a transition
- the runtime validates and commits the result

### Tick / epoch execution mode

Both execution modes are implemented:

**Async/reactive** — a cell is triggered by a message or direct invocation, runs against current state, and the runtime validates and commits the result.

**Tick/epoch** (`POST /tick`) — advances a global epoch counter and executes all Idle cells in topological order (sources before sinks). Each cell receives a `TickPayload { epoch }` so WASM modules can distinguish tick-triggered transitions from direct invocations. The tick is serialized (only one epoch executes at a time) and returns per-cell results including transition IDs and skip reasons.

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

TBD.

---
