# Azulejos — Architecture Whitepaper

**Status:** Draft v0.3 — all reviewer blockers and concerns resolved  
**Authors:** Azulejos core team

---

## 1. Introduction

### 1.1 Thesis

As software becomes more autonomous, generated, and distributed across many small tools, we need
a new runtime model: one where code runs as isolated cells inside a governed graph, evolves through
explicit transitions, and can produce evidence of what ran, how it ran, and why.

Azulejos is an experimental implementation of this model: a **deterministic cellular graph
runtime** with content-addressed receipts (unsigned in v0, designed for future signing and
attestation).

### 1.2 What Azulejos is not

Azulejos is not:
- A general-purpose WASM hosting platform
- A workflow orchestration engine
- A distributed systems framework
- A confidential computing or TEE solution

The v0 prototype exists to validate the core model. Production hardening, internet-scale
clustering, and full attestation are explicitly out of scope.

---

## 2. Core Concepts

Before the architecture, the vocabulary. Every term here has a precise meaning.

### 2.1 Module

A **Module** is a WebAssembly artifact that defines behaviour. It is addressed by its content
digest (SHA-256 of the WASM bytes). The same bytes always produce the same digest — this is the
foundation of the trust model.

```
ModuleId = SHA-256(wasm_bytes)
```

A module has no state. State belongs to the cell that runs the module.

### 2.2 Cell

A **Cell** is a deployed execution unit. It is the combination of:
- a Module (what it runs)
- local State (what it knows)
- a Policy (what it is allowed to do)
- an Identity (who it is)
- a Position in the graph (how it relates to others)

Cells are the primary unit of isolation. One cell's execution cannot directly read or write
another cell's state. All interaction passes through governed channels.

```
Cell {
    id:             CellId          // UUID assigned at creation
    module_id:      ModuleId        // content-addressed WASM reference
    state:          CellState       // local mutable document
    policy:         Policy          // execution constraints and permissions
    node_ref:       NodeRef         // position in the graph
    status:         CellStatus      // see state machine below
}
```

**Cell status state machine:**

```
                  create_cell()
                       │
                       ▼
                    [ Idle ] ◄──────────────────────────────┐
                       │                                     │
          message arrives / invoke called                    │
                       │                                     │
                       ▼                                  transition
                  [ Running ]                            completes ok
                       │                                     │
           ┌───────────┼──────────────┐                      │
           │           │              │                      │
    transition ok  transition     executor task          ────┘
     (commit ok)   fails/panics    panics (caught)
           │           │              │
           │           ▼              ▼
           │        [ Idle ]      [ Failed ]
           │      (error logged)  (audit records
           │                       failure; cell
           │                       unresponsive)
           │
    DependsOn supervisor terminates
           │
           ▼
      [ Suspended ]
           │
     supervisor restarts
           │
           ▼
        [ Idle ]

    terminate_cell() from any status → [ Terminated ]
    Terminated is a terminal state: no transitions, mailbox sender dropped, executor exits.
```

**Concurrency rule:** a cell processes **one transition at a time**. The Cell Executor does not
dequeue the next message until the current transition has committed and audit has been recorded.
Concurrent direct invocations while a cell is `Running` return `CellStatus::Running` error
immediately — the caller must retry.

### 2.3 State

A cell's **State** is a structured document — a key/value map with typed values. It is not opaque
bytes. Structured state enables patches, diffing, and content-addressed digests.

**Canonical serialization invariant:** all map types (`CellState.data`, `StateValue::Map`) use
`BTreeMap<String, …>` — not `HashMap`. This guarantees deterministic key iteration order, which
is required for reproducible SHA-256 digests. `HashMap` key order in Rust is non-deterministic
across process runs (HashDoS protection). Two logically identical states must always produce
the same digest; `HashMap` does not guarantee this.

```
CellState {
    cell_id:        CellId
    revision:       u64             // monotonically increasing
    data:           BTreeMap<String, StateValue>
    digest:         Digest          // SHA-256 of canonical JSON serialization (RFC 8785)
    updated_at:     Timestamp
    updated_by:     TransitionId
}
```

State values are typed:

```
StateValue =
    | Bool(bool)
    | Int(i64)
    | Float(f64)
    | Text(String)
    | List(Vec<StateValue>)
    | Map(BTreeMap<String, StateValue>)   // BTreeMap — not HashMap; required for canonical digests
```

### 2.4 Transition

A **Transition** is a single execution step. A cell does not run continuously. It is invoked,
it executes against its current state and the provided input, and it proposes a result.

The runtime validates and commits the result. The cell returns to idle.

```
TransitionInput {
    cell_id:                  CellId
    state_revision_expected:  u64             // revision loaded before execution;
                                              // used for optimistic concurrency at commit time
    message:                  Option<Message> // if triggered by messaging
    invocation:               Option<Payload> // if triggered by direct call
    context:                  ExecutionContext // trace_id, parent_id, timestamp, limits snapshot
}

TransitionResult {
    transition_id:  TransitionId
    cell_id:        CellId
    state_patch:    StatePatch              // proposed state change (never full state)
    emitted:        Vec<Message>           // outbound messages
    effects:        Vec<EffectIntent>      // declared side effects
    status:         TransitionStatus       // Ok | Failed | Panicked | LimitExceeded | Conflict
    logs:           Vec<LogEntry>
    duration_ns:    u64
}
```

**Optimistic concurrency protocol:**
1. State Store loads `(state, revision)` before execution; runtime captures revision as
   `state_revision_expected` in `TransitionInput`
2. WASM executes (the expected revision is not visible to WASM)
3. At commit: State Store verifies `stored_revision == state_revision_expected` before writing
4. On conflict (mismatch):
   - **Direct invocation path:** return `TransitionStatus::Conflict`; caller is responsible for
     retrying with a fresh load
   - **Message-triggered path:** the Cell Executor (§3.7) retries up to `MAX_TRANSITION_RETRIES`
     (default: 3) with a fresh state load per attempt; on exhaustion the message is dead-lettered
     and a `ConflictExhausted` event is recorded in the Audit layer

### 2.5 State Patch

Transitions return patches, not full state replacements. This preserves granularity for history,
diffing, and eventual receipt generation.

```
StatePatch {
    ops: Vec<PatchOp>
}

PatchOp =
    | Set      { key: String, value: StateValue }
    | Delete   { key: String }
    | Increment { key: String, delta: i64 }
    | Append   { key: String, value: StateValue }   // for list-type fields
```

The runtime applies the patch atomically and bumps the revision. Optimistic concurrency: a commit
is rejected if the expected revision does not match the stored revision.

### 2.6 Graph

A **Graph** is a typed topology describing which cells exist, what role they play, and how they
may interact.

#### Node roles

```
NodeRole =
    | Worker        // general computation cell
    | Supervisor    // manages lifecycle of other cells
    | Gateway       // external-facing, receives inbound events
    | Sensor        // read-only observer, emits data
    | Actuator      // write-only effector, receives commands
```

#### Edge types

```
EdgeKind =
    | MessageChannel {
          channels:   Vec<ChannelId>,
          direction:  Unidirectional | Bidirectional,
      }

    | DependsOn {
          lifecycle_coupled: bool,   // if true: if A stops, B is suspended
      }

    | Supervisory {
          can_inspect:   bool,
          can_restart:   bool,
          can_terminate: bool,
      }

    // DataFlow: reserved for post-v0. Synchronous output-piping semantics require
    // a separate execution path not defined in this version. Do not implement in v0.
    // | DataFlow { channel: ChannelId, schema: Option<SchemaId> }
```

**Default deny:** no edge means no interaction. An attempt to message a cell without a valid
`MessageChannel` edge is rejected at the messaging layer, before execution.

### 2.7 Message

A **Message** is a typed payload sent from one cell to another through a governed channel.

```
Message {
    id:                   MessageId
    channel_id:           ChannelId
    from:                 CellId
    to:                   CellId
    payload:              Bytes
    headers:              Map<String, String>
    trace_id:             TraceId
    parent_transition_id: Option<TransitionId>   // which transition emitted this
    timestamp:            Timestamp
}
```

Channels are named, optionally schema-bound conduits declared on graph edges:

```
Channel {
    id:       ChannelId
    name:     String
    schema:   Option<SchemaId>
    delivery: BestEffort | AtLeastOnce
}
```

### 2.8 Policy

A **Policy** is the set of execution constraints and permissions for a cell. It is attached at
cell creation and replaces ambient capabilities.

```
Policy {
    id:                 PolicyId
    memory_limit_bytes: u64
    time_limit_ms:      u64
    fuel_limit:         u64                     // WASM instruction budget
    mailbox_capacity:   usize                   // max messages in cell's inbox; default: 256
    allowed_channels:   Vec<ChannelId>
    state_permissions:  StatePermissions        // read | read_write | none
    allowed_effects:    Vec<EffectKind>
    digest:             Digest                  // for trust chain
}
```

Policy is content-addressed. The same policy document always has the same digest.

**Policy versioning:** policies themselves are immutable, content-addressed documents. Replacing a
cell's policy via `PUT /cells/:id/policy` creates a new `Policy` with a new `policy_digest` and
attaches it to future transitions. In-flight transitions execute under the policy snapshot taken
when the transition began, and historical receipts keep referencing the `policy_digest` active at
the time they ran.

### 2.9 Receipt

A **Receipt** is a structured record of a transition event. It is the building block of the trust
model.

```
Receipt {
    transition_id:        TransitionId
    cell_id:              CellId
    module_id:            ModuleId
    policy_digest:        Digest
    input_digest:         Digest
    state_before_digest:  Digest
    state_after_digest:   Digest
    output_digest:        Digest
    message_outcomes:     Vec<MessageOutcome>  // one entry per emitted message
    timestamp:            Timestamp
    // v0: unsigned
    // later: signed by runtime key
}

MessageOutcome {
    message_id: MessageId
    to:         CellId
    channel_id: ChannelId
    status:     Delivered | Dropped(reason: DropReason)
}

DropReason =
    | MailboxFull
    | RouteRejected     // graph or policy denied
    | CellTerminated    // target cell was not alive
```

**Audit completeness invariant:** the Receipt always reflects what actually happened, not what
was proposed. A transition that emitted 3 messages of which 1 was dropped will have 2
`Delivered` and 1 `Dropped` entries in `message_outcomes`. The `output_digest` covers the full
`TransitionResult.emitted` (what was proposed); `message_outcomes` records the delivery reality.
These are intentionally separate: the digest covers the cell's declared intent; the outcomes
cover the runtime's actual action.

Receipts are not generated speculatively. They are produced after a transition commits
successfully.

---

## 3. Architecture Layers

Azulejos is decomposed into six layers. Each layer has a defined responsibility and a defined
interface. Layers do not reach sideways into each other's internals.

```
┌─────────────────────────────────────────────────────┐
│                   Control Plane                      │
│    (HTTP API — registration, invocation, inspect)   │
└──────────┬──────────────────────────────────────────┘
           │
    ┌──────▼──────┐     ┌───────────┐     ┌──────────┐
    │   Runtime   │     │   Graph   │     │ Messaging│
    │  (WASM exec)│     │ (SQLite + │     │ (mailbox,│
    │             │     │  petgraph)│     │  routing)│
    └──────┬──────┘     └───────────┘     └──────────┘
           │                                    │
    ┌──────▼──────┐     ┌───────────┐     ┌────▼─────┐
    │ State Store │     │   Audit   │     │  Cell    │
    │  (SQLite)   │     │ (SQLite)  │     │ Executor │
    └─────────────┘     └───────────┘     │ (per-cell│
                                          │  tokio   │
                                          │  task)   │
                                          └──────────┘
```

### 3.1 Control Plane

**Responsibility:** the external-facing coordination layer.

Owns:
- Module registration
- Cell creation and lifecycle
- Graph edge definition
- Direct invocation of cells
- Runtime state inspection

HTTP API (thin `axum` layer):

```
POST   /modules                     register_module(wasm_bytes) -> ModuleId
GET    /modules/:id                 get_module(id)

POST   /cells                       create_cell(module_id, policy, initial_state) -> CellId
GET    /cells                       list_cells()
GET    /cells/:id                   get_cell(id)
DELETE /cells/:id                   terminate_cell(id)

POST   /cells/:id/invoke            invoke_cell(payload) -> TransitionResult
GET    /cells/:id/state             get_current_state()
GET    /cells/:id/state/history     get_state_history()

POST   /graph/edges                 define_edge(from, to, kind)
GET    /graph/edges                 list_edges()
DELETE /graph/edges/:id             remove_edge(id)
GET    /graph/cells/:id/neighbors   get_neighbors(cell_id)

POST   /messages                    publish_message(message)
GET    /cells/:id/mailbox           inspect_mailbox(cell_id)

GET    /transitions/:id             get_transition_record()
GET    /transitions/:id/receipt     get_receipt()
GET    /traces/:trace_id            get_full_trace()
```

The control plane is the only entry point for external callers. Internal layers do not expose
their own network interfaces.

### 3.2 Runtime / Worker

**Responsibility:** safe WASM execution.

Owns:
- Module loading and instantiation
- Fuel/memory/time limit enforcement from Policy
- Invoking the WASM function with `TransitionInput`
- Collecting `TransitionResult`
- Typed execution errors

**Engine:** `wasmtime`

Rationale: mature, production-grade, actively maintained, native fuel metering, good Rust
embedding story. `wasmer` considered but deprioritised for v0 due to surface area.

The runtime does not read or write cell state directly. State is loaded before invocation and
committed after — both operations belong to the State Store.

### 3.3 State Store

**Responsibility:** cell state persistence and revision tracking.

Owns:
- Loading current state by `CellId`
- Applying patches with optimistic concurrency
- State history (sequence of `(revision, patch, transition_id, digest)`)
- State digest generation (canonical JSON serialization → SHA-256)

**v0 backend:** SQLite (file-backed, no infrastructure dependency)

Schema (simplified):

```sql
CREATE TABLE cell_state (
    cell_id     TEXT NOT NULL,
    revision    INTEGER NOT NULL,
    data_json   TEXT NOT NULL,
    digest      TEXT NOT NULL,
    updated_at  TEXT NOT NULL,
    updated_by  TEXT NOT NULL,
    PRIMARY KEY (cell_id)
);

CREATE TABLE state_history (
    cell_id       TEXT NOT NULL,
    revision      INTEGER NOT NULL,
    patch_json    TEXT NOT NULL,
    transition_id TEXT NOT NULL,
    digest_before TEXT NOT NULL,
    digest_after  TEXT NOT NULL,
    created_at    TEXT NOT NULL,
    PRIMARY KEY (cell_id, revision)
);
```

### 3.4 Graph Layer

**Responsibility:** topology storage and interaction validation.

Owns:
- Node registration (cells as nodes with roles)
- Edge creation and removal
- Interaction validation (`can A send to B on channel C?`)
- Neighbour and reachability queries

**v0 backend:** SQLite (source of truth) + petgraph (in-memory index)

The graph is persisted to SQLite. On startup, the full graph is loaded from SQLite into a
`petgraph` directed graph for fast traversal. Writes go to SQLite first, then update the
in-memory index. This ensures the graph survives process restarts and stays consistent with
the durable cell state in the State Store.

```sql
CREATE TABLE graph_nodes (
    cell_id    TEXT PRIMARY KEY,
    role       TEXT NOT NULL,       -- serialized NodeRole
    created_at TEXT NOT NULL
);

CREATE TABLE graph_edges (
    id         TEXT PRIMARY KEY,
    from_cell  TEXT NOT NULL,
    to_cell    TEXT NOT NULL,
    kind_json  TEXT NOT NULL,       -- serialized EdgeKind
    created_at TEXT NOT NULL,
    FOREIGN KEY (from_cell) REFERENCES graph_nodes(cell_id),
    FOREIGN KEY (to_cell)   REFERENCES graph_nodes(cell_id)
);
```

The graph layer is the enforcement point for topology-based access control. Any interaction
request (message routing, supervisory action) must pass through graph validation before
proceeding.

Interface:

```rust
fn add_node(cell_id: CellId, role: NodeRole) -> Result<()>
fn add_edge(from: CellId, to: CellId, kind: EdgeKind) -> Result<EdgeId>
fn remove_edge(edge_id: EdgeId) -> Result<()>
fn validate_interaction(from: CellId, to: CellId, channel: ChannelId) -> Result<bool>
fn get_neighbors(cell_id: CellId) -> Result<Vec<EdgeRef>>
fn get_reachable(cell_id: CellId, depth: usize) -> Result<Vec<CellId>>
```

**Edge removal semantics:** edges are soft-deleted (marked inactive) rather than hard-deleted.
In-flight messages that arrived before removal are still valid; the Cell Executor re-validates
channel permission at dequeue time using the edge's active status at that moment. This eliminates
the TOCTOU window between message send and consume.

### 3.5 Messaging Layer

**Responsibility:** message delivery between cells.

Owns:
- Per-cell bounded mailbox (async channel, capacity from Policy)
- Message routing with graph + policy validation
- Delivery logging to Audit layer

Routing flow:

```
Cell A emits Message(to: B, channel: C)
  → 1. Graph: edge A→B with channel C exists? — deny if not
  → 2. Policy of A: channel C in allowed_channels? — deny if not
  → 3. Policy of B: channel C accepted? — deny if not
  → 4. Enqueue into B's bounded mailbox
  → 5. Audit: record delivery attempt + result
  → Runtime: on B's next wake, dequeue and trigger transition
```

**v0 delivery:** best-effort (`BestEffort` — drop if mailbox full, log the drop)

**Mailbox:**

```rust
struct Mailbox {
    cell_id:  CellId,
    inbox:    tokio::sync::mpsc::Receiver<Message>,
    capacity: usize,    // set from Policy; bounded; never unbounded
}
```

All mailboxes are bounded. There is no unbounded accumulation path. A full mailbox causes the
message to be dropped and a drop event to be logged to the Audit layer. This is a deliberate
semantic: cells must be designed to consume their inbox.

### 3.6 Audit / Trace Layer

**Responsibility:** structured execution record keeping.

Owns:
- Recording `TransitionResult` entries
- Linking parent/child trace contexts
- Generating `Receipt` structs
- Providing trace query by `trace_id`

**v0 backend:** SQLite (append-only; same database as State Store and Graph)

Every execution event is recorded. There is no opt-out. Receipts are generated on demand from
the recorded transition data. The audit log must be durable: an in-memory log loses all evidence
on restart, making the trust model non-functional.

### 3.7 Cell Executor

> **v0 implementation status:** `crates/cell-executor` is currently a stub. In v0, message draining
> and multi-cell execution run via `POST /tick` (§4.2) and direct `POST /cells/:id/invoke` (§4.1
> Path A). The per-cell reactive waker design below describes the intended autonomous mode.

**Responsibility:** the reactive waker — the mechanism that makes the system event-driven.

This is a dedicated component, not an implementation detail. It is what "async/reactive" means
concretely.

**Model:** one `tokio` task per cell, spawned at cell creation, cancelled at termination.

```rust
// Spawned once per cell. Owns the receive end of the cell's mailbox channel.
async fn cell_executor(cell_id: CellId, mut mailbox: Mailbox, runtime: Arc<Runtime>, ...) {
    loop {
        match mailbox.inbox.recv().await {
            Some(message) => {
                let result = execute_transition(cell_id, message, &runtime, ...).await;
                // handle retry on Conflict (up to MAX_TRANSITION_RETRIES)
                // log to audit; update cell status
            }
            None => break,  // sender dropped = cell terminated; exit cleanly
        }
    }
}
```

**Task lifecycle:**

| Event | Action |
|-------|--------|
| Cell created | Executor task spawned; cell status → `Idle` |
| Message received | Cell status → `Running`; transition executes |
| Transition completes | Cell status → `Idle`; result recorded in Audit |
| Runtime panics in task | Panic caught via `tokio::task::JoinHandle`; cell status → `Failed`; audit records failure |
| Cell terminated | Mailbox sender dropped; executor task exits the `recv` loop; task completes |

**Why one task per cell, not a central dispatcher:**
- Maps directly to the cell abstraction (one cell = one execution context)
- No contention between cells — each runs independently
- `tokio` tasks are lightweight (~few KB); thousands of cells is practical
- Task cancellation = cell termination; no external lifecycle management needed

**Concurrency invariant:** a cell processes messages **sequentially** — one transition at a time.
The executor does not begin a new transition until the previous one completes and commits. This
eliminates concurrent state mutation within a single cell.

---

## 4. Execution Flow

### 4.1 Direct invocation and planned reactive mode

Two entry paths are defined in the model. In v0, **Path A** (`POST /cells/:id/invoke`) and **Tick
mode** (§4.2, `POST /tick`) are implemented; **Path B** (autonomous wake-on-message via
`crates/cell-executor`) is stubbed.

**Path A — Direct invocation** (external caller via Control Plane HTTP):
```
External caller → POST /cells/:id/invoke
    │
    ▼
Control Plane: validate request, resolve CellId
    │
    ▼
Graph Layer: validate interaction (source → target, channel) [if applicable]
    │ reject if no valid edge
    ▼
State Store: load CellState(cell_id) → (state, revision)
             revision captured as state_revision_expected
    │
    ▼
Policy: snapshot limits for this execution
    │
    ▼
Runtime: load compiled Module from cache (keyed by ModuleId)
         instantiate with memory / fuel limits from Policy
         inject state + TransitionInput (incl. state_revision_expected) + context
         execute WASM
         collect raw output
    │ return TransitionResult (status: Ok | Failed | Panicked | LimitExceeded)
    ▼
State Store: apply StatePatch
             verify stored_revision == state_revision_expected
             commit new revision + digest
    │ on conflict → return TransitionStatus::Conflict to Control Plane → caller retries
    ▼
Messaging Layer: for each emitted message:
                 validate route (graph edge active + channel in both policies)
                 enqueue into target mailbox (or log MessageDropEvent to Audit)
    │
    ▼
Audit Layer: record TransitionResult + per-message delivery outcome
             generate Receipt
    │
    ▼
Control Plane: return TransitionResult to caller
```

**Path B — Message-triggered execution** (Cell Executor wakes on mailbox message):
```
Message enqueued into Cell B's mailbox
    │
    ▼
Cell Executor (tokio task for Cell B): awaits mailbox.recv()
    │ message received
    ▼
Cell Executor: re-validate channel permission (edge still active?)
    │ deny if edge removed since enqueue → dead-letter + Audit log
    ▼
[same execution core as Path A from "State Store: load..." onwards]
    │
    ▼
On Conflict: Cell Executor retries (up to MAX_TRANSITION_RETRIES=3, fresh state load each)
             On exhaustion: dead-letter message + log ConflictExhausted to Audit
```

### 4.2 Tick / epoch mode

Implemented. Available via `POST /tick`.

In tick mode:
- the global epoch counter is atomically incremented
- all Idle cells execute in topological order (sources before sinks)
- each cell receives a `TickPayload { epoch }` — WASM modules can check this field to distinguish tick-triggered transitions from direct invocations
- cells that are not Idle (Running, Suspended, Terminated) are skipped
- the tick is serialized: only one epoch executes at a time (`423 Locked` if concurrent)
- the full execution pipeline runs for each cell: mailbox drain → WASM execute → state commit → message routing → policy enforcement → receipt recording

The async/reactive model remains fully supported alongside tick mode. The key invariant —
cells do not share state, all interaction is explicit — holds in both models.

---

## 5. Technology Choices

| Concern | Choice | Rationale |
|---------|--------|-----------|
| Language | Rust | Ownership model maps to cell isolation; async/tokio for reactive execution; no GC pauses |
| WASM engine | `wasmtime` | Production-grade, native fuel metering, good embedding API; `Module` (compiled) cached by `ModuleId`, `Instance` created per transition |
| Async runtime | `tokio` | Standard for Rust async; `mpsc` channels for mailboxes; one task per cell executor |
| HTTP layer | `axum` | Minimal, composable, `tokio`-native |
| State persistence | SQLite via `rusqlite` | No infra dependency; file-backed; also used for Graph and Audit |
| Graph (durable) | SQLite (`graph_nodes`, `graph_edges` tables) | Consistent with state persistence; survives restart |
| Graph (query) | `petgraph` (in-memory index, rebuilt on startup from SQLite) | Fast traversal; petgraph is the cache, SQLite is the source of truth |
| Serialization | `serde` + `serde_json` | State values use `BTreeMap` throughout to ensure deterministic key order |
| Canonical digests | RFC 8785 (JSON Canonicalization Scheme) | Reproducible SHA-256 across processes and runs; required for trust model correctness |
| Digests | `sha2` crate | SHA-256 for all content addressing |
| Workspace | Cargo workspace | Enforces component boundaries; single `cargo build` |

---

## 6. Repository Structure

```
azulejos/
├── Cargo.toml                   # workspace root
├── README.md
├── docs/
│   ├── architecture.md          # this document
│   ├── execution-model.md
│   └── trust-model.md
├── crates/
│   ├── azulejos-core/           # shared types: all structs defined in §2
│   ├── control-plane/           # HTTP API (axum), coordinates all layers
│   ├── runtime/                 # wasmtime executor, compiled module cache, limit enforcement
│   ├── state-store/             # SQLite-backed state and history
│   ├── graph/                   # SQLite persistence + petgraph in-memory index
│   ├── messaging/               # mailbox, routing, delivery, drop logging
│   ├── cell-executor/           # per-cell tokio task, reactive waker, retry logic
│   ├── policy/                  # policy evaluation
│   └── audit/                   # SQLite-backed transition records and receipts
├── examples/
│   ├── hello-cell/              # single cell, direct invocation
│   ├── ping-pong/               # two cells, message exchange
│   └── small-swarm/             # multi-cell graph
└── tests/
    └── integration/
```

Dependency direction: `control-plane` depends on all other crates. No crate (except
`azulejos-core`) may depend on another application crate. `azulejos-core` has no internal
dependencies.

---

## 7. Trust Model

### 7.1 v0 trust expectations

The v0 implementation establishes the structural foundations of trust without requiring full
attestation infrastructure:

- **Module identity by digest** — `ModuleId = SHA-256(wasm_bytes)`; the same module always has
  the same identity
- **Policy identity by digest** — policies are content-addressed; a policy change is a new
  policy
- **Structured receipts** — every transition produces a receipt with digests of input, output,
  state before, state after
- **Clear separation** — code (module), state, and messaging are explicitly separated; no ambient
  access

### 7.2 Later trust layers

These are not in scope for v0 but the architecture must not preclude them:

- Signed modules (Ed25519 or similar on the WASM artifact)
- Signed policies
- Signed receipts (runtime signing key)
- Replayable execution profiles (deterministic re-execution from input + state snapshot)
- Measured runtime identity
- Attested environments (TEE)

The `Receipt` struct is deliberately designed with signing in mind. The `// v0: unsigned` comment
in the schema marks the extension point.

---

## 8. Milestone Plan

| Milestone | Description | Primary crates |
|-----------|-------------|----------------|
| M0 | Repository skeleton, workspace compiles, basic docs | all (scaffold) |
| M1 | Single-cell execution: register module, create cell, invoke, return output | runtime, control-plane, core |
| M2 | Local state: load/update state, track revision | state-store, core |
| M3 | Structured transitions: standard format, transition IDs, digests, audit records | core, audit |
| M4 | Graph model: nodes with roles, typed edges, interaction validation | graph, control-plane |
| M5 | Messaging: channels, mailboxes, graph-validated routing | messaging, graph, policy |
| M6 | Swarm examples: multi-cell flows, trace graphs | examples/, all crates exercised | ✓ |
| M7 | Trust metadata: module digests, policy digests, receipt format | audit, policy, core |
| M8 | Tick mode: epoch execution, topological ordering, serialized tick, per-cell receipts | runtime, control-plane, core | ✓ |

---

## 9. Open Questions

These questions are known open issues in the design. They are recorded here, not buried.

| # | Question | Current assumption |
|---|----------|--------------------|
| Q1 | What is the minimal useful cell abstraction? | Defined above in §2.2; revisit after M1 |
| Q2 | Should `StateValue::Map` be allowed to nest arbitrarily? | No — max nesting depth constant (default: 16) enforced at patch application; relaxable later |
| Q3 | What should happen to emitted messages if state commit fails? | Drop and log; no partial delivery |
| Q4 | Should mailbox capacity be set per-cell or per-channel? | Per-cell via `Policy.mailbox_capacity` (default: 256); per-channel later |
| Q5 | `DataFlow` edge — in v0? | No. Reserved; synchronous execution path not defined. Post-M5 work. |
| Q6 | How are WASM modules stored? | Filesystem, keyed by `ModuleId` digest |
| Q7 | What happens to a cell's mailbox when it is terminated? | Sender dropped; Cell Executor exits recv loop; undelivered messages logged to Audit with `CellTerminated` drop reason |
| Q8 | Conflict retry semantics? | Up to 3 retries on message-triggered path (fresh state load each); `Conflict` status returned on direct-invocation path |
| Q9 | `DependsOn` — who manages B's suspension when A stops? | Cell Executor detects supervisor A terminating (via `JoinHandle`); transitions B to `Suspended`; defined in §3.7 task lifecycle |

---

## 10. Design Principles

1. **Clarity over cleverness** — execution semantics matter more than abstraction tricks
2. **Small primitives over broad frameworks** — build the smallest useful runtime first
3. **Explicit over implicit** — state, messaging, policy, and topology are visible types
4. **Governed interactions** — no ambient access; graph and policy gate all messaging
5. **Evolvability toward trust** — receipts and digests from day one; signing later
6. **No silent failures** — every error is a typed value; every drop is a logged event
7. **Bounded everything** — every queue, channel, and buffer has a size limit or an explicit
   reason to be unbounded (there are currently no such reasons)
