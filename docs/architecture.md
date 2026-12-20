# Azulejos — Architecture Specification (As-Built v0.1)

---

## 1. Overview

Azulejos is an experimental **deterministic cellular graph runtime** written in Rust. Small WebAssembly modules execute as isolated **cells**, cells are connected in a typed **graph**, and behavior emerges through explicit **state transitions**, **graph- and policy-gated messaging**, **tick epochs**, and **content-addressed receipts** (unsigned in v0, structured for future signing).

### What Azulejos v0 is not

- Not a hardened multi-tenant production platform
- Not a TEE / remote-attestation runtime
- Not a distributed / multi-node federated cluster
- Not a general-purpose workflow engine

---

## 2. Core Domain Types (`crates/azulejos-core`)

### 2.1 Module

A **Module** is raw WebAssembly bytecode addressed by SHA-256:

```text
ModuleId = hex(SHA-256(wasm_bytes))
```

Modules are stateless and immutable. Both upload (`POST /modules`) and execution (`WasmtimeEngine`) reject any module importing host functions (including WASI).

### 2.2 Cell (`crates/azulejos-core/src/cell.rs`)

```rust
pub struct Cell {
    pub id: CellId,          // UUID v4
    pub module_id: ModuleId, // SHA-256 hex
    pub policy: Policy,      // content-addressed execution constraints
    pub role: NodeRole,      // Worker | Supervisor | Gateway | Sensor | Actuator
    pub status: CellStatus,  // Idle | Running | Suspended | Failed | Terminated
}
```

Cell state is stored separately in `StateStore` (keyed by `CellId`).

**Status transitions:**
- `POST /cells` creates a cell in `Idle`.
- `POST /cells/:id/invoke` and `POST /tick` atomically claim `Idle → Running` (`try_claim_running`) and return the cell to `Idle` once execution and commit finish.
- `POST /cells/:id/suspend`, `DependsOn { lifecycle_coupled: true }` failure propagation, or `CellSuspend` scenarios transition a non-`Terminated` cell to `Suspended`.
- `POST /cells/:id/restart` or `POST /cells/:id/action` (`restart`) transitions a non-`Terminated`, non-`Running` cell back to `Idle`.
- `POST /cells/:id/terminate` or supervisor `terminate` transitions to `Terminated` (irreversible).

### 2.3 State (`crates/azulejos-core/src/state.rs`)

```rust
pub enum StateValue {
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(String),
    List(Vec<StateValue>),
    Map(BTreeMap<String, StateValue>),
}

pub struct CellState {
    pub cell_id: CellId,
    pub revision: u64,
    pub data: BTreeMap<String, StateValue>,
    pub digest: ContentDigest, // SHA-256 of compact sorted JSON
    pub updated_at: DateTime<Utc>,
    pub updated_by: TransitionId,
}
```

All state maps use `BTreeMap` (never `HashMap`) so `serde_json` produces canonical sorted JSON and deterministic SHA-256 digests. `StatePatch` holds `ops: Vec<PatchOp>` (`Set`, `Delete`, `Increment` with `checked_add`, `Append`).

### 2.4 Transition (`crates/azulejos-core/src/transition.rs`)

```rust
pub struct TransitionInput {
    pub cell_id: CellId,
    pub state_revision_expected: u64,
    pub state: CellState,
    pub policy: Policy,
    pub messages: Vec<Message>,
    pub invocation: Option<InvocationPayload>,
    pub tick: Option<TickPayload>,
    pub context: ExecutionContext,
}

pub struct TransitionResult {
    pub transition_id: TransitionId,
    pub cell_id: CellId,
    pub module_id: ModuleId,
    pub trace_id: TraceId,
    pub state_patch: StatePatch,
    pub emitted: Vec<Message>,
    pub status: TransitionStatus, // Ok | Failed { reason } | Panicked { trap } | LimitExceeded { limit } | Conflict { expected, actual }
    pub logs: Vec<LogEntry>,
    pub duration_ns: u64,
    pub state_before_digest: ContentDigest,
    pub state_after_digest: ContentDigest,
}
```

### 2.5 Graph (`crates/azulejos-core/src/graph.rs`)

- **Node roles:** `Worker`, `Supervisor`, `Gateway`, `Sensor`, `Actuator`.
- **Edge kinds (`EdgeKind`):**
  - `MessageChannel { channels: Vec<ChannelId>, direction: Unidirectional | Bidirectional }`
  - `DependsOn { lifecycle_coupled: bool }` (`to` depends on `from`)
  - `Supervisory { can_inspect: bool, can_restart: bool, can_terminate: bool }`
  - *(Reserved post-v0: `DataFlow` — not implemented)*
- Edges are soft-deleted (`active: false`). Default deny: no active `MessageChannel` edge means no message delivery.

### 2.6 Message (`crates/azulejos-core/src/message.rs`)

```rust
pub struct Message {
    pub id: MessageId,
    pub channel_id: ChannelId,
    pub from: CellId,
    pub to: CellId,
    pub payload: Vec<u8>,
    pub headers: BTreeMap<String, String>,
    pub trace_id: TraceId,
    pub parent_transition_id: Option<TransitionId>,
    pub timestamp: DateTime<Utc>,
}
```

`DropReason`: `MailboxFull`, `RouteRejected`, `CellTerminated`, `PolicyDenied`.

### 2.7 Policy (`crates/azulejos-core/src/policy.rs`)

`Policy` wraps `PolicySpec` plus content-addressed `id: PolicyId` and `digest: ContentDigest` (`SHA-256(JSON(PolicySpec))`).

Fields in `PolicySpec`:
- `memory_limit_bytes: u64`, `time_limit_ms: u64`, `fuel_limit: u64`, `mailbox_capacity: usize`
- `allowed_channels: Vec<ChannelId>` (empty = permissive default; non-empty = allowlist)
- `state_permissions: StatePermissions` (`None` | `Read` | `ReadWrite`)
- `allowed_effects: Vec<EffectKind>` (`Log` | `Metric` | `ExternalHttp`)
- `rules: Vec<PolicyRule>` (`ChannelRateLimit`, `StateWriteGuard`, `ChannelAllow`, `ChannelDeny`)
- `channel_capabilities: Vec<ChannelCapability>` (`channel_id`, `can_send`, `can_receive`)
- `state_key_permissions: Vec<StateKeyPermission>` (`key`, `permission`)

The control plane canonically recomputes `Policy::new(spec)` on both `POST /cells` and `PUT /cells/:id/policy`.

### 2.8 Receipt (`crates/azulejos-core/src/receipt.rs`)

```rust
pub struct Receipt {
    pub transition_id: TransitionId,
    pub cell_id: CellId,
    pub module_id: ModuleId,
    pub policy_digest: ContentDigest,
    pub input_digest: ContentDigest,
    pub state_before_digest: ContentDigest,
    pub state_after_digest: ContentDigest,
    pub output_digest: ContentDigest,
    pub status: TransitionStatus,
    pub message_outcomes: Vec<MessageOutcome>,
    pub timestamp: DateTime<Utc>,
    // v0: unsigned (future signing extension point)
}
```

`output_digest` covers the cell's declared `TransitionResult.emitted`; `message_outcomes` records actual runtime delivery (`Delivered` vs `Dropped(reason)`).

---

## 3. Architecture Layers & Crates

Dependency invariant: `control-plane` coordinates all domain crates; `azulejos-mcp` embeds `control-plane`; `azulejos-core` has zero internal crate dependencies; peer domain crates do not depend on each other.

```text
┌───────────────────────────────────────────────────────────────────┐
│                     control-plane (Axum HTTP)                     │
│       routes, bearer auth, tick/snapshot/sim/diff-run/UI          │
└───┬───────────┬──────────┬───────────┬──────────┬───────────┬─────┘
    │           │          │           │          │           │
    ▼           ▼          ▼           ▼          ▼           ▼
 runtime   state-store   graph     messaging    policy      audit
(Wasmtime)  (SQLite)   (SQLite+   (in-process  (rules &   (SQLite
                       petgraph)   VecDeque)    caps)      Merkle)
```

### 3.1 `control-plane` (`crates/control-plane`)

Exposes the complete HTTP API documented in [api-reference.md](./api-reference.md) plus the embedded Visual Flight Recorder at `GET /recorder`.

Standalone binary (`azulejos`):
- Opens SQLite at `AZULEJOS_DB` (default `azulejos.db`) with `journal_mode=WAL`, `synchronous=NORMAL`, `foreign_keys=ON`, and `busy_timeout=5s`.
- Logs a warning if `AZULEJOS_ADDR` binds a non-loopback IP over plaintext HTTP.
- Requires non-empty `AZULEJOS_AUTH_TOKEN` for all `POST`/`PUT`/`DELETE` routes (constant-time SHA-256 bearer comparison). Adds `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, and `Referrer-Policy: no-referrer` response headers.
- Persists modules (`wasm_modules`), cells (`cells`), state (`state_kv`, `state_revisions`), graph (`graph_nodes`, `graph_edges`), and audit/receipts (`audit_records`, `receipts`) in SQLite.
- Uses in-memory stores for snapshots, tick history, scenarios, invariants, and mailboxes (SQLite implementations `SqliteSnapshotStore`, `SqliteTickEpochHistory`, `SqliteScenarioStore`, `SqliteInvariantStore` also exist in `control-plane` and are wired in `azulejos-mcp` durable sandboxes).

#### Persistence matrix

| Component | `azulejos` server (`control-plane`) | `azulejos-mcp` durable (`AZULEJOS_MCP_SANDBOX_DATA`) | `azulejos-mcp` ephemeral (default) |
|---|---|---|---|
| Modules (`wasm_modules`) | SQLite (`AZULEJOS_DB`) | SQLite (`{uuid}.db`) | In-memory SQLite (`:memory:`) |
| Cells (`cells`) | SQLite (`AZULEJOS_DB`) | SQLite (`{uuid}.db`) | In-memory SQLite (`:memory:`) |
| State & revisions (`state_kv`, `state_revisions`) | SQLite (`AZULEJOS_DB`) | SQLite (`{uuid}.db`) | In-memory SQLite (`:memory:`) |
| Graph (`graph_nodes`, `graph_edges`) | SQLite (`AZULEJOS_DB`) | SQLite (`{uuid}.db`) | In-memory SQLite (`:memory:`) |
| Audit & receipts (`audit_records`, `receipts`) | SQLite (`AZULEJOS_DB`) | SQLite (`{uuid}.db`) | In-memory SQLite (`:memory:`) |
| Snapshots (`runtime_snapshots`) | In-memory (lost on restart) | SQLite (`{uuid}.db`) | In-memory SQLite (`:memory:`) |
| Tick history (`tick_epoch_history`) | In-memory (lost on restart) | SQLite (`{uuid}.db`) | In-memory SQLite (`:memory:`) |
| Failure scenarios (`failure_scenarios`) | In-memory (lost on restart) | SQLite (`{uuid}.db`) | In-memory SQLite (`:memory:`) |
| Invariants (`invariants`) | In-memory (lost on restart) | SQLite (`{uuid}.db`) | In-memory SQLite (`:memory:`) |
| Mailboxes (`InProcessMessaging`) | In-memory (lost on restart) | In-memory (captured in snapshots) | In-memory |
| Global `epoch` counter | Starts at `0` on restart | Recovered (`MAX(epoch)` from history/snapshots) | Starts at `0` |

### 3.2 `runtime` (`crates/runtime`)

- **Wasmtime engine (`WasmtimeEngine`):** compiles and caches `wasmtime::Module` by `ModuleId` (`Mutex<HashMap>`, bounded to `256` entries; determinism check runs before caching), instantiates a fresh `Instance` per transition, and enforces the shared deterministic config: `consume_fuel(true)`, `epoch_interruption(true)`, `cranelift_nan_canonicalization(true)`, `wasm_threads(false)`, `wasm_relaxed_simd(false)`, and `wasm_multi_memory(false)`.
- **Limits:** enforces `fuel_limit`, `time_limit_ms` (via deadline-based 10 ms background epoch ticker whose guard lives inside the blocking task + outer `tokio::time::timeout`), `memory_limit_bytes` (via `ResourceLimiter` tracking allocated bytes and rolling back on `memory_grow_failed`), `instances=1`, `memories=1`, `tables=4`, cumulative table cap (`10_000` elements), null `alloc` rejection, `WasmOutput` byte cap (`1 MiB`), and item caps (`ops<=1024`, `logs<=256`, `messages<=256`).
- **Determinism (`determinism.rs`):** shares `deterministic_wasmtime_config()` with `WasmtimeEngine` and rejects WASI and all other host imports at upload time and before instantiation.
- **Module stores:** `SqliteModuleStore` (`wasm_modules` table) and `InMemoryModuleStore` (both verify `SHA-256(bytes) == module_id`).

### 3.3 `state-store` (`crates/state-store`)

SQLite schema (`crates/state-store/src/schema.rs`):
- `cells(id TEXT PRIMARY KEY, module_id TEXT, policy_json TEXT, role TEXT, status TEXT)`
- `state_kv(cell_id TEXT, key TEXT, value_json TEXT, PRIMARY KEY (cell_id, key))`
- `state_revisions(cell_id TEXT, revision INTEGER, transition_id TEXT, patch_json TEXT, digest_before TEXT, digest_after TEXT, committed_at TEXT, PRIMARY KEY (cell_id, revision))`

Optimistic concurrency and `try_claim_running` / `restore_all` run inside `BEGIN IMMEDIATE` transactions. `InMemoryStateStore` and `InMemoryCellRegistry` are provided for isolated tests and `diff-run` branches.

### 3.4 `graph` (`crates/graph`)

SQLite schema (`crates/graph/src/schema.rs`):
- `graph_nodes(cell_id TEXT PRIMARY KEY, role TEXT NOT NULL)`
- `graph_edges(id TEXT PRIMARY KEY, from_cell TEXT, to_cell TEXT, kind_json TEXT, active INTEGER DEFAULT 1)`

`SqlitePetgraphStore` mirrors active nodes/edges into an in-memory `StableDiGraph` under the same `conn` mutex used for SQLite commits (`BEGIN IMMEDIATE`), preventing split-lock desync. `topological_order` runs canonical Kahn's algorithm ordered by `CellId` UUID (`BTreeSet`), returning `AzulejosError::GraphCycle` on cyclic graphs.

### 3.5 `messaging` (`crates/messaging`)

`InProcessMessaging` stores per-cell queues in `RwLock<HashMap<CellId, VecDeque<Message>>>`, removes empty queues on drain, exposes atomic `publish_bounded(msg, capacity)`, and dumps/restores snapshots as canonical `BTreeMap<CellId, Vec<Message>>`. Route validation, role checks, and channel policy checks are performed by the control-plane handlers before enqueuing.

### 3.6 `policy` (`crates/policy`)

`DefaultPolicyEngine` evaluates:
- `check_channel_send` / `check_channel_receive` (`ChannelDeny` > `channel_capabilities` (deny wins across duplicates) > `ChannelAllow` > `allowed_channels` with empty = permissive)
- `check_rules` (`ChannelRateLimit` and `StateWriteGuard`)
- `check_state_patch` (enforces `state_key_permissions`, `state_permissions`, and post-patch `StateWriteGuard` including non-`Int` rejection)

### 3.7 `audit` (`crates/audit`)

SQLite schema (`crates/audit/src/schema.rs`):
- `audit_records(id, cell_id, transition_id [UNIQUE index], trace_id, event_type, payload_json, prev_record_digest, receipt_digest, created_at)`
- `receipts(transition_id, cell_id, module_id, policy_digest, input_digest, output_digest, state_before_digest, state_after_digest, status, message_outcomes_json, timestamp)`

`SqliteAuditLog::record_transition` validates matching IDs, is idempotent on `transition_id`, writes both tables atomically inside a `BEGIN IMMEDIATE` transaction, stores `receipt_digest = SHA-256(JSON(receipt))`, and links each cell's `prev_record_digest` to the previous row in insertion order (`ORDER BY rowid DESC LIMIT 1`).

### 3.8 `cell-executor` (`crates/cell-executor`)

Currently a compile-time stub (`CellExecutorHandle`, `spawn`). Autonomous per-cell background waker tasks are not wired in v0; execution is driven explicitly by `POST /cells/:id/invoke` and `POST /tick`.

### 3.9 `azulejos-mcp` (`crates/azulejos-mcp`)

Stdio JSON-RPC MCP server (`protocolVersion: "2024-11-05"`) exposing 18 tools over isolated in-process `control-plane` routers (ephemeral `:memory:` SQLite by default, or durable per-session WAL SQLite files under `AZULEJOS_MCP_SANDBOX_DATA` with exclusive `flock` locking and persisted epoch recovery).

---

## 4. Execution Flows

### 4.1 Direct invocation (`POST /cells/:id/invoke`)

1. Validate UUID and decode optional base64 payload; compute `input_digest = SHA-256(payload_bytes)`.
2. Atomically claim cell `Idle → Running`.
3. Load cell, current `CellState` (`expected_revision`), and WASM bytes; execute in `WasmtimeEngine`.
4. If `status == Ok`, check `state_permissions`, `state_key_permissions`, and `StateWriteGuard`. If permitted, commit patch to `StateStore` and compute `state_after_digest`.
5. Reset cell status to `Idle`.
6. Build unsigned `Receipt` and persist to `AuditLog`.

### 4.2 Tick / epoch mode (`POST /tick`)

```mermaid
flowchart TD
    Lock["Try acquire tick_lock (423 if busy)"] --> Topo["Kahn topological_order (409 on cycle)"]
    Topo --> Epoch["Increment global epoch + snapshot scenarios"]
    Epoch --> Flood["Apply MailboxFlood scenarios (max 10,000, bounded)"]
    Flood --> Loop["For each cell: CellSuspend -> try_claim_running -> CellFault"]
    Loop --> Wasm["Drain mailbox + FuelReduction + Wasmtime execute"]
    Wasm --> Commit["Enforce state_permissions / post-patch StateWriteGuard + commit"]
    Commit --> Route["Route emitted messages (roles, edge, policy, rate limit, MessageDrop, bounded)"]
    Route --> Audit["DependsOn suspension + record Receipt & Merkle AuditRecord"]
    Audit --> Hist["Append TickEpochRecord to tick_history"]
```

1. Acquire `tick_lock` non-blockingly (`423 Locked` if held).
2. Compute canonical topological order via `graph.topological_order()` (`409 Conflict` on cycle before incrementing epoch; fallback list sorted by `CellId`).
3. Increment global `epoch` and snapshot active failure scenarios (sorted by `(created_epoch, id)`).
4. Apply one-shot `MailboxFlood` scenarios (bounded to `10_000` messages and recipient `mailbox_capacity`, skipping `Sensor` and `Terminated` cells).
5. For each cell:
   - Apply `CellSuspend` scenario (skipping `Terminated` cells).
   - Claim `Idle → Running` (non-`Idle` cells are skipped).
   - Apply `CellFault` scenario if active (triggers `DependsOn` suspension).
   - Drain mailbox (`consume_all`), apply `FuelReduction` factor if active, execute WASM with `TickPayload { epoch }`.
   - Enforce state write policy + post-patch `StateWriteGuard`, commit patch on `Ok`, release `Running → Idle` without overwriting concurrent `Terminated`/`Suspended`.
   - Route emitted messages (enforcing roles, `Terminated` recipient check, graph edge, sender+receiver policies, `ChannelRateLimit`, `MessageDrop` scenarios, and atomic `publish_bounded`), recording `MessageOutcome` per message.
   - Propagate `DependsOn { lifecycle_coupled: true }` suspension on failure (never suspending `Terminated` cells).
   - Persist unsigned `Receipt` (with deterministic `canonical_emitted_digest`) and `AuditRecord` (with `receipt_digest`; skipped when called from `POST /replay` with `record_audit = false`).
6. Append `TickEpochRecord` to `tick_history`.

---

## 5. Trust Model

### Implemented in v0

- Content-addressed modules (`SHA-256(wasm_bytes)`) with zero host imports and NaN canonicalization.
- Server-recomputed content-addressed policy digests (`SHA-256(JSON(PolicySpec))`).
- Structured, externally verifiable unsigned receipts (`Receipt`) and per-cell Merkle-chained audit records (`prev_record_digest`).
- Constant-time bearer authentication on mutation endpoints in the `azulejos` server.

### Planned post-v0

- Cryptographic signing (e.g., Ed25519) of modules, policies, and receipts.
- Measured runtime identity and remote attestation / TEE environments.

---

## 6. Repository Structure

```text
azelejo/
├── Cargo.toml
├── rust-toolchain.toml
├── crates/
│   ├── azulejos-core/
│   ├── control-plane/
│   ├── runtime/
│   ├── state-store/
│   ├── graph/
│   ├── messaging/
│   ├── cell-executor/
│   ├── policy/
│   ├── audit/
│   └── azulejos-mcp/
├── cell-modules/
│   ├── counter.wat
│   └── counter-rs/
├── examples/
│   ├── hello-cell/
│   ├── ping-pong/
│   ├── small-swarm/
│   ├── standalone-cell/
│   ├── epoch-grid/
│   ├── viz-terminal/
│   └── viz-3d/
├── tests/integration/
├── docs/
└── scripts/ci.sh
```

---

## 7. Implementation Milestones (As Built)

| Milestone | Scope | Integration coverage |
|---|---|---|
| M0–M1 | Workspace, WASM execution, single-cell invoke, WASI upload guard | `m1.rs` |
| M2 | SQLite-backed state store, revision tracking, state history | `m2.rs` |
| M3 | Structured transitions, digests, audit records | `m3.rs` |
| M4 | Graph topology (SQLite + petgraph), typed edges, route checks | `m4.rs` |
| M5 | In-process mailboxes, governed messaging | `m5.rs` |
| M6 | Multi-cell swarm examples (`hello-cell`, `ping-pong`, `small-swarm`, `epoch-grid`, `standalone-cell`) | `examples/` |
| M7 | Content-addressed receipts, Merkle-chained audit log | `m7.rs` |
| M8 | Tick / epoch execution, canonical topological order, tick lock | `m8.rs` |
| M9–M10 | Snapshots (`take`, `list`, `get`, `restore`, `fork`) and deterministic `POST /replay` | `m9.rs`, `m10.rs` |
| M11–M12 | Channel capabilities, `PolicyRule`s, lifecycle endpoints, `GET/PUT /cells/:id/policy`, `POST /simulate` | `m11.rs`, `m12.rs` |
| M13–M14 | Failure scenarios (`/scenarios`), tick history (`/tick-history`), `POST /diff-run`, `/invariants` | `m13.rs`, `m14.rs` |
| M15–M16 | Mutation bearer auth, sandbox/SQLite/policy/MCP hardening | `m15.rs`, `m16_hardening.rs` |
