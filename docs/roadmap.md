# Azulejos — Strategic Roadmap

**Scope:** As-built status and post-v0 architectural direction.

---

## 1. Summary

Azulejos is an experimental **deterministic cellular graph runtime** with content-addressed execution receipts (unsigned in v0, structured for future signing and attestation).

The v0 codebase validates the core runtime loop: isolated WASM cells under Wasmtime limits, SQLite-backed versioned state and Merkle-chained audit records, graph- and policy-governed messaging, canonical epoch ticks, snapshots and replay, policy simulation, failure injection, differential runs, invariants, a browser Visual Flight Recorder, terminal/3D visualizers, and a stdio MCP server.

---

## 2. As-Built Status vs Future Work

### Phase I — Visibility and Replay *(Implemented in v0)*

- **Snapshot system:** `POST /snapshots`, `GET /snapshots`, `GET /snapshots/:id`, `POST /snapshots/:id/restore`, `POST /snapshots/:id/fork` (in-memory in `azulejos` binary; SQLite-backed in durable `azulejos-mcp` sandboxes).
- **Deterministic replay:** `POST /replay` restores a snapshot and executes `1..=100` ticks without writing to the audit log.
- **Determinism enforcement:** upload- and runtime-time zero-host-import enforcement, Cranelift NaN canonicalization, `BTreeMap` state digests, and canonical Kahn topological ordering.
- **Visualizers & Flight Recorder:** `GET /recorder` (embedded HTML dashboard with epoch playback), `examples/viz-terminal` (ratatui TUI), and `examples/viz-3d` (3D browser viewer).
- **Remaining in Phase I:** durable SQLite snapshot/history/epoch wiring in the standalone `azulejos` binary (currently in-memory there, SQLite-backed in `azulejos-mcp`), and step-by-step replay by transition ID.

### Phase II — Execution Governance *(Implemented in v0)*

- **Policy rules & capabilities:** `PolicyRule` (`ChannelRateLimit`, `StateWriteGuard`, `ChannelAllow`, `ChannelDeny`), `ChannelCapability` (`can_send`/`can_receive`), and `StateKeyPermission` per-key overrides.
- **Dynamic policy updates & lifecycle admin:** `GET/PUT /cells/:id/policy`, `POST /cells/:id/suspend`, `restart`, `terminate`, and `POST /cells/:id/action` for supervisors.
- **Policy simulation:** `POST /simulate` dry-runs baseline vs variant `PolicySpec` for a cell without mutating state.
- **Remaining in Phase II:** multi-step stateful progression in `POST /simulate` (currently validates `1..=10` and runs 1 dry-run transition) and topology-aware policy predicates.

### Phase III — Simulation and Experimentation *(Implemented in v0)*

- **Failure injection:** `/scenarios` CRUD supporting `MessageDrop`, `CellFault`, `CellSuspend`, `MailboxFlood`, and `FuelReduction`.
- **Differential execution:** `POST /diff-run` compares isolated baseline vs variant branches from a snapshot (`1..=20` ticks) with scenario injection and per-cell policy overrides.
- **Invariant toolkit:** `/invariants` CRUD and `POST /invariants/:id/check` supporting `NoDroppedMessages`, `StateKeyEquals`, and `CellNotTerminated`.
- **Remaining in Phase III:** richer branch parity in `diff-run` (e.g. `MailboxFlood` and graph-route validation inside isolated branches) and additional invariant predicates.

### Phase IV — Trust, Reactive Execution & Distributed Semantics *(Planned / Research)*

Not implemented in v0:

1. **Cryptographic signing & attestation:** Ed25519 (or similar) signatures on modules, policies, and receipts (`Receipt` has a reserved signing extension point); measured runtime identity / TEE attestation.
2. **Reactive `cell-executor`:** replacing the `crates/cell-executor` stub with per-cell background `tokio` waker tasks for autonomous message-driven execution alongside tick mode.
3. **Observability metrics:** structured Prometheus/OpenTelemetry metrics (transition latency histograms, mailbox depth, drop counters).
4. **WIT / Component Model ABI:** typed guest/host interface replacing the conventional `memory`/`alloc`/`run` JSON ABI, plus a guest SDK crate.
5. **Multi-node federation & local tick domains:** long-term research requiring a distributed persistence and synchronization model beyond single-node SQLite.

---

## 3. Design Principles

All future work is evaluated against four principles:

1. **Determinism first** — identical initial state, topology, inputs, and WASM bytes must yield identical state digests.
2. **Observability as a primary capability** — every tick, transition, drop, and state diff must be inspectable.
3. **Bounded execution** — every queue, memory pool, table, buffer, and step count must have an explicit limit.
4. **Explicit governance** — no ambient host capabilities or implicit cross-cell access.
