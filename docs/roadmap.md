# Azulejos — Strategic Roadmap

**Status:** Draft v0.1
**Scope:** Post-v0 architectural direction and development priorities
**Audience:** Runtime developers, distributed systems researchers, infrastructure engineers

---

## 1. Executive Summary

Azulejos is an **attested cellular graph runtime** designed to explore governed, deterministic, and auditable distributed execution.

With the successful implementation of structured cell transitions, governed messaging, persistent state and receipts, and deterministic **tick execution mode**, Azulejos has crossed a major architectural threshold: it is no longer only an execution runtime, but the foundation of a **deterministic computational fabric**.

This document proposes a multi-phase roadmap to evolve Azulejos from:

> experimental runtime → simulation-capable execution platform → verifiable distributed system model.

The goal is not to maximize features, but to maximize **conceptual clarity and architectural leverage**.

---

## 2. Current State Assessment

### 2.1 Core Runtime Model

- WASM-based isolated cells with explicit state transitions
- Patch-based state mutation with revision tracking
- Content-addressed modules and policies
- Sequential per-cell execution with fuel and time limits

### 2.2 Governed Interaction Model

- Graph-defined topology with typed edges
- Policy-gated communication and bounded mailboxes
- Channel-based messaging validated against graph routes

### 2.3 Audit and Receipt Model

- Transition-level logging with state-before/state-after digests
- Message delivery outcomes and trace linkage
- Execution provenance as a first-class output

### 2.4 Tick Execution Mode

- Global epoch counter with atomic increment
- Topological execution order (sources before sinks)
- Mailbox draining per tick; tick-aware WASM payloads
- Serialized tick locking (one epoch at a time)
- Full pipeline: execute → state commit → message routing → receipt

### 2.5 Visualization (early)

Two example-level visualization tools exist:

- `examples/viz-terminal` — TUI graph explorer using `ratatui`
- `examples/viz-3d` — 3D topology viewer

These are starting points, not production-quality tools. Phase I builds on them.

---

## 3. Strategic Vision

Azulejos should evolve toward:

> **A deterministic, policy-governed execution fabric capable of replayable distributed computation.**

Its identity is defined by four properties:

- **Determinism** — identical inputs produce identical outputs and receipts
- **Governance** — all interaction is declared, validated, and auditable
- **Traceability** — execution history is inspectable and replayable
- **Boundedness** — all resources (queues, memory, time, mailboxes) are bounded

These properties distinguish Azulejos from generic WASM hosts, workflow engines, and container runtimes.

---

## 4. Design Principles

All future development should be evaluated against these principles.

### 4.1 Determinism First

Given identical initial state, graph topology, input messages, and module bytes, the system must produce identical outputs and receipts.

**Important caveat:** Determinism is not guaranteed automatically. WASM modules must not rely on wall-clock time, randomness, or non-deterministic host calls. Future work should define and enforce a determinism contract for modules — likely a restricted host function interface and a canonical execution ABI.

### 4.2 Observability as a Primary Capability

Every tick, transition, and message should be inspectable, visualizable, and replayable. Systems that cannot be observed cannot be reasoned about.

### 4.3 Bounded Execution

All components must remain bounded: queues, memory, execution time, mailbox size. Boundedness is essential for safety and reproducibility.

### 4.4 Explicit Governance

No implicit communication. All interaction must be declared, validated, and auditable.

---

## 5. Roadmap Phases

The roadmap is organized into four phases. Each phase builds structural capability rather than feature surface.

---

## Phase I — Visibility and Replay

**Priority:** Critical
**Objective:** Make execution observable and reproducible.
**Done when:** A full epoch sequence can be recorded and replayed step-by-step from a snapshot with identical results.

### 5.1 Snapshot System

Introduce snapshot, restore, and fork operations at the epoch boundary:

```
snapshot(epoch) → SnapshotId
restore(SnapshotId) → runtime state
fork(SnapshotId)   → new isolated runtime from that state
```

This is a prerequisite for replay and simulation. Snapshots should capture: all cell states, graph topology, mailbox contents, and epoch counter.

### 5.2 Deterministic Replay Engine

Build on the snapshot system to support:

- replay by epoch range
- replay by transition ID
- step-by-step execution with pause/inspect

Replay requires that the module determinism contract (§4.1) is respected. Document what WASM modules must and must not do to be replayable.

### 5.3 Tick Timeline Viewer

Extend the existing `viz-terminal` and `viz-3d` examples into a proper tick timeline view:

- ordered execution sequence per epoch
- message propagation across cells
- state mutation diffs per transition
- epoch-by-epoch navigation

Build on the existing TUI infrastructure in `examples/viz-terminal` rather than starting from scratch.

### 5.4 Visual Graph Runtime Explorer

Evolve the existing visualization examples into a runtime-connected graph explorer:

- live cell status and roles
- active/inactive edges
- mailbox depths
- execution order overlay per tick

---

## Phase II — Execution Governance

**Priority:** High
**Objective:** Expand policy and control semantics.
**Done when:** Policies can express conditional rules and can be tested in simulation without running production cells.

### 6.1 Policy Evaluation Engine

Move from static policy fields to programmable policy evaluation. Future policies should be able to express:

- conditional permissions (e.g., allow write only if revision < N)
- rate limits per channel
- topology-aware constraints

### 6.2 Capability-Based Security Model

Replace broad state and messaging permissions with scoped capabilities:

- per-channel messaging rights
- read vs. read-write vs. none state access
- lifecycle control (suspend, restart, terminate)

### 6.3 Policy Simulation Mode

Allow running a cell or subgraph under a variant policy and comparing results against baseline:

```
simulate(cell_id, policy_variant, inputs) → TransitionResult
diff(baseline_result, simulation_result)
```

This enables policy testing and governance validation before deployment.

---

## Phase III — Simulation and Experimentation

**Priority:** High
**Objective:** Transform the runtime into a controlled experimental platform.
**Done when:** A graph can be run under injected failure conditions and the results compared to a clean baseline.

### 7.1 Failure Injection Framework

Support controlled simulation of:

- message loss and delay
- policy rejection
- resource exhaustion (fuel, memory, mailbox)
- cell suspension and recovery

### 7.2 Differential Execution Engine

Run identical systems with variant policies, inputs, or topology and compare transition outputs. This enables controlled behavioral experiments.

### 7.3 Execution Invariant Toolkit

Support asserting invariants across epochs:

- state convergence checks
- message delivery guarantees
- topology constraint validation

This evolves Azulejos into a deterministic testing platform for distributed system properties.

---

## Phase IV — Distributed Semantics

**Priority:** Long-term research
**Objective:** Explore multi-node execution while preserving deterministic semantics.
**Done when:** Two runtime instances can exchange messages and synchronize epoch state with verifiable receipts on both sides.

> **Note:** This phase requires rethinking the persistence model (currently SQLite, single-node). Federation should not be attempted before Phase I and II are stable. The complexity here is significant — treat this as multi-year research, not a near-term feature.

### 8.1 Multi-Node Federation

Enable multiple runtime instances to share graph fragments and exchange messages while preserving policy enforcement and deterministic semantics.

### 8.2 Local Tick Domains

Support independent subgraph clocks and partial execution domains to reduce global coordination requirements.

### 8.3 Verifiable Execution Receipts

Extend the existing receipt model with signing and cryptographic verification:

- receipt signing by runtime identity
- replay proof generation
- cross-node receipt verification

---

## 6. Supporting Work

### 6.1 Module Determinism Contract

Document and enforce what WASM modules must satisfy to be considered deterministic and replayable. This is a prerequisite for Phase I replay and trust claims.

### 6.2 Runtime Metrics Layer

Add structured metrics:

- transition latency histograms
- mailbox utilization per cell
- policy enforcement statistics
- tick duration and cell skip rates

### 6.3 Module Provenance Tracking

Track module origin, version lineage, and eventual signature chain. This strengthens trust workflows for Phase IV.

---

## 7. Long-Term Research Directions

These areas are exploratory — not committed roadmap items.

### 7.1 Deterministic Distributed Execution

Research synchronized epoch propagation across nodes, deterministic network semantics, and distributed replay models. This intersects with distributed databases, simulation engines, and consensus research.

### 7.2 Autonomous and Adaptive Topologies

Explore self-managing cell populations, adaptive topology evolution, and self-healing execution graphs. This is speculative — worth noting as a direction, not a plan.

---

## 8. Recommended Implementation Order

1. Module determinism contract (foundational for all replay claims)
2. Snapshot system (prerequisite for replay)
3. Deterministic replay engine
4. Tick timeline viewer (extend `viz-terminal`)
5. Visual graph runtime explorer (extend `viz-3d`)
6. Policy evaluation engine
7. Failure injection framework
8. Differential execution engine
9. Federation layer (Phase IV, only after the above are stable)

---

## 9. Risks and Mitigations

| Risk | Mitigation |
|------|------------|
| Determinism claims without enforcement | Define and document module determinism contract before building replay |
| Federation complexity swamping core work | Keep Phase IV explicitly long-term; protect Phase I–III scope |
| Visualization diverges from runtime | Keep viz examples runtime-connected from the start, not offline renderers |
| Feature bloat diluting core model | Evaluate every addition against the four design principles (§4) |
| Replay semantics drift | Treat snapshot format as a versioned artifact from day one |

---

## 10. Success Criteria

Azulejos is succeeding if it can:

1. Replay any past epoch sequence from a snapshot with bit-identical results
2. Visually trace any transition through the graph with full state diffs
3. Run governance experiments by swapping policy variants without touching cell code
4. Produce receipts that can be verified externally without access to the runtime

Success is measured by **clarity of execution semantics**, not by scale or feature count.
