# Azulejos — Experiments & Unhinged Extension Ideas

Azulejos is already an experimental sandbox without a strict commercial agenda — here are six weird, fun, and surprisingly practical experiments you can build right on top of its cellular graph runtime.

---

## 1. Extending the Visual Flight Recorder (`GET /recorder`)

Azulejos already ships a built-in Visual Flight Recorder dashboard served at `GET /recorder` (`crates/control-plane/public/recorder.html`) alongside the `examples/viz-3d` and `examples/viz-terminal` visualizers. It renders cells and active edges, supports epoch timeline scrubbing, reconstructs cell state revisions, peeks mailboxes, and can trigger `POST /tick` (with an optional Bearer token).

**Extension ideas:**
- Animate message flows along `MessageChannel` edges per epoch using `Receipt.message_outcomes` and `TickEpochRecord.dropped_messages`.
- Add interactive controls for `/scenarios`, `/invariants`, `/snapshots`, and `/diff-run` side-by-side branch comparison.
- Bundle JS/CSS assets locally (removing external CDN script dependencies) so `/recorder` works completely offline.

---

## 2. Autonomous Grid-World Simulation

Turn a cell graph into a deterministic multi-agent simulation where cells cooperate or compete under strict fuel, memory, and topology bounds.

- A central `World` cell tracks the grid state while `Worker` cells query local neighborhoods via `MessageChannel` edges and submit moves.
- A `Supervisor` cell (or external auditor reading `GET /cells/:id/state/history` and `GET /transitions/:id/receipt`) verifies every transition's `state_before_digest` → `patch` → `state_after_digest` chain and suspends or terminates misbehaving cells via `POST /cells/:id/action`.

---

## 3. Expanding the MCP Server (`crates/azulejos-mcp`)

`azulejos-mcp` already provides 18 stdio MCP tools covering sandboxes (ephemeral or durable WAL SQLite), module upload, cells, invoke, ticks, snapshots, audit records/receipts, and doc excerpts.

**Extension ideas:**
- Add MCP tools for graph edges (`POST/GET/DELETE /graph/edges`), messaging (`POST /messages`, `GET /cells/:id/mailbox`), policy updates (`PUT /cells/:id/policy`), `POST /simulate`, `POST /diff-run`, `/scenarios`, and `/invariants`.
- Build an agent workflow that synthesizes a Rust/WAT module, runs `POST /simulate` against restrictive policies, injects faults via `/scenarios`, and checks `/invariants` before promoting a module digest.

---

## 4. Rust Guest SDK (`azulejos-guest`)

Today guest modules implement the `memory`/`alloc`/`run` ABI manually (see `cell-modules/counter-rs/`).

- Create a lightweight `no_std`-friendly guest crate with a `#[azulejos_cell]` macro that generates `alloc` and `run`, deserializes `WasmInput` (`state`, `payload`, `tick_epoch`, `messages`), and offers a typed builder for `WasmOutput` (`ops`, `logs`, `messages`).

---

## 5. Cell-Based Cellular Automaton (Conway's Game of Life)

- Initialize a grid of `Worker` cells with `{ "alive": true | false }` and bidirectional neighbor channels.
- On each `POST /tick`, cells read neighbor state messages from `WasmInput.messages`, update their own `"alive"` key, and emit their next status in `WasmOutput.messages`.
- Visualize progression using `TOPOLOGY=grid:10x10 cargo run -p viz-terminal` or `viz-3d`.

*(Note: bidirectional grids contain cycles, so tick mode requires either a DAG layout or explicit per-cell `POST /cells/:id/invoke` phasing.)*

---

## 6. Bounded-Mailbox Gossip Dissemination

- Seed a `Gateway` cell with chunk hashes and wire peers in a DAG or invoke-driven sparse graph with tight `mailbox_capacity` and `ChannelRateLimit` rules.
- Inject `MessageDrop` and `FuelReduction` scenarios via `POST /scenarios` and measure convergence across epochs using `POST /diff-run` and `StateKeyEquals` / `NoDroppedMessages` invariants.
