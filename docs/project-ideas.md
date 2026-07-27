# Azulejos — Project Ideas & Extension Proposals

This document compiles a set of tailored hobby project and extension ideas that fit the Azulejos architecture perfectly. They can be used as a starting point for building visualizers, mini-games, security sandboxes, or guest SDKs on top of the cellular graph runtime.

---

## 1. The "Visual Flight Recorder" Debugger (UI/Observability)

Right now, execution is driven through raw HTTP endpoints (`POST /cells/:id/invoke`, `POST /messages`) and validated via cryptographic digests (`state_before_digest`, `state_after_digest`). The physical message passing and state transition dynamics remain invisible.

*   **The Idea**: A lightweight, web-based dashboard that connects to a running `AppState` (or reads a dumped SQLite audit database) to visually replay graph execution.
*   **Visual Interface**: Pulls the active graph topology via `GET /graph/edges` and renders the cells and edges in a node graph layout (using Vis.js, D3, or Cytoscape).
*   **VCR Time-Travel (Replay)**:
    *   Since every transaction produces an immutable, content-addressed receipt containing the epoch and state digests, you can build a VCR-style player.
    *   The player allows you to hit **Pause**, click a slider to step back in time to a previous epoch (e.g., epoch #4), and see exactly what state each cell held at that moment.
    *   Watch message packets physically slide along your directed `[ch-dispatch]` and `[ch-report]` edges in real-time or step-by-step.
    *   Visually highlight any edge or policy violations (e.g., a message node flashing red when dropped due to a route or policy check).

---

## 2. A "Screeps-style" Autonomous Grid World Simulation

Instead of simple static coordinators, turn a cell graph into a mini-game or environment simulation where cells must cooperate or compete to survive under strict resource limits and topological boundaries.

*   **The Idea**: Implement a basic grid world map inside a central "World" cell.
*   **The Mechanics**:
    *   **Worker Cells** are given a limited amount of "energy" or "compute ticks" (tracked as an `Int` state variable).
    *   To act, they must query the World cell via message passing to inspect nearby tiles.
    *   Workers run actual pathfinding or puzzle-solving algorithms inside their WASM modules to move, locate energy nodes, sort data, or decode payloads.
    *   They must send messages back to the World cell or an Auditor cell to submit solutions and claim rewards.
*   **The Cryptographic Inquisitor**:
    *   Introduce a "Corrupted/Chaos" worker module that intentionally attempts to bypass rules (e.g., forge coordinate leaps or cheat on rewards).
    *   Write a dedicated **Inquisitor Cell** that parses the SQLite audit trail. Because transitions are mathematically linked (`state_before_digest` -> `patch` -> `state_after_digest`), the Inquisitor can mathematically prove the cell violated the simulation laws and automatically execute a supervisory action to suspend the rogue cell or delete its graph edge.

---

## 3. An MCP-Native "Sovereign Executive"

Since the runtime is designed with isolated WASM execution and strict policy boundaries in mind, turn it into a secure, LLM-driven autonomous sandbox.

*   **The Idea**: Equip an AI agent (using the stdio MCP server in `azulejos-mcp`) with tools to compile and execute untrusted code.
*   **The Mechanics**:
    *   When an LLM (like Claude or Gemini) wants to perform calculations, parse data, or run code generated on the fly, it uploads the compiled WASM (or WAT) block and creates a dedicated cell (`POST /cells`).
    *   It executes the transition via `POST /cells/:id/invoke` and collects results safely.
*   **Security & Isolation boundaries**:
    *   The LLM acts as the **Supervisor**, structuring a secure tool-use subgraph.
    *   For example, it can create a `DataParser` cell with a unidirectional message channel to a `DatabaseWriter` cell, but give it absolutely no edge connection to the internet gateway cell—making data exfiltration mathematically impossible.
    *   Memory limits, instruction counts (fuel), and call duration are strictly gated by the cell's `Policy` (e.g., maximum 50ms run-time and 64MB RAM).

---

## 4. Guest SDK: Expanding the WASM ABI & DSL

Writing raw WAT strings by hand limits the complexity of your cellular logic. Creating a guest-side framework makes writing dynamic, stateful cells feel native.

*   **The Idea**: A lightweight Rust guest SDK (`azulejos-guest`) that compiles real Rust code down to the expected `WasmOutput { ops, logs }` ABI contract.
*   **SDK Features**:
    *   Include a macro like `#[azulejos_cell]` that automatically handles standard entry-point hooks (`alloc` and `run` exports).
    *   Simplifies deserializing the incoming `WasmInput` (base64 messages, states, epochs) into native Rust types.
    *   Provides a clean DSL or builder pattern for state patches:
        ```rust
        #[azulejos_cell]
        fn handle_tick(input: WasmInput) -> WasmOutput {
            let mut state = input.state;
            state.increment("count", 1);
            state.set("last_tick", input.tick_epoch);
            
            WasmOutput::new()
                .with_state_ops(state.ops())
                .with_log("tick processed")
        }
        ```

---

## 5. 🧬 Cell-Based Conway’s Game of Life (or Turing-Complete Cellular Automaton)

A classic demonstration of topographically constrained message passing, local cell state, and global epoch ticks on a scaled graph.

*   **The Idea**: Create a large grid (e.g., 20×20 or 25×25) and have cells evaluate neighborhood state messages to determine their survival.
*   **The Mechanics**:
    *   Initialize each cell with local state `{ "alive": true/false }` and assign them the `Worker` role.
    *   On every global epoch (`POST /tick`), the runtime automatically drains the mailbox of each cell and injects the messages sent by its 8 topological neighbors inside the `WasmInput` struct.
    *   Each cell parses the neighborhood messages, tallies the count of "alive" neighbors, and applies the Conway's Game of Life transition rules.
    *   The cell proposes a state patch updating its own `"alive"` status and emits a `WasmMessageOut` containing its new status to all 8 neighboring cells for the next epoch.
*   **Observability**: Run `TOPOLOGY=grid:20x20 cargo run -p viz-terminal` and watch gliders, blinkers, and oscillators progress epoch-by-epoch directly in your Ratatui TUI panel!

---

## 6. 🗣️ Gossip Protocol Chunk Dissemination (Mini BitTorrent)

Demonstrates how decentralized peer-to-peer data distribution networks can operate safely under policy-gated communication and bounded mailboxes.

*   **The Idea**: Build a ring, chain, or random sparse graph where cells must gossip and collaborate to distribute chunks of a file without global coordinator knowledge.
*   **The Mechanics**:
    *   A single `Gateway` cell is initialized with a list of 10 cryptographic chunk hashes (representing a file). The other cells start empty.
    *   Each tick, cells exchange gossip messages with their direct topological neighbors listing the chunks they currently hold.
    *   If a cell notices a neighbor has a chunk it lacks, it requests that chunk in the next tick. The neighbor responds by transferring the chunk data.
    *   Mailboxes are bounded to prevent message floods, requiring the gossip protocol to remain highly efficient and respect transport limits.
*   **Why it fits**: Once chunk distribution is complete and all nodes hold the full file, you can call `GET /traces/:id` on a chunk message to visually trace the exact path and chronological hops it took through the graph edges to reach the furthest nodes.
