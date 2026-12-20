# Demo Topologies

Both interactive visualizers (`examples/viz-3d` and `examples/viz-terminal`) construct a live in-process Azulejos runtime and select a topology via the `TOPOLOGY` environment variable.

<p align="center">
  <img src="./assets/epoch-tick-wave.gif" alt="Canonical Topological Epoch Wave" width="48%"/>
  <img src="./assets/chaos-diff-run.gif" alt="Differential Run Baseline vs Fault Variant" width="48%"/>
</p>

---

## Supported `TOPOLOGY` values

| `TOPOLOGY=` | Default | `viz-3d` | `viz-terminal` | Description |
|---|---|---|---|---|
| `grid` or `grid:RxC` | `5x5` | Yes | Yes | `R × C` row-major DAG with right and down `MessageChannel` edges |
| `ring` or `ring:N` | `8` | Yes | Yes | `N` nodes in a directed cycle (cyclic — `POST /tick` returns `409 Conflict` as expected for a non-DAG) |
| `star` or `star:N` | `6` | Yes | Yes | 1 `Gateway` hub with unidirectional `MessageChannel` edges to `N` `Worker` spokes |
| `chain` or `chain:N` | `6` | Yes | Yes | `N` nodes in a linear sequence (`Gateway` head followed by `Worker` nodes) |
| `pipeline` or `pipeline:N` | `5` | Yes | No | `Sensor` → `Worker` stage(s) → `Actuator` linear pipeline |
| `watchdog` or `watchdog:N` | `3` | Yes | Yes | 1 `Supervisor` (read-only logger module) with `Supervisory` edges to `N` `Worker` cells (min 2 workers), plus lifecycle-coupled `DependsOn` edges (`workers[i] → workers[0]`) |
| `assembly-line` / `assembly_line[:N]` | `3` | Yes | Yes | `Sensor` → `N` `Worker` stages → `Actuator`, plus a read-only `Supervisor` monitoring the middle stage |

---

## Running examples

### 3D Browser Visualizer (`examples/viz-3d`)

Listens on `http://localhost:7777` by default (override with `PORT`):

```bash
cargo run -p viz-3d
TOPOLOGY=grid:3x4 cargo run -p viz-3d
TOPOLOGY=star:8 cargo run -p viz-3d
TOPOLOGY=pipeline:5 cargo run -p viz-3d
TOPOLOGY=watchdog:4 cargo run -p viz-3d
TOPOLOGY=assembly-line:4 cargo run -p viz-3d
PORT=8080 TOPOLOGY=chain:6 cargo run -p viz-3d
```

### Terminal TUI Visualizer (`examples/viz-terminal`)

```bash
cargo run -p viz-terminal
TOPOLOGY=grid:4x4 cargo run -p viz-terminal
TOPOLOGY=watchdog:3 cargo run -p viz-terminal
TOPOLOGY=assembly-line:3 cargo run -p viz-terminal
```

---

## Notes on topology behavior

- **Acyclic topologies (`grid`, `star`, `chain`, `pipeline`, `watchdog`, `assembly-line`)** execute cleanly in `POST /tick` mode in canonical topological order (sources before sinks).
- **`ring[:N]`** intentionally forms a cycle so you can observe cycle detection (`409 Conflict` on tick) or drive individual cells with `POST /cells/:id/invoke`.
- **`watchdog` and `assembly-line`** exercise `NodeRole` enforcement (`Sensor` cannot receive, `Actuator` cannot send, `Supervisor` manages targets via `Supervisory` edges).

---

## See also

- [guide-topologies.md](./guide-topologies.md) — `EdgeKind` schemas and programmatic graph construction
- [guide-cells.md](./guide-cells.md) — `NodeRole` and `Policy` semantics
- [`examples/viz-3d/src/topology.rs`](../examples/viz-3d/src/topology.rs) and [`examples/viz-terminal/src/topology.rs`](../examples/viz-terminal/src/topology.rs) — exact builder implementations
