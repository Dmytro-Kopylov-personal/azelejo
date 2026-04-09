# Topologies Guide

A **topology** is the directed graph of cells and edges that defines which cells can
communicate and how. This guide covers edge types, building patterns, and the
constraints that apply when using tick-mode execution.

---

## Concepts

```
  ┌──────────┐   MessageChannel   ┌──────────┐
  │  Cell A  │ ─────────────────► │  Cell B  │
  └──────────┘                    └──────────┘

  ┌──────────┐   Supervisory      ┌──────────┐
  │Supervisor│ ─────────────────► │ Worker   │
  └──────────┘                    └──────────┘

  ┌──────────┐   DependsOn        ┌──────────┐
  │  Cell C  │ ─────────────────► │  Cell D  │
  └──────────┘  (C depends on D)  └──────────┘
```

Edges are **typed and directed**. The `from → to` direction conveys semantic meaning
(see edge type table below). Edges are soft-deleted: removing an edge marks it
`active: false` rather than deleting its record, ensuring in-flight messages remain
auditable.

---

## Edge types

### MessageChannel

Authorises message delivery between two cells on named channels.

```json
{
  "type": "message_channel",
  "channels": ["events", "commands"],
  "direction": "Unidirectional"
}
```

| Field | Values | Notes |
|-------|--------|-------|
| `channels` | `Vec<String>` | Named conduit identifiers. A cell's `allowed_channels` policy must include the channel name or delivery is rejected. |
| `direction` | `Unidirectional` / `Bidirectional` | Unidirectional: `from → to` only. Bidirectional: either direction. |

Use `MessageChannel` whenever two cells need to exchange data.
The graph store validates the route on every `POST /messages` call.

### DependsOn

Declares a lifecycle dependency: cell `from` depends on cell `to` being alive.

```json
{
  "type": "depends_on",
  "lifecycle_coupled": true
}
```

| Field | Values | Notes |
|-------|--------|-------|
| `lifecycle_coupled` | `bool` | If true, when `to` stops (Terminated), `from` transitions to Suspended. |

Use `DependsOn` when cell A's correctness requires cell B to be running.

### Supervisory

Grants a Supervisor cell management rights over a Worker cell.

```json
{
  "type": "supervisory",
  "can_inspect": true,
  "can_restart": true,
  "can_terminate": false
}
```

| Field | Values | Notes |
|-------|--------|-------|
| `can_inspect` | bool | May read the target cell's state and audit records. |
| `can_restart` | bool | May reset a Failed cell back to Idle. |
| `can_terminate` | bool | May move the target to Terminated. |

The `from` cell must have `role: Supervisor`. These permissions are enforced
at the API level — a cell without a Supervisory edge cannot call restart/terminate.

---

## Building topologies (Rust)

All topology construction follows the same three-step pattern:

```
1. upload_module  →  ModuleId
2. create_cell × N  →  Vec<CellId>
3. add_edge × M  →  Vec<EdgeId>
```

The `examples/viz-3d/src/topology.rs` module shows four complete implementations.

### Pattern 1: Grid (DAG)

A `rows × cols` matrix with right and down edges — the default demo topology.
Useful for pipeline-style computation where data flows from top-left sources
to bottom-right sinks.

```
  A → B → C
  ↓   ↓   ↓
  D → E → F
  ↓   ↓   ↓
  G → H → I
```

```rust
// 3×3 grid
let (module_id, policy) = prepare(&app, wasm).await?;
let mut grid = vec![vec![]; rows];
for r in 0..rows {
    for _ in 0..cols {
        grid[r].push(create_cell(&app, &module_id, &policy).await?);
    }
}
for r in 0..rows {
    for c in 0..cols {
        // right edge
        if c + 1 < cols { add_edge(&app, grid[r][c].clone(), grid[r][c+1].clone()).await?; }
        // down edge
        if r + 1 < rows { add_edge(&app, grid[r][c].clone(), grid[r+1][c].clone()).await?; }
    }
}
```

**Tick behaviour:** Sources (top-left) execute before sinks (bottom-right) because
`topological_order()` returns cells in dependency order. Grid DAGs are always acyclic.

### Pattern 2: Ring

`N` cells in a directed ring. Every cell sends to the next; the last sends to the first.

```
  A → B → C
  ↑         ↓
  D ← E ← F
```

```rust
let cells: Vec<_> = (0..n)
    .map(|_| create_cell(&app, &module_id, &policy))
    .collect::<FuturesOrdered<_>>()
    .try_collect()
    .await?;

for i in 0..n {
    add_edge(&app, cells[i].clone(), cells[(i + 1) % n].clone()).await?;
}
```

> ⚠️ **Rings are cyclic.** `topological_order()` will return an error if called on
> a graph with a cycle. Tick mode (`POST /tick`) requires a DAG.
> Use direct `POST /cells/:id/invoke` for ring topologies.

### Pattern 3: Star

One hub cell connected to `N` spokes. All messages flow outward from the hub.

```
         Spoke-1
        ↗
Hub → Spoke-2
        ↘
         Spoke-3
```

```rust
let hub = create_cell(&app, &module_id, &policy).await?;
for _ in 0..spokes {
    let spoke = create_cell(&app, &module_id, &policy).await?;
    add_edge(&app, hub.clone(), spoke).await?;
}
```

Useful for fan-out patterns: the hub processes an event and publishes it to all spokes.

### Pattern 4: Chain

`N` cells in a linear sequence. Simplest topology for pipeline stages.

```
A → B → C → D → E
```

```rust
let cells: Vec<_> = /* create N cells */;
for i in 0..cells.len().saturating_sub(1) {
    add_edge(&app, cells[i].clone(), cells[i + 1].clone()).await?;
}
```

---

## Selecting a topology via environment variable (viz-3d)

The `viz-3d` visualiser reads the `TOPOLOGY` env var at startup:

| `TOPOLOGY` value | Description |
|-----------------|-------------|
| `grid` (default) | 5×5 DAG |
| `grid:RxC` | R×C grid, e.g. `grid:3x4` |
| `ring:N` | Ring of N nodes (default 8) |
| `star:N` | Hub + N spokes (default 6) |
| `chain:N` | Chain of N nodes (default 6) |

```bash
TOPOLOGY=ring:12  cargo run -p viz-3d
TOPOLOGY=star:8   cargo run -p viz-3d
TOPOLOGY=grid:2x10 cargo run -p viz-3d
```

---

## Tick-mode constraints

`POST /tick` executes cells in **topological order** — sources before sinks.
This ensures a cell's upstream dependencies have already been updated before
it runs in the same epoch.

Requirements:
- The graph **must be a DAG** (no cycles). A cyclic graph returns `409 Conflict`.
- Only `Idle` cells execute. Others are skipped.
- The global epoch increments atomically; no two ticks run concurrently
  (`423 Locked` if a tick is already in progress).

If your topology contains cycles (e.g., a ring), use `POST /cells/:id/invoke`
for each cell in the order you want, rather than relying on `POST /tick`.

---

## Validating a message route

Before `POST /messages` delivers a message from cell A to cell B on channel `"events"`,
the graph store checks:

1. An `active` `MessageChannel` edge exists between A and B.
2. The edge's `channels` list includes `"events"`.
3. The direction permits A→B (Unidirectional from A, or Bidirectional).
4. Cell B's policy `allowed_channels` includes `"events"`.

All four conditions must be true. Failure returns `403 Forbidden` with a reason.

---

## HTTP API summary

| Method | Path | Action |
|--------|------|--------|
| `POST` | `/graph/edges` | Add an edge |
| `GET` | `/graph/edges` | List all active edges |
| `DELETE` | `/graph/edges/:id` | Soft-delete an edge |
| `GET` | `/graph/cells/:id/neighbors` | Get edges for a cell |
| `POST` | `/tick` | Execute all Idle cells in topological order |

See [api-reference.md](./api-reference.md) for full schemas and examples.

---

## See also

- [guide-cells.md](./guide-cells.md) — NodeRole semantics
- [guide-wasm-modules.md](./guide-wasm-modules.md) — Writing the module that cells execute
- [api-reference.md](./api-reference.md) — Complete HTTP API reference
