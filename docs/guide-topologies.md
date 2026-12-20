# Topologies Guide

A **topology** is the directed graph of cells (`graph_nodes`) and typed edges (`graph_edges`) persisted in SQLite and indexed in memory by a `petgraph::stable_graph::StableDiGraph`.

---

## Edge types (`EdgeKind`)

Edges are typed, directed (`from → to`), and soft-deleted (`DELETE /graph/edges/:id` sets `active = 0`).

### `MessageChannel`

Authorizes message delivery on named channels:

```json
{
  "type": "message_channel",
  "channels": ["events", "commands"],
  "direction": "Unidirectional"
}
```

- `Unidirectional`: messages allowed `from → to` only.
- `Bidirectional`: messages allowed both `from → to` and `to → from`.

### `DependsOn`

Declares a lifecycle dependency: **cell `to` depends on cell `from` being alive** (`crates/azulejos-core/src/graph.rs`).

```json
{
  "type": "depends_on",
  "lifecycle_coupled": true
}
```

When `lifecycle_coupled: true` and `from` fails during `POST /tick`, `to` is automatically transitioned to `Suspended`.

### `Supervisory`

Grants a `Supervisor` cell (`from`) management permissions over a target cell (`to`) via `POST /cells/:supervisor_id/action`:

```json
{
  "type": "supervisory",
  "can_inspect": true,
  "can_restart": true,
  "can_terminate": false
}
```

---

## Message route validation

Before a message from `A` to `B` on channel `C` is delivered (`POST /messages` or tick routing), the control plane verifies:

1. **Roles:** `A` is not an `Actuator`, and `B` is not a `Sensor`.
2. **Liveness:** `B` is not `Terminated` (and `A` is not `Terminated` on `POST /messages`).
3. **Graph route:** An active `MessageChannel` edge permits `A → B` on channel `C` (respecting `Unidirectional` vs `Bidirectional`).
4. **Channel policy:** Both `check_channel_send(A.policy, C)` and `check_channel_receive(B.policy, C)` permit `C` (precedence: `ChannelDeny` > `channel_capabilities` (deny wins) > `ChannelAllow` > `allowed_channels`, where empty `allowed_channels` is permissive).
5. **Tick-only checks:** `PolicyRule::ChannelRateLimit` and active `MessageDrop` failure scenarios.
6. **Atomic bounded mailbox capacity:** `publish_bounded` verifies `mailbox_len < B.policy.mailbox_capacity` under the mailbox write lock (`429 Too Many Requests` on `POST /messages`; `DropReason::MailboxFull` on tick).

---

## Tick-mode constraints (`POST /tick`)

- `POST /tick` runs cells in **canonical topological order** (sources before sinks), computed with Kahn's algorithm tie-broken by `CellId` UUID (`crates/graph/src/store.rs`).
- The active edge graph **must be a DAG**. Any cycle (including a `ring` topology) returns `409 Conflict` (`AzulejosError::GraphCycle`).
- For cyclic graphs, invoke cells explicitly via `POST /cells/:id/invoke`.
- Only one tick or replay executes at a time (`tick_lock`; concurrent calls return `423 Locked`).

---

## Built-in visualizer topologies

`examples/viz-3d/src/topology.rs` provides **seven** topology builders (`grid[:RxC]`, `ring[:N]`, `star[:N]`, `chain[:N]`, `pipeline[:N]`, `watchdog[:N]`, `assembly-line[:N]`); `examples/viz-terminal/src/topology.rs` provides six (all except `pipeline`).

```bash
TOPOLOGY=grid:3x4 cargo run -p viz-3d
TOPOLOGY=star:8 cargo run -p viz-3d
TOPOLOGY=assembly-line:4 cargo run -p viz-3d
```

See [demo-topologies.md](./demo-topologies.md) for the complete table and defaults.

---

## HTTP API summary

| Method | Path | Action |
|---|---|---|
| `POST` | `/graph/edges` | Add a directed edge |
| `GET` | `/graph/edges` | List all active edges |
| `DELETE` | `/graph/edges/:id` | Soft-delete an edge (`active = false`) |
| `GET` | `/graph/cells/:id/neighbors` | List active incoming and outgoing edges for a cell |
| `POST` | `/tick` | Execute all `Idle` cells in canonical topological order |

See [api-reference.md](./api-reference.md) for full schemas and status codes.
