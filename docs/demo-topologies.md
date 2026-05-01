# Demo Topologies

Named topology scenarios that showcase Azulejos's cell semantics.
Each topology targets a specific capability story and is designed to be visually
compelling in the 3D and terminal visualizers.

---

## Overview

| Name | `TOPOLOGY=` | Key capability | Visual drama |
|---|---|---|---|
| `watchdog` | `watchdog` | Supervisor restart + fault recovery | Node flickers red → blue |
| `cascade` | `cascade[:N]` | DependsOn failure propagation | Chain goes dark progressively |
| `sensor-fusion` | `sensor-fusion[:N]` | Role-enforced fan-in | Blocked reverse paths |
| `assembly-line` | `assembly-line[:N]` | Message flow end-to-end | Halo rings move down chain |
| `pubsub` | `pubsub[:N]` | Backpressure + Gateway hub | Hub glows as mailbox fills |
| `ops-center` | `ops-center` | Two-tier hierarchical supervision | Two-layer colored graph |

---

## 🔴 `watchdog` — Self-Healing Worker Cluster

```
          Supervisor
         ↙    ↓    ↘    [Supervisory: can_restart=true]
  Worker-A  Worker-B  Worker-C
      ↑         ↑        ↑
                         [DependsOn: lifecycle_coupled=true]
```

### What it shows
- A Supervisor cell has `Supervisory` edges to every Worker with `can_restart: true`
- Workers have `DependsOn` edges to each other (lifecycle coupled)
- One Worker "faults" after N ticks (WAT cell returns a failure state op)
- Supervisor detects `Failed` status → issues restart → Worker returns to `Idle`
- Failed → Suspended cascade visible across coupled Workers, then recovery

### Story
> "Azulejos supervisors detect and recover failures automatically.
> A Worker fails; its dependents suspend; the Supervisor restarts the failed node;
> the whole cluster recovers — all within the same tick cycle."

### Implementation notes
- Supervisor WAT: read-only state, emits `{ "action": "inspect" }` log each tick
- Worker WAT: increments `count`; after `count > 10` emits a state-poison op that
  causes `Failed` status via policy enforcement
- Supervisor role: `state_permissions: Read`, `can_restart: true`
- Workers: `lifecycle_coupled: true` DependsOn edges pointing at the "primary" Worker
- Minimum useful size: 1 Supervisor + 3 Workers

---

## 🟠 `cascade` — Failure Propagation Chain

```
A →[DependsOn]→ B →[DependsOn]→ C →[DependsOn]→ D
```

### What it shows
- Pure `DependsOn` chain with `lifecycle_coupled: true`
- Inject a failure into D → C suspends → B suspends → A suspends
- Optional: add a Supervisor at the tail that can restart D and watch recovery
- Failure propagates in reverse dependency order (D dies first, A last)

### Story
> "When a critical dependency goes down, the blast radius is contained and visible.
> Every cell that depends on it suspends cleanly — no partial state, no stale writes."

### Implementation notes
- Default length: 5 nodes
- Tail node WAT: fails after `count > N`
- Add `--with-supervisor` flag or just always include a Supervisor watching the tail

---

## 🟡 `sensor-fusion` — Role-Enforced Fan-In

```
Sensor-1 ──┐
Sensor-2 ──┼──► Worker (aggregator) ──► Gateway (output)
Sensor-3 ──┘
```

### What it shows
- Sensors can only *send* (mailbox_capacity = 0 enforced by policy)
- Attempting to deliver a message TO a Sensor returns 403
- Worker aggregates readings (sums sensor_tick counters)
- Gateway emits the aggregate as a log (read-only state)

### Story
> "Role constraints are structural, not just advisory. Sensors cannot receive commands.
> The policy enforcer rejects delivery at the API layer — no routing hack can bypass it."

### Implementation notes
- N Sensors (default 4) all pointing MessageChannel → Worker
- Worker → Gateway MessageChannel
- Demo can include a `POST /messages` call to a Sensor to show the 403

---

## 🔵 `assembly-line` — Staged Processing Pipeline

```
Sensor → Stage-1 → Stage-2 → Stage-3 → Actuator
  [S]      [W]       [W]       [W]        [A]
```

### What it shows
- Full role spectrum: Sensor → Worker(s) → Actuator
- Each Worker stage receives a message, increments state, passes a new message forward
- Actuator receives the final command but cannot emit (enforced by policy)
- Mailbox queue depth visible as messages flow through stages (halo rings in viz-3d)
- Supervisor watches Stage-2 with `can_restart: true`

### Story
> "Data enters as a sensor reading, transforms through processing stages, and
> lands at an actuator. Roles enforce directionality. The supervisor watches
> the critical middle stage. Mailbox depth tells you where work is queued."

### Implementation notes
- Default stages: 3 Workers between Sensor and Actuator (5 nodes total)
- Supervisor added as a side node with Supervisory edge to Stage-2
- Each Worker WAT: reads incoming message payload, increments `count`, emits forward
- Actuator WAT: logs "executed" — no state write needed (or full write to show it can)
- Configurable: `assembly-line:5` = 5 Worker stages

---

## 🟢 `pubsub` — Gateway Event Bus

```
Sensor-A ──►                  ──► Actuator-1
Sensor-B ──► Gateway (broker) ──► Actuator-2
Sensor-C ──►                  ──► Actuator-3
```

### What it shows
- Gateway receives from multiple Sensors (fan-in), forwards to multiple Actuators (fan-out)
- Gateway has large `mailbox_capacity`; Actuators have smaller ones
- Run many ticks fast → Actuator mailboxes fill → observe 429 backpressure responses
- Gateway is the single choke point; its halo ring glows under load

### Story
> "The Gateway is the event bus. Sensors flood it with readings; it fans out to
> actuators. When an actuator can't keep up, backpressure kicks in — the mailbox
> capacity policy enforces it, and the log shows every drop."

### Implementation notes
- Default: 3 Sensors, 1 Gateway, 3 Actuators (7 nodes)
- Sensor → Gateway MessageChannel (all channels)
- Gateway → each Actuator MessageChannel
- Actuator `mailbox_capacity: 2` to demonstrate fast saturation

---

## 🟣 `ops-center` — Two-Tier Hierarchical Supervision

```
        Overseer [Supervisor]
       /         \
  Team-Lead-A  Team-Lead-B   [Supervisor]
   / \ \          / \ \
  W  W  W        W  W  W    [Worker]
```

### What it shows
- Overseer can inspect/restart Team Leads (Supervisory edges)
- Team Leads can inspect/restart their Worker clusters
- Workers compute; some fail periodically
- Two-level hierarchy visible as colored layers in viz-3d

### Story
> "Supervision is composable. An overseer delegates management authority to
> team leads, who in turn watch their worker pools. Failures bubble up through
> structured channels — not global error handlers."

### Implementation notes
- Default: 1 Overseer, 2 Team Leads, 3 Workers each (9 nodes)
- Overseer → each Team Lead: Supervisory `can_inspect: true, can_restart: true`
- Each Team Lead → its Workers: Supervisory `can_inspect: true, can_restart: true`
- Workers have DependsOn edges within their team cluster

---

## See also

- [guide-topologies.md](./guide-topologies.md) — base patterns (grid, ring, star, chain)
- [guide-cells.md](./guide-cells.md) — NodeRole semantics
- `examples/viz-3d/src/topology.rs` — topology builder implementation
