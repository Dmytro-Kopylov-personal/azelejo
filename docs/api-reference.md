# API Reference

Complete reference for the Azulejos control-plane HTTP API (`crates/control-plane/src/router.rs`).

## Server configuration

When running the `azulejos` binary (`cargo run -p control-plane`):

| Environment variable | Required | Default | Description |
|---|---|---|---|
| `AZULEJOS_AUTH_TOKEN` | Yes (non-empty) | — | Bearer token required on all state-changing routes (`POST`, `PUT`, `DELETE`) |
| `AZULEJOS_ADDR` | No | `127.0.0.1:3000` | Bind address |
| `AZULEJOS_DB` | No | `azulejos.db` | SQLite database path (`WAL` mode, 5s busy timeout) |

> **Note:** The `examples/viz-3d` demo embeds an unauthenticated control-plane at `http://localhost:7777/api` (override port with `PORT`; `/` serves the 3D UI). The curl examples below use `BASE_URL=http://127.0.0.1:3000` and `$AZULEJOS_AUTH_TOKEN`. See [Persistence matrix](./architecture.md#persistence-matrix) for which subsystems persist to `AZULEJOS_DB` vs remain in-memory across restarts of the `azulejos` binary.

---

## Authentication

All `POST`, `PUT`, and `DELETE` routes require a bearer token when mutation auth is enabled (always enabled in the `azulejos` binary; disabled in `router::build(...)` used by tests and in-process demos):

```http
Authorization: Bearer <AZULEJOS_AUTH_TOKEN>
```

Missing or invalid tokens return `401 Unauthorized` with header `WWW-Authenticate: Bearer realm="azulejos-control-plane"` and body `{"error": "missing or invalid bearer token"}`.

All `GET` routes are read-only and do not require authentication.

---

## Route index

| Method | Path | Auth | Summary |
|---|---|---|---|
| `POST` | `/modules` | Bearer | Upload raw WASM bytes |
| `GET` | `/modules/:id` | Public | Check whether a module exists |
| `POST` | `/cells` | Bearer | Create a cell |
| `GET` | `/cells` | Public | List all cells (`CellSummary[]`) |
| `GET` | `/cells/:id` | Public | Get full `Cell` |
| `GET` | `/cells/:id/policy` | Public | Get cell `Policy` |
| `PUT` | `/cells/:id/policy` | Bearer | Replace cell policy from `PolicySpec` |
| `GET` | `/cells/:id/state` | Public | Get current `CellState` |
| `GET` | `/cells/:id/state/history` | Public | Get persisted `StateRevision[]` |
| `POST` | `/cells/:id/invoke` | Bearer | Execute a direct transition |
| `POST` | `/cells/:id/action` | Bearer | Supervisor action (`inspect`, `restart`, `terminate`) |
| `POST` | `/cells/:id/suspend` | Bearer | Admin: suspend a cell |
| `POST` | `/cells/:id/restart` | Bearer | Admin: restart a non-`Terminated`, non-`Running` cell to `Idle` |
| `POST` | `/cells/:id/terminate` | Bearer | Admin: terminate a cell (irreversible, idempotent) |
| `POST` | `/graph/edges` | Bearer | Add a directed edge |
| `GET` | `/graph/edges` | Public | List all active edges |
| `DELETE` | `/graph/edges/:id` | Bearer | Soft-delete an edge (`active = false`) |
| `GET` | `/graph/cells/:id/neighbors` | Public | List active incoming and outgoing edges for a cell |
| `POST` | `/messages` | Bearer | Publish a message to a cell's mailbox |
| `GET` | `/cells/:id/mailbox` | Public | Peek queued messages (`MessageSummary[]`) |
| `GET` | `/transitions/:id` | Public | Get `AuditRecord` by transition ID |
| `GET` | `/transitions/:id/receipt` | Public | Get unsigned `Receipt` by transition ID |
| `GET` | `/traces/:trace_id` | Public | Get `AuditRecord[]` for a trace ID |
| `POST` | `/tick` | Bearer | Advance global epoch and run all `Idle` cells in topo order |
| `GET` | `/tick-history` | Public | Get recent `TickEpochRecord[]` (`?limit=N`, default 50, max 500) |
| `POST` | `/snapshots` | Bearer | Take a full runtime snapshot |
| `GET` | `/snapshots` | Public | List `SnapshotMeta[]` (newest first) |
| `GET` | `/snapshots/:id` | Public | Get full `Snapshot` payload |
| `POST` | `/snapshots/:id/restore` | Bearer | Restore runtime to snapshot |
| `POST` | `/snapshots/:id/fork` | Bearer | Clone snapshot with a fresh ID and timestamp |
| `POST` | `/replay` | Bearer | Restore snapshot and execute `steps` ticks (no audit writes) |
| `POST` | `/simulate` | Bearer | Dry-run a single cell under baseline vs variant `PolicySpec` |
| `POST` | `/diff-run` | Bearer | Run isolated baseline vs variant branches from a snapshot |
| `POST` | `/scenarios` | Bearer | Register a failure scenario |
| `GET` | `/scenarios` | Public | List active failure scenarios |
| `GET` | `/scenarios/:id` | Public | Get a failure scenario by ID |
| `DELETE` | `/scenarios/:id` | Bearer | Remove a failure scenario |
| `POST` | `/invariants` | Bearer | Register an execution invariant |
| `GET` | `/invariants` | Public | List registered invariants |
| `GET` | `/invariants/:id` | Public | Get an invariant by ID |
| `DELETE` | `/invariants/:id` | Bearer | Remove an invariant |
| `POST` | `/invariants/:id/check` | Bearer | Evaluate an invariant |
| `GET` | `/recorder` | Public | Serve the Visual Flight Recorder HTML dashboard |

---

## Modules

### `POST /modules`

Upload raw WASM bytes (or WAT bytes accepted by Wasmtime). The server validates the determinism contract (rejecting WASI and any other host imports) and computes `module_id = SHA-256(bytes)`. Request body size is capped by Axum's default 2 MiB limit.

```bash
curl -s -X POST "$BASE_URL/modules" \
  -H "Authorization: Bearer $AZULEJOS_AUTH_TOKEN" \
  -H "Content-Type: application/wasm" \
  --data-binary @counter.wasm
```

**Response** `201 Created`

```json
{ "module_id": "a3f8c2d1..." }
```

**Errors:** `400 Bad Request` (empty body, invalid WASM, or module imports host functions/WASI), `401 Unauthorized`.

### `GET /modules/:id`

```bash
curl -s "$BASE_URL/modules/<module_id>"
```

**Response** `200 OK`

```json
{ "module_id": "a3f8c2d1...", "exists": true }
```

---

## Cells & Lifecycle

### `POST /cells`

Create a cell, register it as a graph node, and optionally commit `initial_state` as revision 1. The server recomputes `policy.id` and `policy.digest` canonically from the `PolicySpec` constraint fields.

```json
{
  "module_id": "a3f8c2d1...",
  "policy": {
    "id": "",
    "memory_limit_bytes": 67108864,
    "time_limit_ms": 5000,
    "fuel_limit": 1000000000,
    "mailbox_capacity": 256,
    "allowed_channels": [],
    "state_permissions": "ReadWrite",
    "allowed_effects": [],
    "rules": [],
    "channel_capabilities": [],
    "state_key_permissions": [],
    "digest": ""
  },
  "role": "Worker",
  "initial_state": { "count": 0 }
}
```

- `role`: `Worker` | `Supervisor` | `Gateway` | `Sensor` | `Actuator`
- `state_permissions`: `None` | `Read` | `ReadWrite`
- `rules`, `channel_capabilities`, `state_key_permissions`: optional (default `[]`)
- `initial_state`: optional `BTreeMap<String, StateValue>`

**Response** `201 Created`: `{ "cell_id": "550e8400-e29b-41d4-a716-446655440000" }`

**Errors:** `400` (malformed JSON), `404` (`module_id` not found).

### `GET /cells`

**Response** `200 OK`: array of `CellSummary`:

```json
[
  { "id": "550e8400-...", "module_id": "a3f8c2d1...", "role": "Worker", "status": "Idle" }
]
```

### `GET /cells/:id`

**Response** `200 OK`: full `Cell` object (`id`, `module_id`, `policy`, `role`, `status`).

**Errors:** `400` (invalid UUID), `404` (cell not found).

### `GET /cells/:id/policy`

**Response** `200 OK`: the cell's current `Policy` object.

### `PUT /cells/:id/policy`

Replace a cell's policy from a `PolicySpec` (constraint fields only — no `id` or `digest`). Recomputes `id` and `digest`. Historical receipts keep referencing their original `policy_digest`.

```json
{
  "memory_limit_bytes": 67108864,
  "time_limit_ms": 5000,
  "fuel_limit": 42000000,
  "mailbox_capacity": 256,
  "allowed_channels": [],
  "state_permissions": "ReadWrite",
  "allowed_effects": [],
  "rules": [],
  "channel_capabilities": [],
  "state_key_permissions": []
}
```

**Response** `200 OK`: updated `Policy` object.

**Errors:** `400` (invalid UUID or spec), `404` (cell not found), `409 Conflict` (cannot update policy of a `Terminated` cell).

### `GET /cells/:id/state`

**Response** `200 OK`:

```json
{
  "cell_id": "550e8400-...",
  "revision": 3,
  "data": { "count": 3 },
  "digest": "...",
  "updated_at": "2026-04-09T03:00:00Z",
  "updated_by": "7f3d9a1b-..."
}
```

**Errors:** `400` (invalid UUID), `404` (cell not found).

### `GET /cells/:id/state/history`

Returns persisted `StateRevision[]` in ascending revision order (`[]` for `InMemoryStateStore`).

```json
[
  {
    "cell_id": "550e8400-...",
    "revision": 1,
    "patch": { "ops": [{ "op": "increment", "key": "count", "delta": 1 }] },
    "transition_id": "7f3d9a1b-...",
    "digest_before": "...",
    "digest_after": "...",
    "created_at": "2026-04-09T03:00:00Z"
  }
]
```

**Errors:** `400` (invalid UUID), `404` (cell not found).

### `POST /cells/:id/invoke`

Execute a direct transition outside the tick cycle. Body is optional; if present, `payload` is base64-encoded bytes.

```bash
curl -s -X POST "$BASE_URL/cells/<cell_id>/invoke" \
  -H "Authorization: Bearer $AZULEJOS_AUTH_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"payload": "SGVsbG8="}'
```

**Response** `200 OK`: `{ "transition": TransitionResult, "receipt": Receipt }`

**TransitionStatus values:**

| Variant | Meaning |
|---|---|
| `"Ok"` | WASM succeeded and state patch committed |
| `{"Failed": {"reason": "..."}}` | Policy blocked state write or explicit transition failure |
| `{"Panicked": {"trap": "..."}}` | Wasmtime trap |
| `{"LimitExceeded": {"limit": "Fuel" \| "Time" \| "Memory"}}` | Resource budget exceeded |
| `{"Conflict": {"expected": N, "actual": M}}` | Optimistic revision mismatch |

**Errors:** `400` (invalid UUID, JSON, or base64), `404` (cell not found), `409 Conflict` (cell not `Idle`, or revision conflict).

### `POST /cells/:id/suspend`

Admin lifecycle action: transitions cell to `Suspended`.

**Response** `200 OK`: `{ "cell_id": "...", "status": "Suspended" }`

**Errors:** `400` (invalid UUID), `404` (cell not found), `409 Conflict` (cell is `Terminated`).

### `POST /cells/:id/restart`

Admin lifecycle action: transitions a non-`Terminated`, non-`Running` cell back to `Idle`.

**Response** `200 OK`: `{ "cell_id": "...", "status": "Idle" }`

**Errors:** `400` (invalid UUID), `404` (cell not found), `409 Conflict` (cell is `Terminated` or `Running`).

### `POST /cells/:id/terminate`

Admin lifecycle action: transitions cell to `Terminated` (irreversible, idempotent).

**Response** `200 OK`: `{ "cell_id": "...", "status": "Terminated" }`

**Errors:** `400` (invalid UUID), `404` (cell not found).

### `POST /cells/:id/action`

Supervisor action from supervisor cell `:id` onto a `target` cell connected by an active `Supervisory` edge.

**Request:**

```json
{ "target": "660f9511-...", "action": "inspect" }
```

Valid `action` values: `"inspect"`, `"restart"`, `"terminate"`.

**Responses** (`200 OK`):
- `inspect`: `{ "cell_id": "...", "status": "...", "role": "...", "module_id": "..." }`
- `restart`: `{ "result": "restarted", "target": "..." }`
- `terminate`: `{ "result": "terminated", "target": "..." }`

**Errors:** `400` (invalid UUID or unknown action), `403` (caller is not `Supervisor` or `Supervisory` edge lacks `can_*` flag), `404` (cell or active `Supervisory` edge not found), `409` (supervisor is `Terminated`/`Suspended`, or `restart` on `Terminated`/`Running` target).

---

## Graph

### `POST /graph/edges`

```json
{
  "from": "550e8400-...",
  "to": "660f9511-...",
  "kind": {
    "type": "message_channel",
    "channels": ["events"],
    "direction": "Unidirectional"
  }
}
```

`kind` variants (`#[serde(tag = "type", rename_all = "snake_case")]`):
- `{"type": "message_channel", "channels": ["..."], "direction": "Unidirectional" | "Bidirectional"}`
- `{"type": "depends_on", "lifecycle_coupled": true | false}` (`to` depends on `from`)
- `{"type": "supervisory", "can_inspect": bool, "can_restart": bool, "can_terminate": bool}`

**Response** `201 Created`: `{ "edge_id": "771a0622-..." }`

**Errors:** `400` (invalid UUID or kind), `404` (`from` or `to` cell not a registered graph node).

### `GET /graph/edges`

**Response** `200 OK`: array of active `Edge` objects (`id`, `from`, `to`, `kind`, `active`).

### `DELETE /graph/edges/:id`

Soft-deletes the edge (`active = false`).

**Response** `204 No Content`

**Errors:** `400` (invalid UUID), `404` (edge not found).

### `GET /graph/cells/:id/neighbors`

**Response** `200 OK`: array of active `Edge` objects where `from == id` or `to == id`.

---

## Messaging

### `POST /messages`

Validates roles (Actuators cannot send; Sensors cannot receive), target liveness (not `Terminated`), active graph route, recipient mailbox capacity, and both sender (`check_channel_send`) and recipient (`check_channel_receive`) policies before enqueuing.

```json
{
  "from": "550e8400-...",
  "to": "660f9511-...",
  "channel": "events",
  "payload": { "action": "login", "user": "alice" }
}
```

**Response** `201 Created`: `{ "message_id": "882b1733-..." }`

**Errors:** `403 Forbidden` (role restriction, missing/inactive route, or channel denied by sender/recipient policy), `404` (sender or recipient not found), `409 Conflict` (sender or recipient is `Terminated`), `429 Too Many Requests` (recipient mailbox at `mailbox_capacity`).

### `GET /cells/:id/mailbox`

Non-destructive peek of queued inbound messages (`MessageSummary[]`).

```json
[
  {
    "message_id": "882b1733-...",
    "from": "550e8400-...",
    "to": "660f9511-...",
    "channel_id": "events",
    "timestamp": "2026-04-09T03:00:00Z"
  }
]
```

---

## Audit & Receipts

### `GET /transitions/:id`

Returns the `AuditRecord` for `transition_id`:

```json
{
  "id": "...",
  "cell_id": "...",
  "transition_id": "...",
  "trace_id": "...",
  "event_type": "TransitionOk",
  "created_at": "2026-04-09T03:00:00Z",
  "prev_record_digest": "...",
  "receipt_digest": "..."
}
```

**Errors:** `400` (invalid UUID), `404` (not found).

### `GET /transitions/:id/receipt`

Returns the unsigned content-addressed `Receipt`:

```json
{
  "transition_id": "...",
  "cell_id": "...",
  "module_id": "...",
  "policy_digest": "...",
  "input_digest": "...",
  "state_before_digest": "...",
  "state_after_digest": "...",
  "output_digest": "...",
  "status": "Ok",
  "message_outcomes": [],
  "timestamp": "2026-04-09T03:00:00Z"
}
```

**Errors:** `400` (invalid UUID), `404` (not found).

### `GET /traces/:trace_id`

Returns `AuditRecord[]` for `trace_id`, ordered ascending by `created_at` (`[]` if none).

---

## Ticks & Tick History

### `POST /tick`

Atomically increments the global epoch and executes all `Idle` cells in canonical topological order (Kahn's algorithm ordered by `CellId` UUID). Drains each cell's mailbox, enforces policies and active failure scenarios, routes emitted messages, applies lifecycle-coupled `DependsOn` suspension on failure, records receipts, and appends a `TickEpochRecord` to tick history.

**Response** `200 OK`:

```json
{
  "epoch": 5,
  "results": [
    { "cell_id": "550e8400-...", "transition_id": "7f3d9a1b-...", "status": "Ok", "skipped": false },
    { "cell_id": "660f9511-...", "transition_id": null, "status": "Skipped", "skipped": true }
  ]
}
```

**Errors:** `409 Conflict` (graph contains a cycle), `423 Locked` (another tick or replay is in progress).

### `GET /tick-history`

Query parameter: `?limit=N` (default `50`, capped at `500`).

**Response** `200 OK`: array of `TickEpochRecord` (`epoch`, `cell_results[]`, `dropped_messages[]`) in ascending epoch order.

---

## Snapshots & Replay

### `POST /snapshots`

Acquires `tick_lock` and captures epoch, cells, cell states, graph nodes, active edges, and mailboxes.

**Response** `201 Created`: `SnapshotMeta` (`id`, `epoch`, `taken_at`, `cell_count`).

### `GET /snapshots`

**Response** `200 OK`: `SnapshotMeta[]`, newest first.

### `GET /snapshots/:id`

**Response** `200 OK`: full `Snapshot` (`id`, `epoch`, `taken_at`, `cells`, `cell_states`, `graph_nodes`, `edges`, `mailboxes`).

**Errors:** `404` (invalid UUID or snapshot not found).

### `POST /snapshots/:id/restore`

Acquires `tick_lock` and rewinds cells, cell states, graph, mailboxes, and epoch to the snapshot.

**Response** `200 OK`: `SnapshotMeta`.

**Errors:** `404` (invalid UUID or snapshot not found).

### `POST /snapshots/:id/fork`

Clones an existing snapshot with a new `SnapshotId` and `taken_at`.

**Response** `201 Created`: `SnapshotMeta`.

### `POST /replay`

Destructively restores `snapshot_id` under `tick_lock` and executes `steps` ticks (`1..=100`, default `1`) with `record_audit = false` (does not append to the audit log).

```json
{ "snapshot_id": "550e8400-...", "steps": 3 }
```

**Response** `200 OK`:

```json
{
  "snapshot_id": "550e8400-...",
  "started_at_epoch": 0,
  "steps_requested": 3,
  "completed_steps": 3,
  "final_epoch": 3,
  "tick_results": [ { "epoch": 1, "results": [ ... ] } ]
}
```

**Errors:** `400` (`steps == 0` or `steps > 100`), `404` (snapshot not found), `423 Locked` (tick/replay already running).

---

## Simulation & Differential Runs

### `POST /simulate`

Non-destructive single-cell dry run comparing the cell's current policy (baseline) against `policy_variant` (`PolicySpec`). Does not mutate state, drain mailboxes, or write audit entries.

```json
{
  "cell_id": "550e8400-...",
  "policy_variant": {
    "memory_limit_bytes": 67108864,
    "time_limit_ms": 5000,
    "fuel_limit": 1000000000,
    "mailbox_capacity": 256,
    "allowed_channels": [],
    "state_permissions": "None",
    "allowed_effects": []
  },
  "steps": 1
}
```

- `steps`: validated `1..=10` (default `1`); simulates all `steps` consecutive epochs against an isolated snapshot of cell state and mailbox without mutating live state or audit records.

**Response** `200 OK`:

```json
{
  "cell_id": "550e8400-...",
  "steps": 1,
  "baseline_status": "Ok",
  "variant_status": "Failed { reason: \"state write forbidden by policy\" }",
  "diff": {
    "dropped_in_variant": ["count"],
    "dropped_in_baseline": [],
    "status_differs": true,
    "message_count_differs": false
  }
}
```

**Errors:** `400` (`steps` outside `1..=10` or invalid spec), `404` (cell not found).

### `POST /diff-run`

Non-destructively restores `snapshot_id` into two isolated in-memory runtime branches (enforcing state write policy, `StateWriteGuard`, roles, graph routing, channel policies, rate limits, `MailboxFlood`, and bounded mailboxes), runs `steps` (`1..=20`) ticks on baseline (unmodified) and variant (with optional registered `scenario_ids` and per-cell `policy_overrides`), and returns per-epoch diffs.

```json
{
  "snapshot_id": "550e8400-...",
  "steps": 3,
  "variant": {
    "scenario_ids": [],
    "policy_overrides": {}
  }
}
```

**Response** `200 OK`: `{ "baseline_epochs": [...], "variant_epochs": [...], "epoch_diffs": [{ "epoch": 1, "cells_differing": [...], "messages_dropped_baseline": 0, "messages_dropped_variant": 0 }] }`

**Errors:** `400` (`steps` outside `1..=20`, invalid UUIDs), `404` (snapshot, scenario, or override cell not found), `409 Conflict` (graph has a cycle).

---

## Failure Scenarios

### `POST /scenarios`

Register a failure scenario injected into subsequent ticks (tagged by `"kind"`):

| Variant | Fields & validation |
|---|---|
| `MessageDrop` | `cell_id: UUID \| null`, `channel_id: string \| null` (`null` = wildcard) |
| `CellFault` | `cell_id: UUID`, `remaining_ticks: u32` (`>= 1`; auto-removed at 0) |
| `CellSuspend` | `cell_id: UUID`, `remaining_ticks: u32` (`>= 1`; recovers to `Idle` at 0 unless `Terminated`) |
| `MailboxFlood` | `cell_id: UUID`, `channel_id: string`, `count: u32` (`1..=10000`; one-shot) |
| `FuelReduction` | `cell_id: UUID`, `factor: f64` (finite, `0.0..=1.0`) |

**Response** `201 Created`: `RegisteredScenario` (`id`, `scenario`, `created_epoch`).

**Errors:** `400 Bad Request` (invalid parameters).

### `GET /scenarios`

**Response** `200 OK`: `RegisteredScenario[]`.

### `GET /scenarios/:id`

**Response** `200 OK`: `RegisteredScenario`. **Errors:** `400`, `404`.

### `DELETE /scenarios/:id`

**Response** `204 No Content`. **Errors:** `400`, `404`.

---

## Invariants

### `POST /invariants`

```json
{
  "name": "worker-alive",
  "kind": { "kind": "CellNotTerminated", "cell_id": "550e8400-..." }
}
```

`kind` variants (`#[serde(tag = "kind")]`):
- `{"kind": "NoDroppedMessages", "cell_id": UUID | null, "channel_id": string | null}` (checked against `tick_history`)
- `{"kind": "StateKeyEquals", "cell_id": UUID, "key": "...", "expected_value": <json>}` (checked against current `state_store`)
- `{"kind": "CellNotTerminated", "cell_id": UUID}` (checked against current `cell_registry`)

**Response** `201 Created`: `RegisteredInvariant` (`id`, `name`, `kind`, `created_epoch`).

### `GET /invariants`

**Response** `200 OK`: `RegisteredInvariant[]`.

### `GET /invariants/:id`

**Response** `200 OK`: `RegisteredInvariant`. **Errors:** `400`, `404`.

### `DELETE /invariants/:id`

**Response** `204 No Content`. **Errors:** `400`, `404`.

### `POST /invariants/:id/check`

**Response** `200 OK`:

```json
{
  "invariant_id": "...",
  "pass": true,
  "violations": []
}
```

**Errors:** `400` (invalid UUID), `404` (invariant or referenced cell not found).

---

## Visual Flight Recorder

### `GET /recorder`

Serves the embedded HTML/JS Visual Flight Recorder dashboard (`text/html`), visualizing cells, edges, mailboxes, state revision playback, and tick epoch logs. Includes an optional Bearer token input (stored in `sessionStorage`) for triggering `POST /tick` against an authenticated server.

---

## Error response shape

All handler errors return:

```json
{ "error": "module abc123 not found" }
```

| HTTP Status | Meaning |
|---|---|
| `400 Bad Request` | Invalid UUID, malformed JSON/base64, empty/invalid WASM, determinism contract rejection, or invalid parameters |
| `401 Unauthorized` | Missing or invalid bearer token on a mutation route |
| `403 Forbidden` | Graph route denied, role restriction violated, channel denied by policy, or missing supervisory permission |
| `404 Not Found` | Cell, module, edge, audit record, receipt, snapshot, scenario, or invariant not found |
| `409 Conflict` | Cell not `Idle`, invalid lifecycle transition (`Terminated`/`Running`), revision conflict, or cyclic graph |
| `423 Locked` | Concurrent `/tick` or `/replay` already holds `tick_lock` |
| `429 Too Many Requests` | Recipient mailbox is at `mailbox_capacity` |
| `500 Internal Server Error` | Unexpected storage or runtime host error |
