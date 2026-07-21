# API Reference

Complete reference for the Azulejos control-plane HTTP API.

**Base URL:** `http://localhost:7777` (default; set `PORT` env var to override)

---

## Authentication

State-changing endpoints require a bearer token when the router is configured
with mutation auth (the `azulejos` control-plane binary enforces this).

Provide the token as:

```http
Authorization: Bearer <AZULEJOS_AUTH_TOKEN>
```

Unauthenticated or invalid token requests to protected mutation routes return
`401 Unauthorized` with `WWW-Authenticate: Bearer`.

---

## Modules

### POST /modules

Upload a WASM module. The module ID is the SHA-256 of the bytes (content-addressed).

**Request**

```
POST /modules
Content-Type: application/wasm
Body: <raw WASM bytes>
```

```bash
curl -s -X POST http://localhost:7777/modules \
  --data-binary @counter.wasm \
  -H "Content-Type: application/wasm"
```

**Response** `201 Created`

```json
{ "module_id": "a3f8c2d1e9b7..." }
```

**Errors**

| Status | Condition |
|--------|-----------|
| `400` | Empty body; invalid WASM; or module violates the replay contract (e.g. WASI imports) |

---

### GET /modules/:id

Check whether a module exists.

```bash
curl -s http://localhost:7777/modules/a3f8c2d1e9b7...
```

**Response** `200 OK`

```json
{ "module_id": "a3f8c2d1e9b7...", "exists": true }
```

---

## Cells

### POST /cells

Create a new cell.

**Request**

```json
{
  "module_id": "a3f8c2d1...",
  "policy": {
    "id": "b9e4f2c8...",
    "memory_limit_bytes": 67108864,
    "time_limit_ms": 5000,
    "fuel_limit": 1000000000,
    "mailbox_capacity": 256,
    "allowed_channels": [],
    "state_permissions": "ReadWrite",
    "allowed_effects": [],
    "digest": "b9e4f2c8..."
  },
  "role": "Worker",
  "initial_state": {
    "count": 0
  }
}
```

| Field | Required | Description |
|-------|----------|-------------|
| `module_id` | ✅ | SHA-256 of uploaded WASM bytes |
| `policy` | ✅ | Execution constraints; `digest` must be `SHA-256(PolicySpec)` |
| `role` | ✅ | `Worker` \| `Supervisor` \| `Gateway` \| `Sensor` \| `Actuator` |
| `initial_state` | ✗ | `{ [key]: StateValue }` — committed at revision 1 before first tick |

**Response** `201 Created`

```json
{ "cell_id": "550e8400-e29b-41d4-a716-446655440000" }
```

**Errors**

| Status | Condition |
|--------|-----------|
| `404` | `module_id` not found |
| `400` | Malformed request body |

---

### GET /cells

List all registered cells.

```bash
curl -s http://localhost:7777/cells
```

**Response** `200 OK`

```json
[
  {
    "id": "550e8400-...",
    "module_id": "a3f8c2d1...",
    "role": "Worker",
    "status": "Idle"
  }
]
```

---

### GET /cells/:id

Get full cell details including policy.

```bash
curl -s http://localhost:7777/cells/550e8400-...
```

**Response** `200 OK`

```json
{
  "id": "550e8400-...",
  "module_id": "a3f8c2d1...",
  "policy": { … },
  "role": "Worker",
  "status": "Idle"
}
```

**Errors**

| Status | Condition |
|--------|-----------|
| `404` | Cell not found |
| `400` | Invalid UUID |

---

### POST /cells/:id/invoke

Execute a cell's WASM module immediately (outside tick cycle).

**Request** (body optional)

```bash
# No payload
curl -s -X POST http://localhost:7777/cells/550e8400-.../invoke

# With base64 payload
curl -s -X POST http://localhost:7777/cells/550e8400-.../invoke \
  -H "Content-Type: application/json" \
  -d '{"payload": "SGVsbG8="}'
```

| Field | Required | Description |
|-------|----------|-------------|
| `payload` | ✗ | Base64-encoded bytes passed to WASM as `WasmInput.payload` |

**Response** `200 OK`

```json
{
  "transition": {
    "transition_id": "7f3d9a1b-...",
    "cell_id": "550e8400-...",
    "module_id": "a3f8c2d1...",
    "trace_id": "c9d2e1f0-...",
    "state_patch": {
      "ops": [{ "op": "increment", "key": "count", "delta": 1 }]
    },
    "emitted": [],
    "status": "Ok",
    "logs": [{ "level": "Info", "message": "counted", "fields": {}, "timestamp": "…" }],
    "duration_ns": 183000,
    "state_before_digest": "e3b0c442...",
    "state_after_digest": "9f86d081..."
  },
  "receipt": {
    "transition_id": "7f3d9a1b-...",
    "cell_id": "550e8400-...",
    "module_id": "a3f8c2d1...",
    "policy_digest": "b9e4f2c8...",
    "input_digest": "...",
    "state_before_digest": "e3b0c442...",
    "state_after_digest": "9f86d081...",
    "output_digest": "...",
    "status": "Ok",
    "message_outcomes": [],
    "timestamp": "2026-04-09T03:00:00Z"
  }
}
```

**Transition status values**

| Value | Meaning |
|-------|---------|
| `Ok` | WASM ran successfully; state patch committed |
| `Failed { reason }` | WASM returned a failure condition |
| `Panicked { trap }` | wasmtime trap (e.g. out-of-bounds memory access) |
| `LimitExceeded { limit: Fuel }` | Instruction budget exhausted |
| `LimitExceeded { limit: Time }` | Wall-clock timeout exceeded |
| `Conflict { expected, actual }` | Optimistic lock revision mismatch |

**Errors**

| Status | Condition |
|--------|-----------|
| `409 Conflict` | Cell is not Idle (already Running) |
| `404` | Cell not found |
| `400` | Invalid UUID or malformed base64 |

---

## Graph

### POST /graph/edges

Add a directed edge between two cells.

**Request**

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

**EdgeKind variants**

```json
// MessageChannel
{
  "type": "message_channel",
  "channels": ["chan-a", "chan-b"],
  "direction": "Unidirectional"
}

// DependsOn
{
  "type": "depends_on",
  "lifecycle_coupled": true
}

// Supervisory
{
  "type": "supervisory",
  "can_inspect": true,
  "can_restart": true,
  "can_terminate": false
}
```

**Response** `201 Created`

```json
{ "edge_id": "771a0622-..." }
```

**Errors**

| Status | Condition |
|--------|-----------|
| `400` | Invalid cell UUID or malformed kind |

---

### GET /graph/edges

List all active edges.

```bash
curl -s http://localhost:7777/graph/edges
```

**Response** `200 OK`

```json
[
  {
    "id": "771a0622-...",
    "from": "550e8400-...",
    "to": "660f9511-...",
    "kind": { "type": "message_channel", "channels": ["events"], "direction": "Unidirectional" },
    "active": true
  }
]
```

---

### DELETE /graph/edges/:id

Soft-delete an edge (marks `active: false`). In-flight messages remain auditable.

```bash
curl -s -X DELETE http://localhost:7777/graph/edges/771a0622-...
```

**Response** `204 No Content`

**Errors**

| Status | Condition |
|--------|-----------|
| `404` | Edge not found |
| `400` | Invalid UUID |

---

### GET /graph/cells/:id/neighbors

Get all active edges (in and out) for a cell.

```bash
curl -s http://localhost:7777/graph/cells/550e8400-.../neighbors
```

**Response** `200 OK` — array of `Edge` objects (same schema as `GET /graph/edges`).

---

## Messaging

### POST /messages

Publish a message from one cell to another on a named channel.
The route is validated against the graph before the message is queued.

**Request**

```json
{
  "from": "550e8400-...",
  "to": "660f9511-...",
  "channel": "events",
  "payload": { "action": "login", "user": "alice" }
}
```

**Response** `201 Created`

```json
{ "message_id": "882b1733-..." }
```

**Errors**

| Status | Condition |
|--------|-----------|
| `403` | No active MessageChannel edge, channel not in edge list, or direction mismatch |
| `503` | Recipient mailbox is full (`mailbox_capacity` reached) |
| `404` | Sender or recipient cell not found |

---

### GET /cells/:id/mailbox

Get the queued inbound messages for a cell (lightweight summaries).

```bash
curl -s http://localhost:7777/cells/660f9511-.../mailbox
```

**Response** `200 OK`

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

## Audit / trust

### GET /transitions/:id

Get the full audit record for a transition.

```bash
curl -s http://localhost:7777/transitions/7f3d9a1b-...
```

**Response** `200 OK` — `AuditRecord` containing `TransitionResult`, receipt link,
cell/module IDs, and timestamps.

---

### GET /transitions/:id/receipt

Get the verifiable receipt for a transition.

```bash
curl -s http://localhost:7777/transitions/7f3d9a1b-.../receipt
```

**Response** `200 OK`

```json
{
  "transition_id": "7f3d9a1b-...",
  "cell_id": "550e8400-...",
  "module_id": "a3f8c2d1...",
  "policy_digest": "b9e4f2c8...",
  "input_digest": "...",
  "state_before_digest": "e3b0c442...",
  "state_after_digest": "9f86d081...",
  "output_digest": "...",
  "status": "Ok",
  "message_outcomes": [],
  "timestamp": "2026-04-09T03:00:00Z"
}
```

See [guide-state.md — Verifying a receipt](./guide-state.md#verifying-a-receipt-externally)
for a step-by-step digest verification walkthrough.

---

### GET /traces/:trace_id

Get all audit records belonging to a trace (parent/child transition chain).

```bash
curl -s http://localhost:7777/traces/c9d2e1f0-...
```

**Response** `200 OK` — array of `AuditRecord`, ordered by creation time.

---

## Tick

### POST /tick

Advance the global epoch by one. Executes all `Idle` cells in topological order
(sources before sinks).

```bash
curl -s -X POST http://localhost:7777/tick
```

**Response** `200 OK`

```json
{
  "epoch": 5,
  "results": [
    {
      "cell_id": "550e8400-...",
      "transition_id": "7f3d9a1b-...",
      "status": "Ok",
      "skipped": false
    },
    {
      "cell_id": "660f9511-...",
      "transition_id": null,
      "status": "Skipped",
      "skipped": true
    }
  ]
}
```

| Field | Description |
|-------|-------------|
| `epoch` | The epoch that was just executed (1-based) |
| `results[].cell_id` | Cell UUID |
| `results[].transition_id` | Null when cell was skipped |
| `results[].status` | `Ok`, `Skipped`, `Failed: …`, `CommitFailed: …`, or `Error: …` |
| `results[].skipped` | True if cell was not Idle at tick time |

**Errors**

| Status | Condition |
|--------|-----------|
| `409 Conflict` | Graph contains a cycle (tick requires a DAG) |
| `423 Locked` | Another tick is already in progress |

---

## State

### GET /cells/:id/state

Returns the cell's current state document: `revision`, key/value `data`, content `digest`, timestamps, and last writer `transition_id`.

**Response** `200 OK`

```json
{
  "cell_id": "550e8400-e29b-41d4-a716-446655440000",
  "revision": 3,
  "data": { "counter": 2 },
  "digest": "…",
  "updated_at": "…",
  "updated_by": "…"
}
```

**Errors**

| Status | Condition |
|--------|-----------|
| `404` | Unknown cell ID or invalid UUID |

---

### GET /cells/:id/state/history

Returns the persisted revision history (`StateRevision` entries: patch, digests, transition id, timestamp). The in-memory state store used in some examples returns an empty array; the SQLite-backed store returns one row per successful commit.

**Response** `200 OK`

```json
[
  {
    "cell_id": "550e8400-…",
    "revision": 1,
    "patch": { "ops": [ … ] },
    "transition_id": "…",
    "digest_before": "…",
    "digest_after": "…",
    "created_at": "…"
  }
]
```

**Errors**

| Status | Condition |
|--------|-----------|
| `404` | Unknown cell ID or invalid UUID |

---

## Snapshots and replay

### POST /snapshots

Capture a point-in-time snapshot of the full runtime state (epoch, cells, state,
graph, and mailboxes).

### GET /snapshots

List stored snapshots (newest first).

### GET /snapshots/:id

Get a full snapshot payload by ID.

### POST /snapshots/:id/restore

Restore runtime state from a snapshot.

### POST /snapshots/:id/fork

Clone a snapshot into a new snapshot ID (same epoch and payload, fresh ID/timestamp).

### POST /replay

Destructively restore a snapshot, then execute N tick steps from that point.

**Errors**

| Status | Condition |
|--------|-----------|
| `400` | `steps` is 0 or above max (100) |
| `404` | Snapshot not found |
| `423` | Another tick/replay is already in progress |

---

## Failure scenarios

### POST /scenarios

Register a controlled failure scenario for tick execution.

Supported variants:

| Variant | Description |
|---------|-------------|
| `CellFault` | Skip execution for the target cell for `remaining_ticks` ticks |
| `CellSuspend` | Suspend the target cell for `remaining_ticks` ticks, then let it recover |
| `MailboxFlood` | Inject `count` synthetic messages into the target mailbox at tick start |
| `MessageDrop` | Drop emitted messages matching the cell/channel selector |
| `FuelReduction` | Reduce a cell's fuel limit by `factor` during tick execution |

**Errors**

| Status | Condition |
|--------|-----------|
| `404` | Unknown scenario id / invalid UUID |

---

## Common error response shape

All error responses use a consistent JSON body:

```json
{
  "error": "module abc123 not found",
  "status": 404
}
```

| HTTP Status | Meaning |
|------------|---------|
| `400 Bad Request` | Invalid input (UUID parse failure, malformed JSON, empty body, invalid WASM, determinism check failure) |
| `403 Forbidden` | Message route not permitted by graph |
| `404 Not Found` | Resource does not exist |
| `409 Conflict` | Cell not Idle, optimistic lock failure, or cyclic graph |
| `423 Locked` | Concurrent tick in progress |
| `500 Internal Server Error` | Unexpected host error (logged server-side) |
| `503 Service Unavailable` | Mailbox full |
