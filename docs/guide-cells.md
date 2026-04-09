# Cells Guide

A **cell** is the atomic unit of computation in Azulejos. Each cell wraps a WASM module,
holds a mutable state document, is governed by an immutable policy, and plays a declared
role in the graph topology.

---

## Cell lifecycle

```
            create_cell
                │
                ▼
            [ Idle ] ◄──────────────────────────┐
                │                               │
        invoke or tick                          │ commit ok / limit exceeded
                │                               │
                ▼                               │
           [ Running ]──────────────────────────┘
                │
                ├── status: Ok        → commit state patch, reset to Idle
                ├── status: LimitExceeded → discard patch, reset to Idle
                ├── status: Panicked  → discard patch, mark Failed
                └── status: Failed    → discard patch, mark Failed
```

Only `Idle` cells participate in a tick. `Running`, `Suspended`, `Failed`, and
`Terminated` cells are skipped and appear in the tick response with `skipped: true`.

---

## CreateCellRequest

```json
{
  "module_id": "<sha256-hex>",
  "policy": { … },
  "role": "Worker",
  "initial_state": {
    "count": 0,
    "name": "alpha"
  }
}
```

| Field | Type | Required | Notes |
|-------|------|----------|-------|
| `module_id` | string | ✅ | SHA-256 of WASM bytes; must be uploaded first via `POST /modules` |
| `policy` | Policy | ✅ | Immutable for cell's lifetime; digest must be valid (see below) |
| `role` | NodeRole | ✅ | `Worker`, `Supervisor`, `Gateway`, `Sensor`, or `Actuator` |
| `initial_state` | `{ [key]: StateValue } \| null` | ✗ | Applied as `set` ops at revision 0 |

If `initial_state` is provided, the state store commits revision 1 immediately —
before the first tick or invoke.

---

## NodeRole

The role declares a cell's **intent** in the graph topology.
The runtime does not mechanically enforce roles today, but they convey important
semantic constraints and are used by supervisory edge logic.

| Role | Intent | Typical edge types |
|------|--------|-------------------|
| `Worker` | General computation | `MessageChannel` in/out |
| `Supervisor` | Manages lifecycle of other cells | `Supervisory` (can restart, terminate) |
| `Gateway` | Receives inbound events/invocations | `MessageChannel` out only |
| `Sensor` | Read-only observer; emits data, never receives commands | `MessageChannel` out only |
| `Actuator` | Write-only effector; receives commands, never emits data | `MessageChannel` in only |

```json
{ "role": "Worker" }
{ "role": "Gateway" }
```

---

## Policy

Policy is the **immutable contract** governing a cell's resource use and permissions.
It is content-addressed: the `digest` field is the SHA-256 of the constraint fields.

```json
{
  "id": "a3f8c2d1...",
  "memory_limit_bytes": 67108864,
  "time_limit_ms": 5000,
  "fuel_limit": 1000000000,
  "mailbox_capacity": 256,
  "allowed_channels": ["ping", "pong"],
  "state_permissions": "ReadWrite",
  "allowed_effects": [],
  "digest": "a3f8c2d1..."
}
```

### Field reference

| Field | Default | Description |
|-------|---------|-------------|
| `memory_limit_bytes` | 67,108,864 (64 MiB) | Maximum linear memory growth. `memory.grow` returning -1 when exceeded. |
| `time_limit_ms` | 5,000 | Wall-clock timeout. Transition cancelled → `LimitExceeded { Time }`. |
| `fuel_limit` | 1,000,000,000 | wasmtime instruction budget. Trap → `LimitExceeded { Fuel }`. |
| `mailbox_capacity` | 256 | Max queued inbound messages. Senders get an error when full. |
| `allowed_channels` | `[]` | Named channels this cell may send/receive on. Empty = no messaging permitted. |
| `state_permissions` | `ReadWrite` | `None`, `Read`, or `ReadWrite`. Read-only cells cannot commit state patches. |
| `allowed_effects` | `[]` | Future: declared side-effect kinds (`Log`, `Metric`, `ExternalHttp`). |

### Policy::default_worker() (Rust)

The simplest way to build a valid policy in Rust:

```rust
use azulejos_core::policy::Policy;

let policy = Policy::default_worker()?;
// memory: 64 MiB, time: 5 s, fuel: 1B, mailbox: 256
// channels: [], permissions: ReadWrite, effects: []
```

### Custom policy

```rust
use azulejos_core::policy::{Policy, PolicySpec, StatePermissions};
use azulejos_core::ids::ChannelId;

let policy = Policy::new(PolicySpec {
    memory_limit_bytes: 16 * 1024 * 1024, // 16 MiB
    time_limit_ms: 1_000,
    fuel_limit: 100_000_000,
    mailbox_capacity: 64,
    allowed_channels: vec![ChannelId("events".into())],
    state_permissions: StatePermissions::ReadWrite,
    allowed_effects: vec![],
})?;
```

### Verifying a policy digest

The `digest` is `SHA-256(canonical_json(PolicySpec))` where `PolicySpec`
contains exactly the constraint fields (no `id`, no `digest`).

```rust
let spec = policy.spec();  // strips id + digest
let recomputed = ContentDigest::of_json(&spec)?;
assert_eq!(policy.digest, recomputed);
```

An external verifier can do the same from the receipt's `policy_digest` field —
see [guide-state.md](./guide-state.md#verifying-a-receipt).

---

## Invoking a cell directly

`POST /cells/:id/invoke` executes the cell's WASM module immediately,
outside of a tick cycle.

```bash
# No payload
curl -s -X POST http://localhost:7777/cells/550e8400-.../invoke

# With base64-encoded payload
curl -s -X POST http://localhost:7777/cells/550e8400-.../invoke \
  -H "Content-Type: application/json" \
  -d '{"payload": "SGVsbG8gY2VsbA=="}'
```

Response:

```json
{
  "transition": {
    "transition_id": "7f3d9a1b-...",
    "cell_id": "550e8400-...",
    "module_id": "a3f8c2d1...",
    "status": "Ok",
    "state_patch": { "ops": [{ "op": "increment", "key": "count", "delta": 1 }] },
    "emitted": [],
    "logs": [{ "level": "Info", "message": "counted", … }],
    "duration_ns": 183000
  },
  "receipt": {
    "transition_id": "7f3d9a1b-...",
    "state_before_digest": "...",
    "state_after_digest": "...",
    "status": "Ok",
    …
  }
}
```

`invoke` vs `tick`:

| | `POST /cells/:id/invoke` | `POST /tick` |
|---|---|---|
| Triggers | One cell | All Idle cells |
| Sets `tick_epoch` in WasmInput | ✗ | ✅ |
| Execution order | Immediate | Topological (sources first) |
| Advances global epoch | ✗ | ✅ |
| Returns | `{ transition, receipt }` | `{ epoch, results[] }` |

---

## Execution guarantees

- **Isolation:** Each transition gets a fresh WASM instance. No shared mutable globals.
- **Atomicity:** State patch commits before the cell returns to Idle. Concurrent invokes are rejected with `409 Conflict`.
- **No partial commits:** A `LimitExceeded` or `Panicked` transition discards the patch entirely.
- **Audit trail:** Every executed transition (success or failure) is recorded via `GET /transitions/:id`.

---

## See also

- [guide-wasm-modules.md](./guide-wasm-modules.md) — Writing the WASM module the cell runs
- [guide-topologies.md](./guide-topologies.md) — Connecting cells with edges
- [guide-state.md](./guide-state.md) — State document structure and patch semantics
- [api-reference.md](./api-reference.md) — Full endpoint reference
