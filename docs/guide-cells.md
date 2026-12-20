# Cells Guide

A **cell** is the atomic unit of computation in Azulejos. Each cell binds a content-addressed WASM module (`ModuleId`), a versioned local state document (`CellState`), a `Policy`, a `NodeRole`, and a `CellStatus`.

---

## Cell lifecycle

```text
          POST /cells
               │
               ▼
          [ Idle ] ◄──────────────────────────────────┐
            │   ▲                                     │
            │   │ POST /cells/:id/restart             │ transition finishes
            │   │ (from Suspended or Failed)          │ (Ok, Failed, Panicked,
            │   │                                     │  or LimitExceeded)
   invoke   │   │                                     │
   or tick  ▼   │                                     │
        [ Running ] ──────────────────────────────────┘
            │
            ├── POST /cells/:id/suspend  ──► [ Suspended ]
            │   (or DependsOn lifecycle_coupled failure / CellSuspend scenario)
            │
            └── POST /cells/:id/terminate ─► [ Terminated ]  (terminal, irreversible)
```

- On `POST /cells/:id/invoke` and `POST /tick`, a cell is atomically claimed `Idle → Running` via `CellRegistry::try_claim_running` (preventing concurrent transitions on the same cell) and reset back to `Idle` once the transition and state commit finish (even if the transition returned `Failed`, `Panicked`, or `LimitExceeded`).
- Only `Idle` cells participate in `POST /tick`; `Running`, `Suspended`, `Failed`, and `Terminated` cells are skipped (`skipped: true`).
- `Terminated` is terminal: `restart` and `suspend` return `409 Conflict`, `POST /messages` targeting it returns `409 Conflict`, and `terminate` itself is idempotent (`200 OK`).

---

## `CreateCellRequest`

```json
{
  "module_id": "<sha256-hex>",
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
  "initial_state": {
    "count": 0,
    "name": "alpha"
  }
}
```

| Field | Type | Required | Notes |
|---|---|---|---|
| `module_id` | string | Yes | SHA-256 hex of uploaded WASM bytes (`POST /modules` first) |
| `policy` | `Policy` | Yes | Server recomputes `id` and `digest` canonically from `PolicySpec` |
| `role` | `NodeRole` | Yes | `Worker`, `Supervisor`, `Gateway`, `Sensor`, or `Actuator` |
| `initial_state` | `BTreeMap<String, StateValue> \| null` | No | Applied as `set` ops, committing revision 1 immediately |

---

## `NodeRole` enforcement

Roles are mechanically enforced by the control plane:

| Role | Default policy helper | Mechanical enforcement in v0 |
|---|---|---|
| `Worker` | `Policy::default_worker()` | General computation; can send and receive |
| `Supervisor` | `Policy::default_supervisor()` (`Read` state, 32 MiB, 2 s) | Authorized to call `POST /cells/:id/action` (`inspect`, `restart`, `terminate`) over active `Supervisory` edges |
| `Gateway` | `Policy::default_gateway()` (mailbox 1024) | High-capacity mailbox default for inbound fan-out |
| `Sensor` | `Policy::default_sensor()` (mailbox 0, 32 MiB, 2 s) | **Cannot receive messages:** `POST /messages` to a `Sensor` returns `403 Forbidden`; emitted tick messages targeting a `Sensor` are dropped (`RouteRejected`) |
| `Actuator` | `Policy::default_actuator()` (mailbox 512) | **Cannot send messages:** `POST /messages` from an `Actuator` returns `403 Forbidden`; emitted tick messages from an `Actuator` are dropped (`PolicyDenied`) |

Use `Policy::default_for_role(&role)` in Rust to obtain the canonical default for any `NodeRole`.

---

## `Policy` & `PolicySpec`

A cell's policy is content-addressed (`digest = SHA-256(JSON(PolicySpec))`). Policies can be inspected via `GET /cells/:id/policy` and replaced via `PUT /cells/:id/policy` (accepting a `PolicySpec`); historical receipts retain the `policy_digest` active when they ran.

### Constraint fields (`PolicySpec`)

| Field | Worker default | Description |
|---|---|---|
| `memory_limit_bytes` | `67_108_864` (64 MiB) | Max linear memory budget across memories (`ResourceLimiter`) |
| `time_limit_ms` | `5_000` | Wall-clock execution limit via Wasmtime epoch interruption |
| `fuel_limit` | `1_000_000_000` | Wasmtime instruction budget (`OutOfFuel` trap → `LimitExceeded { Fuel }`) |
| `mailbox_capacity` | `256` | Max queued inbound messages (`429` on `POST /messages`; `DropReason::MailboxFull` on tick) |
| `allowed_channels` | `[]` | **Empty = permissive default** (all graph-connected channels allowed). Non-empty = explicit allowlist. |
| `state_permissions` | `ReadWrite` | Global state permission (`None`, `Read`, `ReadWrite`). Enforced on both `POST /tick` and `POST /cells/:id/invoke`. |
| `allowed_effects` | `[]` | Declared effect kinds (`Log`, `Metric`, `ExternalHttp`) |
| `rules` | `[]` | Optional `PolicyRule[]`: `channel_rate_limit`, `state_write_guard`, `channel_allow`, `channel_deny` |
| `channel_capabilities` | `[]` | Optional per-channel `{ channel_id, can_send, can_receive }` overrides (highest precedence for listed channels) |
| `state_key_permissions` | `[]` | Optional per-key `{ key, permission }` overrides (evaluated before `state_permissions`) |

### Channel permission precedence (`crates/policy/src/engine.rs`)

1. `PolicyRule::ChannelDeny { channel }` — explicit deny overrides capabilities and allows
2. Matching entries in `channel_capabilities` (`can_send` / `can_receive`) — combined with logical AND (deny wins across duplicates)
3. `PolicyRule::ChannelAllow { channel }` — explicit allow
4. `allowed_channels` — empty allows all; non-empty requires membership

### `StateWriteGuard` semantics

`PolicyRule::StateWriteGuard { key, max_value }` is evaluated **post-patch** (`policy::engine::check_state_patch`): a patch is rejected if the resulting value of `key` is an `Int > max_value` or a non-`Int` type, while `Delete` and decrements back into range are permitted.

### Custom policy in Rust

```rust
use azulejos_core::ids::ChannelId;
use azulejos_core::policy::{Policy, PolicyRule, PolicySpec, StatePermissions};

let policy = Policy::new(PolicySpec {
    memory_limit_bytes: 16 * 1024 * 1024,
    time_limit_ms: 1_000,
    fuel_limit: 100_000_000,
    mailbox_capacity: 64,
    allowed_channels: vec![ChannelId("events".into())],
    state_permissions: StatePermissions::ReadWrite,
    allowed_effects: vec![],
    rules: vec![PolicyRule::StateWriteGuard {
        key: "count".into(),
        max_value: 100,
    }],
    channel_capabilities: vec![],
    state_key_permissions: vec![],
})?;
```

---

## Direct invocation vs tick

| Property | `POST /cells/:id/invoke` | `POST /tick` |
|---|---|---|
| Scope | Single cell | All `Idle` cells in canonical topological order |
| Sets `WasmInput.payload` | Base64 request payload (if non-empty) | `null` |
| Sets `WasmInput.tick_epoch` | Omitted | Current epoch (`1`-based) |
| Drains mailbox into `WasmInput.messages` | No | Yes |
| Routes `WasmOutput.messages` | No (recorded in `output_digest` only) | Yes (validated against graph, roles, policy, rate limits, scenarios) |
| Enforces state write permissions & `StateWriteGuard` | Yes | Yes |
| Advances global epoch | No | Yes |
| Returns | `{ transition, receipt }` | `{ epoch, results[] }` |

---

## See also

- [guide-wasm-modules.md](./guide-wasm-modules.md) — WASM ABI and limits
- [guide-topologies.md](./guide-topologies.md) — Edges, roles, and route validation
- [guide-state.md](./guide-state.md) — State documents, patches, and receipt verification
- [api-reference.md](./api-reference.md) — Complete HTTP endpoint reference
