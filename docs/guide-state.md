# State Guide

Each cell owns a versioned, content-addressed state document: `BTreeMap<String, StateValue>`. This guide covers value types, patch operations, optimistic concurrency, revision history, and external receipt verification.

---

## `StateValue`

`StateValue` is serialized as untagged JSON (`crates/azulejos-core/src/state.rs`):

| Rust variant | JSON example | Deserialization notes |
|---|---|---|
| `Bool(bool)` | `true` / `false` | Checked before `Int` |
| `Int(i64)` | `42`, `-7` | Checked before `Float` |
| `Float(f64)` | `3.14`, `1e10` | Matches remaining JSON numbers; non-finite values (`NaN`, `±Infinity`) are rejected and `-0.0` is normalized to `0.0` |
| `Text(String)` | `"hello"` | UTF-8 string (use base64 for raw bytes) |
| `List(Vec<StateValue>)` | `[1, "a", true]` | Heterogeneous |
| `Map(BTreeMap<String, StateValue>)` | `{"x": 1, "y": 2}` | Sorted keys (`BTreeMap`) |

There is **no `Null` variant**. Use `PatchOp::Delete` to remove a key.

---

## Canonical serialization (`BTreeMap`)

Both `CellState.data` and `StateValue::Map` use `BTreeMap<String, StateValue>` rather than `HashMap`. Because `serde_json` emits `BTreeMap` entries in deterministic lexicographical key order with compact formatting (no whitespace), `ContentDigest::of_json(&data)` produces a reproducible SHA-256 across runs.

---

## `CellState` (`GET /cells/:id/state`)

```json
{
  "cell_id": "550e8400-e29b-41d4-a716-446655440000",
  "revision": 5,
  "data": { "count": 42, "name": "alpha" },
  "digest": "...",
  "updated_at": "2026-04-09T03:00:00Z",
  "updated_by": "7f3d9a1b-..."
}
```

- `revision`: starts at `0` for an empty cell; increments by `1` on every committed patch (including `initial_state` at cell creation).
- `digest`: `SHA-256(compact_sorted_json(data))`. Empty map `{}` has digest `44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a`.

---

## `PatchOp`

WASM transitions emit `StatePatch { ops: Vec<PatchOp> }` (`#[serde(tag = "op", rename_all = "snake_case")]`):

| Op | JSON | Semantics |
|---|---|---|
| `set` | `{"op": "set", "key": "name", "value": "alice"}` | Insert or replace key with any `StateValue` |
| `delete` | `{"op": "delete", "key": "temp"}` | Remove key (no-op if absent) |
| `increment` | `{"op": "increment", "key": "count", "delta": 1}` | Checked `i64` addition (absent key defaults to `0`). Non-`Int` key or `i64` overflow aborts commit atomically. |
| `append` | `{"op": "append", "key": "events", "value": "tick"}` | Append to `List` (absent key defaults to `[]`). Non-`List` key aborts commit atomically. |

Before committing, both `POST /cells/:id/invoke` and `POST /tick` verify `state_permissions`, `state_key_permissions`, and `PolicyRule::StateWriteGuard`. If any op is forbidden, the patch is discarded and the transition records `TransitionStatus::Failed { reason }`.

If a patch op fails at commit time (e.g., `increment` on a `Text` value or integer overflow), the transaction is rolled back atomically (no partial mutation) and the endpoint returns HTTP `500` on invoke or `CommitFailed: ...` in `POST /tick`.

---

## Optimistic concurrency

`StateStore::commit` runs inside a `BEGIN IMMEDIATE` SQLite transaction (or write lock in `InMemoryStateStore`) and verifies `stored_revision == expected_revision`. A mismatch returns `AzulejosError::RevisionConflict` (`409 Conflict` on HTTP).

---

## State revision history (`GET /cells/:id/state/history`)

With `SqliteStateStore` (used by `control-plane` and `azulejos-mcp`), every committed patch appends a row to `state_revisions`. `GET /cells/:id/state/history` returns all `StateRevision` records in ascending `revision` order (`[]` for `InMemoryStateStore`):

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

After `POST /snapshots/:id/restore`, each restored cell with `revision > 0` has a single synthetic revision record capturing its restored revision and digest with an empty patch (`{"ops":[]}`).

---

## Verifying a receipt externally

Receipts (`GET /transitions/:id/receipt`) are **unsigned in v0**, but every digest is independently verifiable:

### 1. Verify `policy_digest`

`PolicySpec` is serialized by `serde_json` in **struct field declaration order** (with empty optional vectors `rules`, `channel_capabilities`, `state_key_permissions` omitted via `skip_serializing_if = "Vec::is_empty"`):

```python
import json, hashlib

# `policy` fetched from GET /cells/<cell_id>/policy
spec = {
    "memory_limit_bytes": policy["memory_limit_bytes"],
    "time_limit_ms": policy["time_limit_ms"],
    "fuel_limit": policy["fuel_limit"],
    "mailbox_capacity": policy["mailbox_capacity"],
    "allowed_channels": policy["allowed_channels"],
    "state_permissions": policy["state_permissions"],
    "allowed_effects": policy["allowed_effects"],
}
for opt in ("rules", "channel_capabilities", "state_key_permissions"):
    if policy.get(opt):
        spec[opt] = policy[opt]

# Preserve struct field declaration order (do NOT sort_keys=True for PolicySpec!)
canonical = json.dumps(spec, separators=(",", ":")).encode()
assert hashlib.sha256(canonical).hexdigest() == receipt["policy_digest"]
```

### 2. Verify `state_after_digest`

Because `CellState.data` and nested `StateValue::Map` use `BTreeMap`, keys are sorted lexicographically:

```python
import copy, json, hashlib

def apply_patch(data, ops):
    state = copy.deepcopy(data)
    for op in ops:
        if op["op"] == "set":
            state[op["key"]] = op["value"]
        elif op["op"] == "delete":
            state.pop(op["key"], None)
        elif op["op"] == "increment":
            state[op["key"]] = state.get(op["key"], 0) + op["delta"]
        elif op["op"] == "append":
            state.setdefault(op["key"], []).append(op["value"])
    return state

state_after = apply_patch(state_before, ops)
digest = hashlib.sha256(
    json.dumps(state_after, sort_keys=True, separators=(",", ":")).encode()
).hexdigest()
assert digest == receipt["state_after_digest"]
```

You can obtain each committed `patch`, `digest_before`, and `digest_after` from `GET /cells/:id/state/history`.

### 3. Verify `input_digest`

- Direct invocation (`POST /cells/:id/invoke`): `SHA-256(raw_payload_bytes)` (empty bytes → `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`).
- Tick (`POST /tick`): `SHA-256('{"epoch":N}')`.

### 4. Verify `output_digest` and `AuditRecord.receipt_digest`

- `output_digest` is `SHA-256` of the canonical emitted-message projection (`[{from, to, channel_id, payload, headers}, ...]`), excluding per-run UUIDs and wall-clock timestamps (empty array → `4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945`).
- Each `AuditRecord` returned by `GET /transitions/:id` stores `receipt_digest = SHA-256(JSON(Receipt))`, binding the receipt into the per-cell `prev_record_digest` Merkle chain.

---

## See also

- [guide-cells.md](./guide-cells.md) — Policy permissions and lifecycle
- [guide-wasm-modules.md](./guide-wasm-modules.md) — How WASM modules emit `PatchOp`s
- [api-reference.md](./api-reference.md) — Complete endpoint schemas
