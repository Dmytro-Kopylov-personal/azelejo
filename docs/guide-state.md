# State Guide

Each cell owns a **state document**: a versioned, content-addressed `BTreeMap<String, StateValue>`.
This guide covers the data types, how patches work, why `BTreeMap` matters for digest integrity,
and how to verify a receipt externally.

---

## StateValue

Cell state values are typed. The Rust enum maps to untagged JSON:

| Rust variant | JSON example | Notes |
|---|---|---|
| `Bool(bool)` | `true` / `false` | Tried before Int in deserialization |
| `Int(i64)` | `42`, `-7` | Tried before Float |
| `Float(f64)` | `3.14`, `1e10` | Matches any remaining JSON number |
| `Text(String)` | `"hello"` | |
| `List(Vec<StateValue>)` | `[1, "a", true]` | Heterogeneous |
| `Map(BTreeMap<String, StateValue>)` | `{"x": 1, "y": 2}` | Nested document |

There is **no `Null` variant**. To remove a key from state, use `PatchOp::Delete`.
Storing a null via `Set { value: ... }` is not possible by design — nulls make digest
verification ambiguous.

---

## BTreeMap and canonical serialization

The top-level state document and all `Map` values use `BTreeMap<String, StateValue>`,
not `HashMap`. This is required for **deterministic SHA-256 digests**:

- `BTreeMap` iterates keys in sorted order.
- Two state documents with the same key-value pairs always produce the same JSON bytes.
- Therefore `ContentDigest::of_json(state)` is deterministic and verifiable externally.

If `HashMap` were used, key order would be random across runs, making digest
verification impossible without storing the serialized bytes themselves.

---

## CellState document

```json
{
  "cell_id": "550e8400-e29b-41d4-a716-446655440000",
  "revision": 5,
  "data": {
    "count": 42,
    "last_epoch": 5,
    "name": "alpha"
  },
  "digest": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
  "updated_at": "2026-04-09T03:00:00Z",
  "updated_by": "7f3d9a1b-..."
}
```

| Field | Description |
|-------|-------------|
| `revision` | Monotonically increasing; starts at 0, bumped on every successful commit. |
| `data` | The current state document (`BTreeMap`). |
| `digest` | `SHA-256(canonical_json(data))` — deterministic, verifiable. |
| `updated_by` | The `TransitionId` that produced this revision. |

---

## PatchOp — state mutations

WASM modules never write state directly. They return a list of patch operations
in `WasmOutput.ops`. The host applies the patch **only if** the transition succeeds.

### set

Insert or replace any key with any `StateValue`.

```json
{ "op": "set", "key": "name", "value": "alice" }
{ "op": "set", "key": "scores", "value": [10, 20, 30] }
{ "op": "set", "key": "meta",  "value": { "env": "prod" } }
```

### delete

Remove a key. No error if the key is absent.

```json
{ "op": "delete", "key": "temp_flag" }
```

### increment

Add a signed integer delta to an `Int` key.
Creates the key with value `0` first if absent, then applies delta.

```json
{ "op": "increment", "key": "count", "delta": 1 }
{ "op": "increment", "key": "errors", "delta": -1 }
```

> Returns `TransitionStatus::Failed` if the key exists but is not `Int`.

### append

Push a value onto a `List` key. Creates an empty list if the key is absent.

```json
{ "op": "append", "key": "events", "value": "login" }
{ "op": "append", "key": "history", "value": { "ts": "2026-04-09", "val": 42 } }
```

> Returns `TransitionStatus::Failed` if the key exists but is not `List`.

---

## Optimistic concurrency

Commits use **optimistic locking on `revision`**:

1. The host loads the current state (`revision = N`).
2. WASM runs and returns ops.
3. The host commits the patch with `expected_revision = N`.
4. The state store rejects the commit if the stored revision ≠ N (`409 Conflict`).

This prevents lost updates in concurrent scenarios. The cell returns to `Idle`
without committing, and the caller can retry.

---

## State digests in a receipt

Every `Receipt` carries four digests:

| Field | What it covers |
|-------|---------------|
| `input_digest` | SHA-256 of the raw invocation payload bytes (or tick payload) |
| `state_before_digest` | SHA-256 of `data` before the patch was applied |
| `state_after_digest` | SHA-256 of `data` after the patch was applied |
| `output_digest` | SHA-256 of the emitted messages array |

These four digests, plus `policy_digest` and `module_id`, form a complete
**execution fingerprint** that can be verified without trusting the server.

---

## Verifying a receipt externally

Given a receipt, you can independently confirm every digest:

### 1. Verify policy_digest

```bash
# Fetch the cell's policy
curl http://localhost:7777/cells/<cell_id> | jq .policy > policy.json

# Extract the PolicySpec fields (remove id + digest)
jq '{memory_limit_bytes,time_limit_ms,fuel_limit,mailbox_capacity,
     allowed_channels,state_permissions,allowed_effects}' policy.json \
  > policy_spec.json

# SHA-256 of canonical JSON (keys sorted, compact)
python3 -c "
import json, hashlib
spec = json.load(open('policy_spec.json'))
# Must sort keys for canonical form
data = json.dumps(spec, sort_keys=True, separators=(',',':')).encode()
print(hashlib.sha256(data).hexdigest())
"
# Must equal receipt.policy_digest
```

### 2. Verify state_after_digest

Given `state_before` (the data map before the patch) and the `ops` from the transition:

```python
import json, hashlib, copy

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

state_before = { "count": 41 }        # loaded from audit or /transitions/:id
ops = [{"op": "increment", "key": "count", "delta": 1}]

state_after = apply_patch(state_before, ops)
# {"count": 42}

# Canonical JSON: BTreeMap order = sort_keys, compact
digest = hashlib.sha256(
    json.dumps(state_after, sort_keys=True, separators=(',',':')).encode()
).hexdigest()

print(digest)  # must equal receipt.state_after_digest
```

### 3. Verify input_digest

For a direct invocation with a raw payload `bytes`:

```python
digest = hashlib.sha256(payload_bytes).hexdigest()
# must equal receipt.input_digest
```

For a tick, the input is `{"epoch": N}` — serialize as compact JSON then hash.

---

## State revision history

Each successful commit appends a `StateRevision` record:

```json
{
  "cell_id": "550e8400-...",
  "revision": 5,
  "patch": { "ops": [{ "op": "increment", "key": "count", "delta": 1 }] },
  "transition_id": "7f3d9a1b-...",
  "digest_before": "...",
  "digest_after": "...",
  "created_at": "2026-04-09T03:00:00Z"
}
```

Future: `GET /cells/:id/state/history` will expose this as a paginated list.
For now, individual transitions are queryable via `GET /transitions/:id`.

---

## See also

- [guide-cells.md](./guide-cells.md) — Policy, CreateCellRequest, invoke flow
- [guide-wasm-modules.md](./guide-wasm-modules.md) — How WASM modules produce PatchOps
- [api-reference.md](./api-reference.md) — Full receipt and transition schemas
