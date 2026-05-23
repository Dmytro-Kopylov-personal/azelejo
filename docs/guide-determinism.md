# Module Determinism Contract

**Prerequisite for replay** — see roadmap §4.1 and §5.2.

---

## What determinism means in Azulejos

A module is **deterministic** if, given identical inputs, it always produces identical outputs:

```
f(state, messages, tick_payload) → (state_patch, emitted_messages)
```

Concretely: two replays of the same snapshot must produce matching `state_after_digest` values and identical emitted message payloads. They will **not** produce identical audit metadata — `TransitionId`, `TraceId`, `MessageId`, and `triggered_at` timestamps are generated fresh on every execution by design. Only **state** and **message content** are expected to match.

---

## The WASM module contract

### A compliant module MUST

- Be a pure function of its `WasmInput` (`state` + `payload`). All output must derive solely from these inputs.
- Produce deterministic JSON output (same `ops`, same `logs`) for identical inputs.
- Iterate over its own internal state in a stable order (use sorted structures, not hash maps with random iteration).

### A compliant module MUST NOT

- Call host functions for **wall-clock time**. No `clock_time_get` or equivalent.
- Use **randomness**. No `random_get` or equivalent host calls.
- Make **network calls** or access any external system.
- Read from the **filesystem** or any shared external state.
- Rely on **execution order between cells** beyond the topological constraints the graph provides. If two cells can receive a message in either order, the module must not assume which arrives first.
- Use **floating-point values as state keys** or in comparisons that require exact equality across platforms.

---

## The replay guarantee

When you call `POST /replay` with a snapshot ID, the runtime:

1. **Restores epoch** — `epoch` is set to `snapshot.epoch` exactly.
2. **Restores all cell states** — every cell's state document and revision are loaded from the snapshot.
3. **Restores all mailboxes** — pending messages are restored exactly, including order.
4. **Restores graph topology** — nodes, roles, and edges are restored exactly.
5. **Generates new IDs and timestamps** — `TransitionId`, `TraceId`, `MessageId`, and `triggered_at` are freshly generated. These will differ from the original execution.
6. **Does not write audit log entries** — replay runs are not appended to the live audit trail.

If your modules satisfy the contract above, `state_after_digest` for each transition will match the original run's digest exactly.

---

## Non-determinism sources to avoid

| Source | Why it breaks replay |
|---|---|
| `clock_time_get` in WASM | State derived from wall time will differ on replay |
| `random_get` in WASM | Random values will differ on replay |
| Network calls | External state is not captured in the snapshot |
| `HashMap` iteration in module code | Iteration order is not guaranteed to be stable |
| Ambiguous message arrival order | If graph topology allows two orderings, replay may take either |
| Float keys or float equality checks | Floating-point behaviour can vary across WASM runtimes |

---

## Verifying determinism

Compare `state_after_digest` across two replays of the same snapshot. Digests are available in audit receipts at `GET /transitions/:id/receipt`.

**Example workflow:**

```bash
# 1. Take a snapshot at the current epoch
SNAP=$(curl -s -X POST http://localhost:3000/snapshots | jq -r '.id')

# 2. First replay — 1 tick from the snapshot
R1=$(curl -s -X POST http://localhost:3000/replay \
  -H 'Content-Type: application/json' \
  -d "{\"snapshot_id\": \"$SNAP\", \"steps\": 1}")

TXN1=$(echo $R1 | jq -r '.tick_results[0].transitions[0].transition_id')

# 3. Second replay — same snapshot again
R2=$(curl -s -X POST http://localhost:3000/replay \
  -H 'Content-Type: application/json' \
  -d "{\"snapshot_id\": \"$SNAP\", \"steps\": 1}")

TXN2=$(echo $R2 | jq -r '.tick_results[0].transitions[0].transition_id')

# 4. Compare state_after_digest from both receipts
D1=$(curl -s http://localhost:3000/transitions/$TXN1/receipt | jq -r '.state_after_digest')
D2=$(curl -s http://localhost:3000/transitions/$TXN2/receipt | jq -r '.state_after_digest')

[ "$D1" = "$D2" ] && echo "DETERMINISTIC" || echo "NON-DETERMINISTIC: $D1 != $D2"
```

Matching digests confirm the module respects the contract. A mismatch means the module is reading time, randomness, or external state.

---

## Runtime enforcement (upload time)

On `POST /modules`, the control plane validates the WASM bytes with **wasmtime** and rejects any module that **imports a host module whose name contains `"wasi"`** (case-insensitive). That blocks the usual `wasi_snapshot_preview1` surface (clock, random, `proc_exit`, etc.).

This check does **not**:

- Prove full determinism (e.g. ambiguous float usage or self-contained traps are not analyzed).
- Inspect custom host modules named without the substring `wasi`.

Modules that fail to parse or compile still return **400 Bad Request** with an error message.

---

## Known limitations (beyond WASI)

- **No WIT/component model yet.** The host ABI is conventional (`memory`, `alloc`, `run`); there is no generated interface that proves a module only imports those capabilities.
- **Replay IDs differ by design.** Audit log entries created during replay carry new `TransitionId` and `TraceId` values. This is intentional — replayed history is distinct from original history in the audit trail.
- **Single-node only.** The snapshot and replay system captures the full runtime state of one node. Multi-node federation (roadmap Phase IV) will require a rethink of snapshot semantics.
