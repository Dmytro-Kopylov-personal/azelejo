# Module Determinism Contract

---

## What determinism means in Azulejos

A module is **deterministic** if, given identical inputs, it always produces identical state patches and emitted messages:

```text
f(state, messages, invocation_or_tick) -> (state_patch, emitted_messages, logs)
```

Two replays of the same snapshot produce matching cell `state` digests (`CellState.digest`) and identical emitted message payloads. Audit metadata (`TransitionId`, `TraceId`, `MessageId`, and timestamps) is generated fresh per execution by design.

---

## Runtime enforcement (as built)

1. **Upload-time rejection (`POST /modules`):** `runtime::determinism::validate_wasm_replay_contract` compiles with the shared `deterministic_wasmtime_config()` and rejects any WASI import (`wasi_*`), any other host import, shared-memory threads, relaxed SIMD, and multi-memory with `400 Bad Request`.
2. **Execution-time rejection (`WasmtimeEngine`):** `ensure_deterministic_module` enforces zero host imports before caching or instantiating.
3. **Deterministic Wasmtime config:** `cranelift_nan_canonicalization(true)`, `wasm_threads(false)`, `wasm_relaxed_simd(false)`, and `wasm_multi_memory(false)`.
4. **Canonical state & snapshot digests:** Cell state documents use `BTreeMap<String, StateValue>` (sorted keys; non-finite floats rejected, `-0.0` normalized to `0.0`), `Snapshot.mailboxes` uses `BTreeMap<CellId, Vec<Message>>`, and `Receipt.output_digest` uses `canonical_emitted_digest` (excluding per-run UUIDs and timestamps).
5. **Canonical tick & store ordering:** `SqlitePetgraphStore::topological_order` uses Kahn's algorithm with a `BTreeSet` tie-broken by `CellId` UUID; fallback cell lists, scenarios, invariants, and SQLite reads use explicit canonical ordering.

---

## The WASM module contract

### A compliant module MUST

- Derive all outputs solely from `WasmInput` (`state`, `payload`, `tick_epoch`, `messages`).
- Produce deterministic JSON output (`ops`, `logs`, `messages`) for identical inputs.
- Use deterministic internal iteration orders (e.g., `BTreeMap` rather than randomized hash maps).

### A compliant module MUST NOT

- Import WASI or any host functions (wall clock, randomness, filesystem, network).
- Depend on ambient global state across transitions (each transition runs in a fresh WASM instance).
- Rely on unsequenced message order when multiple upstream cells can send in the same tick.

---

## Replay semantics (`POST /replay`)

When you call `POST /replay` with `{ "snapshot_id": "...", "steps": N }`:

1. Acquires `tick_lock` exclusively (`423 Locked` if a tick or replay is already running).
2. Restores `epoch`, all cells, all cell states, graph nodes/edges, and mailboxes verbatim from the snapshot.
3. Executes `N` ticks (`1..=100`) with `record_audit = false` (replay does **not** append entries to the live audit log or receipts table).
4. Fresh `TransitionId`, `TraceId`, `MessageId`, and timestamps are generated for the replayed execution.

---

## Verifying determinism

Because `POST /replay` does not write to the audit log (`record_audit = false`), verify determinism by comparing each cell's `GET /cells/:id/state` digest after two independent replays of the same snapshot:

```bash
BASE_URL=http://127.0.0.1:3000
AUTH="Authorization: Bearer $AZULEJOS_AUTH_TOKEN"

# 1. Capture a snapshot at the current epoch
SNAP=$(curl -s -X POST "$BASE_URL/snapshots" -H "$AUTH" | jq -r '.id')

# 2. First replay (1 tick from snapshot)
R1=$(curl -s -X POST "$BASE_URL/replay" \
  -H "$AUTH" -H "Content-Type: application/json" \
  -d "{\"snapshot_id\": \"$SNAP\", \"steps\": 1}")
CELL=$(echo "$R1" | jq -r '.tick_results[0].results[0].cell_id')
D1=$(curl -s "$BASE_URL/cells/$CELL/state" | jq -r '.digest')

# 3. Second replay from the exact same snapshot
curl -s -X POST "$BASE_URL/replay" \
  -H "$AUTH" -H "Content-Type: application/json" \
  -d "{\"snapshot_id\": \"$SNAP\", \"steps\": 1}" > /dev/null
D2=$(curl -s "$BASE_URL/cells/$CELL/state" | jq -r '.digest')

[ "$D1" = "$D2" ] && echo "DETERMINISTIC ($D1)" || echo "NON-DETERMINISTIC: $D1 != $D2"
```

---

## Known limitations

- **No WIT/Component Model yet:** the ABI is conventional (`memory`, `alloc`, `run` over JSON).
- **Single-node only:** snapshots and replay operate on a single control-plane instance.
- **Snapshots do not capture failure scenarios or audit history:** if you register active `/scenarios` between two replays, the second replay will see those scenarios unless you clear them or use `POST /diff-run`.
