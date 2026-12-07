# Azulejos — Claude Code context

Experimental **deterministic cellular graph runtime**: WASM cells execute via Wasmtime with fuel/memory/epoch limits, state and unsigned receipts are SQLite-backed, messaging is governed by graph topology and policy, and ticks run epochs in topological order (`POST /tick`) alongside direct invocation (`POST /cells/:id/invoke`). Reference server in `crates/control-plane`.

## Architecture invariants

- **Dependency direction:** `control-plane` depends on all crates. No other crate depends on another app crate. `azulejos-core` has zero internal dependencies.
- **Cell isolation:** Cells never read peer state directly. All interaction passes through graph-validated channels gated by policy.
- **BTreeMap for state:** All state maps use `BTreeMap` — never `HashMap`. Required for deterministic SHA-256 digests (RFC 8785 canonical JSON).
- **Sequential per cell:** One transition at a time. The Cell Executor does not dequeue the next message until the current transition commits.
- **Bounded everything:** Every queue, channel, and buffer has a size limit. No unbounded accumulation paths.
- **Tick serialization:** Only one epoch executes at a time (tick_lock). `POST /tick` returns 423 if concurrent.
- **Snapshot alignment:** Snapshots happen at tick boundaries, never mid-execution.
- **Optimistic concurrency:** State commits verify `stored_revision == expected_revision`. Conflict → retry up to 3x on message path, return Conflict on direct-invocation path.

## Crate map

| Crate | Role |
|-------|------|
| `azulejos-core` | Shared types: Cell, Transition, State, Message, Policy, Receipt |
| `control-plane` | HTTP API (axum), coordinates all layers |
| `runtime` | wasmtime executor, module cache, fuel/memory/time limit enforcement |
| `state-store` | SQLite-backed cell state, patches, revision tracking, history |
| `graph` | SQLite + petgraph: node/edge storage, interaction validation |
| `messaging` | Bounded per-cell mailboxes (tokio mpsc), route validation, drop logging |
| `cell-executor` | Stub — reserved for future per-cell reactive waker tasks (v0 drives execution via `/tick` and `/invoke`) |
| `policy` | Policy evaluation, rate limit tracking |
| `audit` | SQLite append-only transition records and receipts |
| `azulejos-mcp` | MCP server for LLM-driven cell execution |

## WASM rules

- Uploaded modules must not import WASI (clock, random, I/O). Rejected at upload in `crates/runtime/src/determinism.rs`.
- Modules export `memory`, `alloc`, `run`. See `docs/guide-wasm-modules.md` for the full ABI.
- Module identity = `SHA-256(wasm_bytes)`. Content-addressed, immutable.

## API surface

Live endpoints defined in `crates/control-plane/src/router.rs`. Documented in `docs/api-reference.md`. Keep these in sync.

Key routes: `POST /modules`, `POST /cells`, `GET /cells/:id`, `POST /cells/:id/invoke`, `POST /graph/edges`, `POST /messages`, `POST /tick`, `GET /transitions/:id/receipt`, `GET /traces/:trace_id`, `POST /snapshots`, `POST /simulate`, `POST /diff-run`.

## Before committing

```bash
cargo fmt --all
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Or just `./scripts/ci.sh`. CI runs the same steps in GitHub Actions (`.github/workflows/ci.yml`).

## Testing

- Integration tests in `tests/integration/tests/` drive the Axum router directly.
- New HTTP routes should get integration coverage.
- Prefer HTTP-level integration tests for behavioral changes.

## Branch conventions

- `feature/*` for new work
- `fix/*` for bugs
- PRs should be focused. Keep the architecture doc updated if you change execution semantics.
- Toolchain: Rust 1.95 (`rust-toolchain.toml`)

## Project state

- Milestones M0–M8 complete (see `docs/architecture.md` §8).
- Phase II (execution governance) and Phase III (simulation) are partially implemented.
- Phase IV (distributed semantics) is long-term research — do not add federation code yet.
- Current focus: Visual Flight Recorder debugger (`feature/visual-flight-recorder`).

## Design principles

1. Clarity over cleverness
2. Small primitives over broad frameworks
3. Explicit over implicit — state, messaging, policy, topology are visible types
4. Governed interactions — graph and policy gate all messaging
5. Bounded everything — every queue, channel, buffer has a limit
