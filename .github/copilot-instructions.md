# Azulejos — Copilot context

Experimental **cellular graph runtime**: WASM cells, SQLite-backed state/graph in the control-plane reference server, governed messaging, tick epochs, snapshots and replay (`crates/control-plane`). Core types live in `crates/azulejos-core`; execution in `crates/runtime` (wasmtime), stores in `crates/state-store` / `crates/graph` / `crates/messaging`.

## Conventions

- Prefer small, explicit changes; preserve architectural boundaries between crates.
- Integration tests drive the Axum router in `tests/integration/tests/` (`m1.rs` onward).
- Run `cargo test --workspace`, `cargo clippy --workspace --all-targets -- -D warnings`, and `cargo fmt --all` before finishing.
- Uploaded WASM must respect the ABI in `docs/guide-wasm-modules.md`; WASI imports are rejected at upload (see `crates/runtime/src/determinism.rs`).
- SQLite schema lives under `crates/*/src/schema.rs`; snapshots use `InMemorySnapshotStore` by default.
