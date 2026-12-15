# Contributing to Azulejos

Thank you for helping explore the cellular graph runtime model.

## Build and test

Requires **Rust 1.95** (see `rust-toolchain.toml`; `rustup` will install it automatically).

```bash
cargo build --workspace
cargo test --workspace
```

Run the full CI suite locally (same steps as GitHub Actions, run sequentially):

```bash
./scripts/ci.sh
```

Or run individual steps:

```bash
cargo fmt --all
cargo clippy --workspace --all-targets -- -D warnings
```

## Scope

This project is an **early prototype / research** codebase. Contributions that clarify execution semantics, shrink the runtime, improve observability, or add small illustrative examples are welcome.

Please avoid large framework integrations, speculative distributed-systems features, or production-hardening changes before the core model is stable. The [README non-goals section](README.md#non-goals) explains what is intentionally out of scope for v0.

## Pull requests

- Keep changes focused and documented in the PR description.
- Add or extend integration tests (`tests/integration/tests/`) when you change HTTP behavior or persistence.
- Ensure `cargo test --workspace` passes.

## WASM cell modules

Uploaded modules are checked for a minimal **replay contract**: all host imports (including WASI clock, random, and I/O) are rejected at upload time and before execution. Modules should only export the Azulejos ABI (`memory`, `alloc`, `run`). See [docs/guide-determinism.md](docs/guide-determinism.md).
