**Owns:** CI expectations, test layout, clippy/fmt.

**Commands:** `cargo test --workspace`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo fmt --all -- --check`.

**Tests:** Prefer HTTP-level integration tests in `tests/integration/tests/` for behavioral changes.
