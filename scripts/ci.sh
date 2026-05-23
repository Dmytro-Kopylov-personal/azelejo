#!/usr/bin/env bash
# Run the same checks as .github/workflows/ci.yml (sequentially — avoids cargo lock contention).
set -euo pipefail

cd "$(dirname "$0")/.."

echo "==> rustc: $(rustc --version)"
echo "==> fmt"
cargo fmt --all -- --check
echo "==> clippy"
cargo clippy --workspace --all-targets -- -D warnings
echo "==> test"
cargo test --workspace
echo "==> CI checks passed"
