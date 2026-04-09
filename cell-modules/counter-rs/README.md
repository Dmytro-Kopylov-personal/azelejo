# counter-rs

A dynamic Azulejos cell module written in Rust, compiled to `wasm32-unknown-unknown`.

Unlike `counter.wat` (which returns a hardcoded output), this module **reads the
current `state["count"]` value** from the WasmInput the host injects and emits a
meaningful log line with the before/after values.

## Build

```sh
# one-time: add the WASM target to your Rust toolchain
rustup target add wasm32-unknown-unknown

# build the module
cargo build --release --target wasm32-unknown-unknown

# output
ls target/wasm32-unknown-unknown/release/counter_rs.wasm
```

`wasm-opt` (from the `binaryen` package) can further reduce the binary:

```sh
wasm-opt -Oz \
  target/wasm32-unknown-unknown/release/counter_rs.wasm \
  -o counter_rs.opt.wasm
```

## Use with examples/standalone-cell

The `standalone-cell` example looks for this file automatically:

```sh
# from the workspace root
cargo run -p standalone-cell
# → uploads counter_rs.wasm, creates a cell, runs 3 ticks, prints receipts
```

## ABI summary

| Export   | Signature              | Description                                      |
|----------|------------------------|--------------------------------------------------|
| `memory` | `(memory 2)`           | Linear memory; host reads/writes through this    |
| `alloc`  | `(i32) → i32`          | Returns pointer to scratch buffer for WasmInput  |
| `run`    | `(i32, i32) → i64`     | Execute transition; returns packed `(ptr, len)`  |

See [`src/lib.rs`](src/lib.rs) for full inline documentation.
