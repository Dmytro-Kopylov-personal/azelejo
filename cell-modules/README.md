# cell-modules

Standalone Azulejos WASM cell module examples ready to compile and upload to any Azulejos control-plane.

## What's here

| Path | Format | Description |
|---|---|---|
| [`counter.wat`](counter.wat) | WebAssembly Text (WAT) | Static counter — always increments `count` by 1 and logs `"tick"` (68-byte `WasmOutput`). |
| [`counter-rs/`](counter-rs/) | Rust (`no_std` `cdylib`) → WASM | Dynamic counter — parses `WasmInput`, reads `state["count"]` and `tick_epoch`, increments `count` by 1, and emits a formatted log. |

## Building

### WAT module

```bash
# Using wat2wasm from wabt:
wat2wasm cell-modules/counter.wat -o counter.wasm
```

Or parse in Rust with the `wat` crate:

```rust
let wasm = wat::parse_file("cell-modules/counter.wat")?;
```

### Rust module (`counter-rs`)

`counter-rs` is a standalone crate excluded from the root workspace:

```bash
cd cell-modules/counter-rs
rustup target add wasm32-unknown-unknown
cargo build --release --target wasm32-unknown-unknown
# Output: target/wasm32-unknown-unknown/release/counter_rs.wasm
```

## Uploading and running

With the control-plane running (`AZULEJOS_AUTH_TOKEN=dev-local-token cargo run -p control-plane` on `http://127.0.0.1:3000`):

```bash
AUTH="Authorization: Bearer dev-local-token"

MODULE_ID=$(curl -s -X POST http://127.0.0.1:3000/modules \
  -H "$AUTH" \
  -H "Content-Type: application/octet-stream" \
  --data-binary @counter.wasm | jq -r '.module_id')

curl -s -X POST http://127.0.0.1:3000/cells \
  -H "$AUTH" \
  -H "Content-Type: application/json" \
  -d "{
    \"module_id\": \"$MODULE_ID\",
    \"role\": \"Worker\",
    \"policy\": {
      \"id\": \"\",
      \"memory_limit_bytes\": 67108864,
      \"time_limit_ms\": 5000,
      \"fuel_limit\": 1000000000,
      \"mailbox_capacity\": 256,
      \"allowed_channels\": [],
      \"state_permissions\": \"ReadWrite\",
      \"allowed_effects\": [],
      \"digest\": \"\"
    }
  }"
```

See [`docs/quickstart.md`](../docs/quickstart.md) for a complete walkthrough, or run `cargo run -p standalone-cell` for a zero-setup in-process demo.
