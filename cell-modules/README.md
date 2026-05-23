# cell-modules

Standalone Azulejos cell module examples — ready to compile and upload to any
Azulejos control-plane.

## What's here

| Path | Format | Description |
|------|--------|-------------|
| [`counter.wat`](counter.wat) | WebAssembly Text | Static counter — always increments `count` by 1. Hardcoded output, no JSON parsing. |
| [`counter-rs/`](counter-rs/) | Rust → WASM | Dynamic counter — reads `state["count"]` from WasmInput, emits a log with before/after values. |

## Which one should I use?

- **Learning the ABI?** Start with `counter.wat` — every line is annotated and
  there's no language runtime in the way.
- **Writing a real cell?** Use `counter-rs/` as your starting point — it shows
  the full `alloc`/`run` pattern with proper JSON parsing and a no_std bump
  allocator you can copy verbatim.

## Building

### WAT module

```sh
# requires wat2wasm from the wabt toolkit
wat2wasm counter.wat -o counter.wasm
```

Or load it directly from a Rust host without compiling:

```rust
let wasm = wat::parse_file("cell-modules/counter.wat")?;
```

### Rust module

`counter-rs` is a standalone crate (not in the root `cargo` workspace). Build from its directory:

```sh
cd counter-rs
rustup target add wasm32-unknown-unknown
cargo build --release --target wasm32-unknown-unknown
# → target/wasm32-unknown-unknown/release/counter_rs.wasm
```

## Uploading to Azulejos

Once you have a `.wasm` file, upload it:

```sh
curl -X POST http://localhost:7777/modules \
  -H "Content-Type: application/octet-stream" \
  --data-binary @counter.wasm
# → { "module_id": "mod_…" }
```

Then create a cell that uses it:

```sh
curl -X POST http://localhost:7777/cells \
  -H "Content-Type: application/json" \
  -d '{
    "module_id": "mod_…",
    "label": "my-counter",
    "role": "Worker",
    "policy": { "max_fuel": 100000, "max_memory_bytes": 2097152, "max_duration_ms": 100 }
  }'
```

See `docs/quickstart.md` for a complete end-to-end walkthrough.
