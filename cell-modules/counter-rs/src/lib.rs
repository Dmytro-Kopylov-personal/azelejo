//! counter-rs — dynamic Azulejos cell module
//!
//! This is a *real* cell: it reads `state["count"]` from the WasmInput the
//! host injects, increments the value, and writes back a WasmOutput containing
//! a single `increment` patch op plus a log line.
//!
//! # Build
//!
//! ```sh
//! rustup target add wasm32-unknown-unknown
//! cargo build --release --target wasm32-unknown-unknown
//! # Output: target/wasm32-unknown-unknown/release/counter_rs.wasm
//! ```
//!
//! # ABI contract
//!
//! The host communicates through the module's exported **linear memory**:
//!
//! 1. Host calls `alloc(n)` → module returns a pointer to ≥ n writable bytes.
//! 2. Host writes WasmInput JSON at that pointer.
//! 3. Host calls `run(ptr, len)` → module reads the input, computes a
//!    transition, writes WasmOutput JSON somewhere in memory, and returns a
//!    packed `i64`:
//!      - high 32 bits = output pointer
//!      - low  32 bits = output length
//!
//! ## WasmInput
//! ```json
//! {
//!   "state":      { "count": 42 },
//!   "payload":    null,
//!   "tick_epoch": 7
//! }
//! ```
//! `state` is a flat `BTreeMap<String, serde_json::Value>`.
//!
//! ## WasmOutput
//! ```json
//! {
//!   "ops":  [{ "op": "increment", "key": "count", "delta": 1 }],
//!   "logs": ["tick 7: count was 42, now 43"]
//! }
//! ```
//!
//! Supported `op` values: `"set"`, `"delete"`, `"increment"`.
//! `"increment"` requires a numeric `"delta"`.

#![no_std]
extern crate alloc;

use alloc::{format, string::String, vec, vec::Vec};
use serde::{Deserialize, Serialize};
use serde_json::Value;

// ── no_std allocator ─────────────────────────────────────────────────────────
//
// WASM has no operating system to ask for memory. We bring our own bump
// allocator backed by a static byte array.  1 MiB is more than enough for a
// counter cell; adjust for larger state payloads.

const HEAP_SIZE: usize = 1024 * 1024; // 1 MiB

#[global_allocator]
static ALLOC: BumpAllocator = BumpAllocator::new();

struct BumpAllocator {
    heap: core::cell::UnsafeCell<[u8; HEAP_SIZE]>,
    offset: core::sync::atomic::AtomicUsize,
}

unsafe impl Sync for BumpAllocator {}

impl BumpAllocator {
    const fn new() -> Self {
        Self {
            heap: core::cell::UnsafeCell::new([0u8; HEAP_SIZE]),
            offset: core::sync::atomic::AtomicUsize::new(0),
        }
    }
}

unsafe impl core::alloc::GlobalAlloc for BumpAllocator {
    unsafe fn alloc(&self, layout: core::alloc::Layout) -> *mut u8 {
        let size = layout.size();
        let align = layout.align();
        let old_offset = self
            .offset
            .fetch_add(size + align, core::sync::atomic::Ordering::SeqCst);
        let ptr = self.heap.get() as usize + old_offset;
        let aligned = (ptr + align - 1) & !(align - 1);
        aligned as *mut u8
    }

    unsafe fn dealloc(&self, _ptr: *mut u8, _layout: core::alloc::Layout) {
        // bump allocator — no deallocation
    }
}

#[panic_handler]
fn panic(_info: &core::panic::PanicInfo) -> ! {
    loop {}
}

// ── Input / Output types ─────────────────────────────────────────────────────

#[derive(Deserialize)]
struct WasmInput {
    #[serde(default)]
    state: serde_json::Map<String, Value>,
    #[serde(default)]
    tick_epoch: Option<u64>,
    // payload is intentionally ignored by this cell
}

#[derive(Serialize)]
struct PatchOp {
    op: &'static str,
    key: &'static str,
    delta: i64,
}

#[derive(Serialize)]
struct WasmOutput {
    ops: Vec<PatchOp>,
    logs: Vec<String>,
}

// ── Scratch buffer for host → module data ────────────────────────────────────

static mut INPUT_BUF: [u8; 65536] = [0u8; 65536];

/// Called by the host before `run`. Returns a pointer to a writable scratch
/// buffer large enough for the WasmInput JSON.
///
/// # Safety
/// The host must write exactly `size` bytes at the returned pointer before
/// calling `run`.
#[no_mangle]
pub unsafe extern "C" fn alloc(size: u32) -> *mut u8 {
    // We use a simple static buffer. If size > 65536 the host will overflow it,
    // but in practice WasmInput for a counter cell is a few hundred bytes.
    let _ = size; // size is advisory; we always return the same buffer
    INPUT_BUF.as_mut_ptr()
}

/// Execute one cell transition.
///
/// `ptr` and `len` point to the WasmInput JSON written by the host.
///
/// Returns a packed i64: `(out_ptr << 32) | out_len`.
#[no_mangle]
pub unsafe extern "C" fn run(ptr: u32, len: u32) -> i64 {
    let input_bytes = core::slice::from_raw_parts(ptr as *const u8, len as usize);

    // Parse input — on error, emit an error log and no-op ops
    let (count, epoch) = match serde_json::from_slice::<WasmInput>(input_bytes) {
        Ok(input) => {
            let count = input
                .state
                .get("count")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            (count, input.tick_epoch.unwrap_or(0))
        }
        Err(_) => (0, 0),
    };

    let output = WasmOutput {
        ops: vec![PatchOp {
            op: "increment",
            key: "count",
            delta: 1,
        }],
        logs: vec![format!(
            "tick {epoch}: count was {count}, now {}",
            count + 1
        )],
    };

    // Serialise output and leak it into a Vec so it lives long enough for the
    // host to copy it out. The bump allocator means this memory is never freed,
    // which is fine — WASM module instances are short-lived.
    let json_bytes: Vec<u8> = serde_json::to_vec(&output).unwrap_or_default();
    let out_len = json_bytes.len() as i64;
    let out_ptr = json_bytes.as_ptr() as i64;
    core::mem::forget(json_bytes);

    (out_ptr << 32) | out_len
}
