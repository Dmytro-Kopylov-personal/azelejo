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
//! Supported `op` values: `"set"`, `"delete"`, `"increment"`, `"append"`.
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
        let mut current = self.offset.load(core::sync::atomic::Ordering::SeqCst);
        loop {
            let base = self.heap.get() as usize;
            let addr = match base.checked_add(current) {
                Some(a) => a,
                None => return core::ptr::null_mut(),
            };
            let aligned = match addr
                .checked_add(align - 1)
                .map(|a| a & !(align - 1))
            {
                Some(a) => a,
                None => return core::ptr::null_mut(),
            };
            let new_offset = match aligned
                .checked_sub(base)
                .and_then(|o| o.checked_add(size))
            {
                Some(o) if o <= HEAP_SIZE => o,
                _ => return core::ptr::null_mut(),
            };
            match self.offset.compare_exchange_weak(
                current,
                new_offset,
                core::sync::atomic::Ordering::SeqCst,
                core::sync::atomic::Ordering::SeqCst,
            ) {
                Ok(_) => return aligned as *mut u8,
                Err(actual) => current = actual,
            }
        }
    }

    unsafe fn dealloc(&self, _ptr: *mut u8, _layout: core::alloc::Layout) {
        // bump allocator — no deallocation
    }
}

#[panic_handler]
fn panic(_info: &core::panic::PanicInfo) -> ! {
    #[cfg(target_arch = "wasm32")]
    {
        core::arch::wasm32::unreachable();
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        loop {}
    }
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

const INPUT_BUF_SIZE: usize = 65536;

struct InputBuf(core::cell::UnsafeCell<[u8; INPUT_BUF_SIZE]>);
unsafe impl Sync for InputBuf {}

static INPUT_BUF: InputBuf = InputBuf(core::cell::UnsafeCell::new([0u8; INPUT_BUF_SIZE]));

/// Called by the host before `run`. Returns a pointer to a writable scratch
/// buffer large enough for the WasmInput JSON.
///
/// # Safety
/// The host must write at most `size` bytes at the returned pointer before
/// calling `run`.
#[no_mangle]
pub unsafe extern "C" fn alloc(size: u32) -> *mut u8 {
    if (size as usize) <= INPUT_BUF_SIZE {
        INPUT_BUF.0.get() as *mut u8
    } else {
        // Fall back to bump allocator for inputs larger than the static scratch buffer.
        let Ok(layout) = core::alloc::Layout::from_size_align(size as usize, 1) else {
            return core::ptr::null_mut();
        };
        alloc::alloc::alloc(layout)
    }
}

/// Execute one cell transition.
///
/// `ptr` and `len` point to the WasmInput JSON written by the host.
///
/// Returns a packed i64: `(out_ptr << 32) | out_len`.
#[no_mangle]
pub unsafe extern "C" fn run(ptr: u32, len: u32) -> i64 {
    if ptr == 0 && len > 0 {
        let output = WasmOutput {
            ops: vec![],
            logs: vec![String::from("error: host passed null input pointer")],
        };
        let json_bytes: Vec<u8> = serde_json::to_vec(&output).unwrap_or_default();
        let out_len = json_bytes.len() as i64;
        let out_ptr = json_bytes.as_ptr() as i64;
        core::mem::forget(json_bytes);
        return (out_ptr << 32) | out_len;
    }

    let input_bytes = if len == 0 {
        &[]
    } else {
        core::slice::from_raw_parts(ptr as *const u8, len as usize)
    };

    // Parse input — on error, default count and epoch to 0 and continue incrementing.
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

    let next_count = count.saturating_add(1);
    let output = WasmOutput {
        ops: vec![PatchOp {
            op: "increment",
            key: "count",
            delta: 1,
        }],
        logs: vec![format!("tick {epoch}: count was {count}, now {next_count}")],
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
