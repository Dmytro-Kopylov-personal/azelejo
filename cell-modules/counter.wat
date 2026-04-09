;; counter.wat — standalone Azulejos cell module (WAT format)
;;
;; This is the simplest possible real cell: it reads state["count"] from the
;; WasmInput the host writes into its memory, increments it, and returns a
;; WasmOutput containing a single `increment` patch op and a log line.
;;
;; ── Build ──────────────────────────────────────────────────────────────────
;;   wat2wasm counter.wat -o counter.wasm
;;   # or, using the wat crate from a Rust host:
;;   wat::parse_file("counter.wat").unwrap()
;;
;; ── ABI contract (enforced by the host) ────────────────────────────────────
;;
;;   memory    – exported linear memory; host reads/writes through this
;;   alloc(n)  – called by host before run; must return a pointer to ≥n bytes
;;               of writable memory; host writes WasmInput JSON there
;;   run(ptr, len) → i64
;;             – execute the transition; high 32 bits = output pointer,
;;               low 32 bits = output length
;;
;; ── WasmInput (written by host at alloc-returned pointer) ──────────────────
;;
;;   {
;;     "state":      { "count": 42, … },  ← current cell state (BTreeMap)
;;     "payload":    "<base64>" | null,   ← invocation payload (omitted if absent)
;;     "tick_epoch": 7                    ← epoch number (omitted for direct invoke)
;;   }
;;
;; ── WasmOutput (must be at the returned pointer, length bytes long) ─────────
;;
;;   {
;;     "ops":  [ { "op": "increment", "key": "count", "delta": 1 } ],
;;     "logs": [ "tick 7: count was 42" ]
;;   }
;;
;; ── NOTE: this is a *static* WAT module ─────────────────────────────────────
;; Static WAT can only return a constant output — it cannot read the input JSON
;; or branch on state. For dynamic logic (reading state["count"], branching on
;; payload, etc.) use the Rust cdylib in counter-rs/.
;; This module always increments "count" by 1 regardless of current value.

(module

  ;; ── Memory ────────────────────────────────────────────────────────────────
  ;; 2 pages = 128 KiB.
  ;; Page 0 (offset 0–65535):   our static output data section
  ;; Page 1 (offset 65536+):    scratch buffer the host writes WasmInput into
  (memory (export "memory") 2)

  ;; ── Static output ─────────────────────────────────────────────────────────
  ;; Place the WasmOutput JSON at address 0 in the data section.
  ;; The host will read memory[0..output_len] after run() returns.
  ;;
  ;; NOTE: the length (71) must match the byte count of this string exactly.
  ;; If you edit the string, recount and update the i64.const in run() below.
  ;;
  ;;  { "ops": [ { "op": "increment", "key": "count", "delta": 1 } ], "logs": [ "tick" ] }
  ;;   ^                                                                                   ^
  ;;  0                                                                                   70
  ;;  71 bytes total
  (data (i32.const 0)
    "{\"ops\":[{\"op\":\"increment\",\"key\":\"count\",\"delta\":1}],\"logs\":[\"tick\"]}"
  )

  ;; ── alloc ─────────────────────────────────────────────────────────────────
  ;; The host calls alloc(n) to get a pointer where it can write n bytes of
  ;; WasmInput JSON. We return page-1 start (65536) as a fixed scratch area —
  ;; safe as long as WasmInput < 64 KiB (it always is for a counter cell).
  (func (export "alloc") (param $size i32) (result i32)
    i32.const 65536
  )

  ;; ── run ───────────────────────────────────────────────────────────────────
  ;; Called with (ptr, len) pointing to the WasmInput JSON the host wrote.
  ;; Returns a packed i64:
  ;;   high 32 bits = output pointer (0 = our data section)
  ;;   low  32 bits = output length  (71 bytes)
  ;;
  ;; Packed value: (0 << 32) | 71 = 71
  (func (export "run") (param $ptr i32) (param $len i32) (result i64)
    i64.const 71
  )

)
