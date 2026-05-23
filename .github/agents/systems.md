**Owns:** Runtime layering — control plane → stores → wasmtime executor.

**Invariant:** Cells never read peer state directly; graph + policy gate messaging. Tick execution holds `tick_lock`; snapshots align with tick boundaries.
