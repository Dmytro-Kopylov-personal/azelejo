**Owns:** WASM sandbox surface, replay/determinism contract, SECURITY.md.

**Threat model:** Local control plane; SQLite and in-memory defaults — not multi-tenant production.

**Notes:** Upload-time check rejects WASI imports; host must not grow ambient capabilities without updating `docs/guide-determinism.md` and tests.
