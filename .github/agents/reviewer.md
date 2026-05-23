Review for correctness of execution semantics first, micro-optimizations later.

Check: Axum handlers map errors via `ApiError`; persistence paths hold appropriate locks for tick/snapshot.

Verify new HTTP routes appear in `docs/api-reference.md` and have integration coverage when feasible.
