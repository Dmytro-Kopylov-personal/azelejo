# Copilot Project Instructions

<!-- TODO: Add a one-paragraph description of this project and its purpose -->

---

## Architecture at a glance

<!-- TODO: Describe the high-level data flow / component diagram -->

## Key decisions and conventions

<!-- TODO: Document important architectural decisions, naming conventions, and invariants -->

## Banned patterns (never introduce these)

<!-- TODO: List anti-patterns specific to this codebase -->
- `unwrap()` / `expect()` in non-test production code — use `?` with proper error context

## Test infrastructure

<!-- TODO: Document test helpers, how to run tests, and any test conventions -->
- Run tests: `<!-- TODO: add test command -->`

## Known open issues (do not silently work around)

<!-- TODO: List known bugs or incomplete features that agents should be aware of -->

## Commit format
```
<type>: <short description>

<body explaining what and why>

Co-authored-by: Copilot <223556219+Copilot@users.noreply.github.com>
```
Types: `feat`, `fix`, `perf`, `test`, `docs`, `refactor`, `chore`
