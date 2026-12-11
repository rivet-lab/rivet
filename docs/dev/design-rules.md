# Design rules and Rust rules

## Design rules
Every agent that writes, plans or reviews code applies these. Vocabulary: module, interface, depth, seam, adapter, leverage, locality; the deletion test.
1. A concept present on two or more engines (sources, targets, destinations, state backends) lives in ONE module; an engine supplies only what differs. Generalise by seam, never per engine.
2. One decision, one place: type classification, error class, exit code, refusal, remedy. Other entry points (check, plan, doctor, validate, repair, resume) call run's decision; they never re-derive it.
3. Classify by type or enum, never by matching message text or type names as strings in more than one place.
4. Modules are deep: a small interface hiding real work. No pass-through functions or layers; a module that fails the deletion test is merged into its caller.
5. No special case patched onto shared code: no new `if engine == X`, no new flag threaded through signatures to rescue one path. If the seam cannot express the case, the seam is extended.
6. Dependencies point one way: config -> plan -> source -> format -> destination/load -> state. Shared code imports no engine module; engines do not import each other.
7. Decisions are pure functions testable offline; I/O (source queries, file writes, loads) is a thin shell around them.
8. Make invalid states unrepresentable: an enum instead of bool + Option combinations; a newtype for domain values (identifiers, cursor values, secrets as `Secret`).
9. Parse at the boundary: config and source text become typed values where they are read; raw strings do not travel.
10. No hand-synced lists: a list is derived from one source (enum iteration, registry); where that is impossible a drift guard grades it.
11. A function does one thing; the function-length ledger only shrinks.
12. Persisted formats are versioned; a migration keeps a way back. A new seam, or a change against an ADR, amends the ADR in the same PR.
13. Harness: one parametrised test body for all engines; every cell owns its state DB, target dir and RIVET_* env.
14. Fix PRs do not refactor beyond their class. If a fix would add a copy, a text match, an engine branch in shared code or a hand-synced list, stop and report a deepening candidate (for rivet-architect / rivet-deepener) instead of patching.

## Rust rules
1. No panics in product code: no `unwrap()` / `expect()` outside `#[cfg(test)]` and tests; use `?` and a coded error. A dependency's panic is prevented before the call.
2. No `as` for integer or float conversions in product code: `TryFrom` / `try_into`, and an overflow is a coded refusal, never a wrap or a truncation.
3. `match` over engine, type, mode and error enums is exhaustive: no `_ =>` arm, so a new variant is a compile error at every site.
4. Errors are typed at seams: an enum decides class, retry and exit; `anyhow` only at the CLI top. New code adds no classification by error text.
5. Visibility is `pub(crate)` by default; `pub` only for a module's real interface.
6. The per-row / per-value hot path allocates nothing per value and clones no value; a change there carries a benchmark against the previous release.
7. `unsafe` only where listed in the lint config, each with a one-line `// SAFETY:` reason (the only comment beyond docstrings allowed).
8. No blocking call inside async code; synchronous drivers go through `spawn_blocking`.
9. Lints in `Cargo.toml` `[lints.clippy]` enforce what they can; a violation that predates the rules carries `#[expect(clippy::<lint>)]`. New code never adds one.

## Enforcement

`[lints.clippy]` in `Cargo.toml` denies the lints behind the Rust rules (`unwrap_used`, `expect_used`, `as_conversions`, `wildcard_enum_match_arm`, `dbg_macro`, `todo`, `unimplemented`, `undocumented_unsafe_blocks`), so `cargo clippy --all-targets -- -D warnings` (CI Clippy job, `make pr-ready`) is the whole enforcement. `clippy.toml` allows `unwrap` and `expect` in tests.

A violation that predates the rules, in `src/` or in test code, carries `#[expect(clippy::<lint>)]` on the narrowest statement or item that holds it. The expectation cleans itself: when the site is fixed the expectation is unfulfilled and clippy fails until the attribute is deleted. A test crate root (`tests/*.rs`, `benches/*.rs`, `examples/*.rs`) may carry `#![allow(clippy::unwrap_used, clippy::expect_used)]`; no other lint is allowed at crate or module level anywhere. An `unsafe` block in product code documents itself with a one-line `// SAFETY: <why it is sound>` above it (rule 7); only `unsafe` in test code may carry `#[expect(clippy::undocumented_unsafe_blocks)]` instead.

`dev/pytools/pr_ready.py` holds the line in `make pr-ready`, in the commit hook and in the PR rules job. It refuses an added `expect` or `allow` of a clippy lint in `src/` (a line that only moves carries the marker `allow-clippy-attr`), an added crate- or module-level attribute or `#[allow]` that names a denied lint outside `src/` (except the test-root allow above), and a `Cargo.toml` that lowers a lint the base revision denies. The refusals start from the revision whose `Cargo.toml` denies lints. An `#[expect]` placed on a whole `mod` item outside `src/` is not detected.
