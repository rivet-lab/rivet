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
9. Lints in `Cargo.toml` `[lints.clippy]` enforce what they can; the existing violations sit in a shrink-only ratchet ledger. New code never adds to a ledger count.

## Enforcement

`[lints.clippy]` in `Cargo.toml` names the lints behind the Rust rules. They are allowed there so `clippy -D warnings` stays green on the code that predates the rules, and `python3 dev/pytools/rust_rules.py check` (`make rust-rules`, `make pr-ready`, the CI Clippy job) counts them per lint and file against `dev/pytools/rust_rules_ledger.toml`. The ledger may differ from the tree in one way only: a lint's total across all files never rises. A violation may move between files (a split, a rename, an extraction) and its pin moves with it through `rust_rules.py bless`; a new violation of a lint, or one of another lint swapped for it, raises that lint's total and fails, against the tree and against the ledger at the merge-base. A count above its pin, or below it, fails until `bless` is run in the same change; `bless` sets the pins of every lint whose total did not rise to the measurement and never raises a total. The census forces the lints on over any `allow` in the source.

Accepted gaps of the census (2026-12-07):

- A swap inside one file, or between files, of one lint (one violation removed, another of the same lint added) leaves the total unchanged and passes, by the policy for moves; a per-line ledger, keyed by lint, file and the text of the line, would close it.
- A violation inside the body of a local `macro_rules!` is not counted, and an `as` there counts once however many call sites expand it; closing it needs the census to read violations at the macro definition, or the macros rewritten as functions.
- Code under `cfg(target_os = "macos")` (`src/resource.rs`, `src/source/cdc/spill.rs`) is never built on the Linux x86_64 census host; a second census run on a macOS host, merged into the same ledger, would close it.
