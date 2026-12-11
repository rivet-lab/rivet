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

`[lints.clippy]` in `Cargo.toml` denies the lints behind the Rust rules (`unwrap_used`, `expect_used`, `as_conversions`, `wildcard_enum_match_arm`, `dbg_macro`, `todo`, `unimplemented`, `undocumented_unsafe_blocks`), so `cargo clippy --all-targets -- -D warnings` and the same with `--no-default-features --features jemalloc` (CI Clippy job, `make pr-ready`) is the enforcement. `clippy.toml` allows `unwrap` and `expect` inside `#[test]` functions and `#[cfg(test)]` modules; it does not reach helper functions in a test crate root, which is why a test root may carry the allow below.

A violation that predates the rules, in `src/` or in test code, carries `#[expect(clippy::<lint>)]` on the narrowest statement, `let`, struct-literal field or tail expression that holds it. The expectation cleans itself: when the site is fixed it is unfulfilled and clippy fails until the attribute is deleted. A test crate root (`tests/*.rs`, `benches/*.rs`, `examples/*.rs`) may carry `#![allow(clippy::unwrap_used, clippy::expect_used)]`; no other lint is allowed at crate or module level anywhere. An `unsafe` block in product code documents itself with a one-line `// SAFETY: <why it is sound>` above it (rule 7); only `unsafe` in test code may carry `#[expect(clippy::undocumented_unsafe_blocks)]` instead.

`dev/pytools/pr_ready.py` (`make pr-ready`, the commit hook, the PR rules job) reads every attribute an added line holds as tokens (`dev/pytools/rust_attrs.py`: whitespace, line breaks and `cfg_attr` wrappers do not change the verdict) and refuses, in every file under `src/`, `tests/`, `benches/`, `examples/` and `fuzz/` (so an `include!` or `#[path]` target of any extension is graded) and in every `.rs` file elsewhere. No free-text marker lets an attribute stay:

- an `allow`, `warn` or `expect` of any clippy lint group (`clippy::restriction`, `clippy::all`, `clippy::pedantic`, ...) or of bare `clippy`;
- an `allow` or `expect` of `renamed_and_removed_lints`, anywhere (a renamed lint name, such as `clippy::option_unwrap_used`, would otherwise switch a denied lint off under a name no list here holds);
- in `src/`, an added `allow`, `warn` or `expect` of any clippy lint, and any attribute that holds a macro variable (a `$x:meta` or `#[$x]` can forward `allow` or `expect`; `#[doc = $doc]` is fine);
- outside `src/`, a denied lint under `allow` or `warn`, under an inner `#![expect]`, under an outer `expect` on a whole `impl`, `mod`, `trait` or `extern` block, or under any `cfg_attr` other than an outer `expect`; the only inner attribute left is the test-root `#![allow(clippy::unwrap_used, clippy::expect_used)]`.

A diff is read with `core.quotePath=false`, a quoted path is unquoted, and a `+++` header that cannot be read is a refusal.

Every `Cargo.toml` of the tree is read, not only the root: a lint the base root denies must stay denied in each package that denied it at the base, and a package added by the PR must deny all of them (`lints.workspace = true` reads the root `[workspace.lints]`; `-` and `_` in a lint key are the same lint). A group entry such as `restriction = { level = "allow", priority = 1 }` that overrides a denied lint, and `[lints.rust] renamed_and_removed_lints = "allow"`, are refused. The refusals start from the revision whose `Cargo.toml` denies the lints.

Lint flags and lint config outside Rust are declared, not pattern-matched: any added line in `clippy.toml`, `.clippy.toml` or `.cargo/config(.toml)`, and any added line in the Makefile, `*.mk`, `.github/`, `.githooks/`, `.cargo/` or `dev/` that names `RUSTFLAGS`, `CARGO_ENCODED_RUSTFLAGS`, `rustflags`, `rustdocflags`, `--cap-lints`, `--force-warn`, `CLIPPY_CONF_DIR`, `CLIPPY_ARGS`, `-A`/`-W`/`--allow`/`--warn` with `clippy` or `warnings`, or a cargo/clippy/rustc `--config`, fails the `lint config declared` row until the PR body names the file under a `Lint config changed:` section with a reason of at least three words. The staged hook has no PR body and skips this row; the PR rules job grades it.

`allow_attributes = "deny"` would make clippy refuse the `#[allow]` spellings itself, but it flags 117 `#[allow]` sites in the library that predate it, each to be converted to `#[expect]` with a feature-cfg risk; it is left off and the token refusal above covers the same attribute spellings.

Accepted gaps (2026-12-11):

- Wildcard matches: clippy evaluates `wildcard_enum_match_arm` at the `match` expression, so an attribute on an arm reaches it only when the arm's body is that match, and the `#[expect]` otherwise sits on the statement, `let` or tail that holds the match. In `src/` outside test modules 196 such expects remain; 6 sit on statements over 100 lines (`src/source/mysql/arrow_convert.rs` 303, `src/source/mssql/arrow_convert.rs` 194, `src/pipeline/sink/cursor.rs` 150, `src/source/oracle/arrow_convert.rs` 150, `src/source/postgres/arrow_convert.rs` 140, `src/source/cdc/value.rs` 114). A statement-level expect can cover a second wildcard match nested in it (not measured per site), so a new wildcard match inside one of these statements is covered silently until the statement is split.
- Width: of the 781 product `#[expect]` attributes in `src/` (outside test modules), 74 sit on a target over 15 lines and 30 on a whole function of at most 14 lines. In `#[cfg(test)]` modules of `src/`, 24 sit on a function over 15 lines. The `tests/`, `benches/` and `examples/` expectations (504) are not measured by width.
- Manifests without `[lints.clippy]` at the base stay without it: `tests/scenarios`, `fuzz` and `dev/spikes/oracle-driver` (a workspace member or a separate crate), so the denied lints do not cover them; a lint the base manifest did not deny is not required of it.
- CI Clippy runs on ubuntu only: code under `cfg(target_os = "macos")` (`src/resource.rs`, `src/source/cdc/spill.rs`) and other platform-gated or feature-gated code outside the two feature sets above is not linted.
- Lint config the declaration cannot read: a flag assembled at run time (a Python wrapper that builds `RUSTFLAGS` from parts, a variable expanded in a workflow step), a config file passed to `--config` that lives outside the named directories, and a lint config written in a file outside the Makefile, `*.mk`, `.github/`, `.githooks/`, `.cargo/`, `dev/` and `clippy.toml`. A forwarded macro variable in `tests/`, `benches/` and `examples/` is not refused (only in `src/`); a `tests/` macro that takes `$x:meta` can forward an `expect` of a denied lint to any item it generates.
- An `#[expect]` placed on a whole `mod`, `impl` or `trait` outside `src/` is refused when added, but one that predates the PR is not listed.
