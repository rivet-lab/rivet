# Working in this repository

Read `docs/dev/design-rules.md` before you write, plan or review code here, and apply it. A review grades the diff against it.

- Comments: one short docstring line per function; no prose comments. The reason for a change goes in the commit, the PR body or `changelog.d`.
- Rust rules are machine-enforced for new code: `python3 dev/pytools/rust_rules.py check` fails when a file's count of any lint in `[lints.clippy]` of `Cargo.toml` rises above `dev/pytools/rust_rules_ledger.toml`, or such a lint is suppressed with `#[allow]` in `src/`. It runs on Linux x86_64 (the CI host). When you remove a violation, run `python3 dev/pytools/rust_rules.py bless` to lower the pin. Never raise a pin.
- Before a PR: `make pr-ready ARGS=--fast`; clippy `-D warnings` passes with default features and with `--no-default-features --features jemalloc`.
- Everything in the repo and in PRs is English.
