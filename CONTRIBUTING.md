# Contributing

## Toolchain

This project uses Rust **1.100** (edition 2024). The pinned toolchain is defined
in `rust-toolchain.toml` — running `cargo build` will automatically use it if
you have `rustup` installed.

The Python harness (`dev/release_oracle`) is pinned with
[uv](https://docs.astral.sh/uv/): `pyproject.toml` + `uv.lock` fix the interpreter
floor and every dependency, so two runs of the same gate read the data with the
same reader — an oracle that moves under you grades nothing.

```bash
uv sync                  # once per clone
make release-oracle      # the gate, through `uv run python`
```

The oracle's DuckDB session lives in ONE place, `dev/release_oracle/duck.py`: it
attaches the stand engines and, via `INSTALL bigquery FROM community`, reads
BigQuery directly — a second implementation beside the `bq` CLI, so a
disagreement between them is a finding. An absent credential is a SKIP the cell
names (`bq_target()` returns `None`), never an empty result that reads as
agreement.

## Fast optimised build

```bash
cargo build --profile local --bin rivet   # target/local/rivet
```

`local` is `release` without link-time optimisation and with incremental builds. After an edit in one
engine crate it rebuilds in seconds, where `cargo build --release` takes minutes. The binary spends
more CPU than a release build, so never use it for a performance measurement, the release gate or a
published artifact.

## Before submitting changes

```bash
make pr-ready                  # optional: all a PR must pass in one local run; CI runs the full suite on every PR
make pr-ready ARGS=--fast      # the same without mutation testing (reported NOT RUN, never omitted)
make live CMD="cargo nextest run --run-ignored only -E 'test(name)'"   # a live run, in a machine-wide slot
make hunt-dry ARGS=--auto      # plan a bug hunt (dev/pytools/hunt.py; ARGS=--list-lenses, LENS=cdc); make hunt runs it
make fix-dry ARGS="--hunt target/hunt/<dir> --classes C1"   # plan a fix round (dev/pytools/fix.py); make fix ARGS="--go ..." runs it, never merges
```

`make pr-ready` runs the offline suite, clippy with default features and with
`--no-default-features --features jemalloc`, `cargo mutants --in-diff` over the
branch, and the PR rules (`dev/pytools/pr_ready.py`), which the `PR rules`
workflow enforces on the PR itself:

- commit messages and the PR title/body are English, and never put fix/close/resolve before `#N` (write `see #N`);
- a raised ratchet pin (any line or block marked `ratchet-pin:`) is named in a
  `## Ratchets raised` section of the PR body, on a line that carries the pin name, its step right after the name
  (`name +N` or `name old -> new` with `old` the base value), a date `YYYY-MM-DD` and a short reason; the PR rules
  compare the measured pin against the merge base and fail a raise larger than the declared step, a step that does not
  follow the exact name, or a line without a date and a reason. Prefer `+N`: it does not go stale when another PR lands first. Lowering one needs nothing;
- a pin whose marker names `count <pathspec> <regex>`, or `rows <pathspec> <row start regex> || <regex a row holds>`,
  is measured from the tree (`pr_ready.py pins`): there is no number to type and no history line to keep (`git log` is the history),
  so two branches that each raise such a pin by 1 do not edit the same line. A pin without such a marker is still a literal and can conflict;
- every `ratchet-pin:` marker carries `(review YYYY-MM-DD)` right after its name, before `sum`, `count` or `min`; the date is a
  calendar day at most 180 days away, and the same rule holds for every `SKIP_ALLOWED` reason (`(review YYYY-MM-DD)`), every known-red
  entry and every `EXCUSES` entry (their `expires`). A malformed, missing or far date fails the PR rules; a passed one fails
  `make pr-ready` and the nightly run (`dev/pytools/review_dates.py check`);
- a change under `src/` adds a changelog fragment, one file under `changelog.d/` in the
  CHANGELOG entry format (see `changelog.d/README.md`), or the PR body says
  `No user-visible change`. Fragments keep open pull requests from conflicting on the top
  of CHANGELOG.md; `dev/pytools/changelog.py assemble` folds them in before a release.

Live runs (`make test-live`, `make live`, the type matrices, the soak) wait for one of
`LIVE_SLOTS` (default 2) machine-wide slots; the release gate takes all of them.

To catch the fmt + clippy failures locally *before* committing, enable the
version-controlled git hooks (once per clone):

```bash
git config core.hooksPath .githooks
```

With the hooks enabled:

- **Every hook** (and `make pr-ready`) puts the checkout's own `.venv/bin` first on `PATH` (`.githooks/repo-venv`), so
  `python3` and the tests the hooks run use the locked packages (yaml among them) whatever `python3` your shell finds first.
  A checkout without `.venv` is refused with the remedy: `uv sync --frozen --python 3.12`. `dev/pytools/hooks_venv.py --self-test` grades it.
- **`pre-commit`** mirrors the CI fmt + clippy + audit gates and keeps
  code-derived docs in sync: it runs cargo fmt/clippy, builds the rivet binary,
  regenerates the JSON schema + reference docs and stages them into your commit
  (`git add -u schemas docs`), and runs cargo deny check when installed — bypass with
  `git commit --no-verify`.
- **`commit-msg`** refuses Cyrillic or a closing
  keyword before `#N` in the message.
- **`post-merge`** trims the worktree's own `target/` after a merge (also after a
  conflicted merge finished with `git commit`, through `post-commit`): `cargo clean`
  when the merge changed `Cargo.lock`, else only `debug/incremental` and
  `release/incremental`. It skips a `target` that is a symlink or has no
  `CACHEDIR.TAG`, a `CARGO_TARGET_DIR` that names anything but this worktree's
  `target/`, and any target that a running process holds (executable, cwd or an
  open file, read with `lsof`). It never fails the merge. `--no-verify` does not
  skip it (git runs `post-merge` and `post-commit` regardless); the bypass is
  `git -c core.hooksPath=/dev/null merge ...`, which skips every hook.
- **`pre-push`** checks that `Cargo.lock` is in sync (`cargo metadata --locked`), runs
  `cargo publish --locked --dry-run` on a crate version bump and applies the commit-message
  rules. It runs no tests: CI `Tests` does — bypass with `git push --no-verify`.

CI still enforces all of them regardless.

## Documentation governance

The canonical user-facing docs live in `docs/`. Before adding or editing documentation:

1. **One question → one canonical location.** Check whether an existing document already owns the answer. Prefer updating it over creating a new file.
2. **Know the role of the document you are editing.**
   - `README.md` — product landing page: description, install, documentation links, milestones. Nothing else.
   - `docs/README.md` — navigation hub for all user docs.
   - `docs/getting-started.md` — first-run onboarding only. Linear, no detours.
   - `docs/modes/*`, `docs/destinations/*`, `docs/pilot/*` — task guides: when to use something, trade-offs, realistic examples.
   - `docs/reference/*` — exact field/flag/command definitions. No onboarding content.
   - `docs/architecture.md` — pipeline, traits, memory model, source layout.
   - `rivet_roadmap.md` — strategy + execution tracker. Not part of the user onboarding path.
   - `CHANGELOG.md` — release notes only. Feature descriptions belong in `docs/`.
   - `dev/USER_TEST_PLAN.md` — internal UAT checklist. Not user onboarding.
3. **`docs/` is the only canonical user-facing documentation space.** New user content goes in `docs/`, not in root-level markdown files.
4. **Do not add onboarding material to reference docs**, and do not add field-by-field reference detail to task guides.
5. **Every new doc must declare its role** — who it is for, when to read it, and what canonical question it answers.

PR checklist for documentation changes:
- What role does this doc serve?
- Why is an existing doc not sufficient?
- What canonical question does it answer?

## Documentation language

All **user-facing documentation** must be in **English**, including:

- Markdown in the repository (`README.md`, `CHANGELOG.md`, this file, and any future docs)
- Comments in `dev/*.sh` and other scripts meant for operators or contributors
- `clap` help strings and `about` text in `src/main.rs` and related binaries
- Inline comments in example YAML configs when they explain behavior to humans

Rust API docs (`///` on public items) should also be English when added.

## Tests

- Before submitting changes run the tests they affect, `cargo nextest run -E '<filter>'` (see below for why not plain `cargo test`); CI runs the full offline suite.
- For database-dependent behavior, use the Docker Compose services and scripts under `dev/`.
- Regression matrix harnesses live under [`dev/matrices/`](dev/matrices/README.md) — run `python3 -m dev.pytools.matrices --tier=pr` before release.
- New code should include unit tests. Integration tests go in `tests/`.
- Golden tests (exact output comparisons) are preferred for format/serialization code.

### Running tests

Tests run under [cargo-nextest](https://nexte.st) — it executes each test in its own process:

```bash
cargo install cargo-nextest --locked    # one-time
cargo nextest run                        # offline suite (live tests are #[ignore], skipped)

# Live engine tests need the docker services first:
docker compose up -d                     # services match docker-compose.yaml
make test-live                           # sweep stale fixtures, then run offline + live
```

A killed live run (slow-timeout / Ctrl-C) skips the per-test table cleanup, so `make test-live` first
runs `make sweep-test-db` to drop any `<prefix>_<pid>r<counter>` object (tables, PostgreSQL slots, Mongo
databases and collections) whose `<pid>` is no longer running, on every source in `dev/stand/registry.yaml`.
It is safe to run by hand anytime, even beside a live run: a running process's objects are never touched.
`make sweep-test-cloud` also drops leftover disposable BigQuery datasets (`rivet_tmp_*`), only with `RIVET_WAREHOUSE_LIVE=bigquery|all` (the release gate sweeps with `make sweep-test-cloud-gate`); run it only when
no gate or live run is in flight. The registry is the one list of stand endpoints and dataset names.

The offline integration tests are consolidated into single binaries (`tests/offline_suite.rs`,
`tests/live_suite.rs`) to keep link time down. **Run them with nextest, not plain `cargo test`** — the
consolidated binaries run their tests as threads in one process, so without nextest's per-test process
isolation a crashing or global-state test can take its siblings down with it. CI runs them under nextest.

## Architecture

The codebase is organized into focused modules:

| Module | Purpose |
|--------|---------|
| `config/` | YAML parsing, validation, variable resolution |
| `source/` | Database connectors (PostgreSQL, MySQL, SQL Server, MongoDB), CDC adapters, TLS, query shaping |
| `pipeline/` | Export orchestration, retry, chunking, validation, plan/apply, reconcile, repair |
| `plan/` | Plan artifacts, source-aware prioritization, reconcile / repair contracts |
| `format/` | Parquet and CSV writers |
| `destination/` | Local, S3, GCS, Azure Blob, stdout |
| `state/` | Backend-pluggable state store (SQLite default, PostgreSQL via RIVET_STATE_URL) with versioned migrations (cursor, manifest, metrics, checkpoint, progression) |
| `preflight/` | Health checks, EXPLAIN analysis, recommendations, doctor |
| `init/` | `rivet init` scaffolding + discovery artifact |
| `tuning/` | Tuning profiles (fast / balanced / safe), memory-adaptive batch sizing |
| `quality.rs` | Data quality checks (row count, nulls, uniqueness) |
| `enrich.rs` | Meta columns (_rivet_exported_at, _rivet_row_hash via xxh3_128) |
| `notify.rs` | Slack notifications |
| `resource.rs` | RSS memory monitoring |

See [docs/architecture.md](docs/architecture.md) for the data-flow diagram,
the trait surface, and the memory model.
