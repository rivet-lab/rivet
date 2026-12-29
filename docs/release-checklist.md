# Release Checklist

The evergreen, version-agnostic checklist that gates every Rivet tag.  Treat
this as **operator discipline**, not as a CI substitute — most items here are
already enforced by automated gates (PR CI, nightly, semantic gates).  The
checklist names them so a release reviewer can see *what was confirmed* and
*how* without grepping the workflows.

---

## Scope of this document

| In scope | Out of scope |
|---|---|
| What must be green before tagging | One-off perf reports per release |
| What must be smoke-tested manually | Marketing copy / changelog drafting style |
| What must be updated in docs alongside the binary | `cargo publish` mechanics (handled by `release.yml`) |

Tag creation itself is automated by `.github/workflows/release.yml`.  This
checklist is what a maintainer fills out **before** pushing the tag.

---

## 1. Config / schema

- [ ] `cargo test schema_drift` — checked-in `schemas/rivet.schema.json`
      matches the running binary.
- [ ] `rivet schema config | diff - schemas/rivet.schema.json` — no drift.
- [ ] All sample configs in `examples/` parse + validate (offline):
      `cargo test -p rivet-cli-config --test examples_parse`
      *(loads every `examples/*.yaml` through `Config::from_yaml`; no DB/network).*
- [ ] `crates/rivet-config/tests/config_parse_errors.rs` — unknown-field + did-you-mean
      regression suite green.

## 2. Local extraction

- [ ] `cargo test --release` — full offline suite (~1300 tests).
- [ ] `make seed-release` — the 1M-row `content_items` fixture the pressure test
      needs. The everyday `make seed-db` seeds 60k, and
      `live_content_load::pg_full_content_export_max_pressure` FAILS (it does not
      skip) below 1M, so the live matrix below cannot go green without this.
      Same native seed files, deterministic across engines — only the size differs.
- [ ] `cargo test --release -- --ignored` — full live matrix (PG + MySQL,
      MinIO, fake-gcs, Toxiproxy).  Includes the **type golden** parity
      pair on Postgres + MySQL.
- [ ] Postgres + MySQL `e2e` smoke — `python3 -m dev.pytools.e2e` covers the
      83-assertion end-to-end flow.
- [ ] Parquet output round-trips through `arrow-rs` reader (covered by
      `live_parquet_roundtrip` + `live_type_golden`).
- [ ] CSV output round-trips through `csv` reader (covered by
      `format_golden`).
- [ ] `--validate` and `--reconcile` exit zero on a clean run; non-zero
      on a tampered manifest (covered by
      `live_reconcile_repair`, `validate_regression`).
- [ ] Resume after `kill -9` mid-export keeps the prior `_SUCCESS` and
      converges on retry (covered by `live_crash_recovery`,
      `live_chunked_recovery`).

- [ ] The release gate's `harness · nextest-grading` cell is PASS — a parser that
      reads `FAIL + LEAK` as green would turn failed Rig cells green, so a gate
      with this cell red (or absent) is not a verdict at all.

## 3. Cloud smoke (manual)

> Per-PR CI uses MinIO and fake-gcs containers.  Real-cloud verification
> is operator-driven and recorded in
> [docs/cloud-smoke-tests.md](cloud-smoke-tests.md).

- [ ] S3 — `run` + `validate` + `validate --date` + `validate --prefix`.
- [ ] GCS — `run` + `validate` + `validate --date` + `validate --prefix`.
- [ ] Azure (account key) — `run` + `validate`.
- [ ] Azure (SAS token) — `run` + `validate`; SAS-expiry preflight fires
      on a token < 60 min from `se=`.
- [ ] Failed source auth does **not** leak the URL password into stderr,
      `summary.json`, `summary.md`, manifest, or journal.
- [ ] Failed destination auth does **not** leak credentials into the
      same set of artifacts.
- [ ] Update the "Last manually verified" date in
      [docs/cloud-smoke-tests.md](cloud-smoke-tests.md).
- [ ] Update the corresponding row in
      [docs/reliability-matrix.md § Destination coverage](reliability-matrix.md#destination-coverage).

## 4. Security

- [ ] `cargo deny check` — no unpatched advisories, license, ban or source violations.
- [ ] Secret-redaction tests green: `crates/rivet-config/tests/config_secrets.rs`.
- [ ] No new code path emits raw `DATABASE_URL` / `RIVET_STATE_URL` / cloud
      keys into logs, summaries, manifest, journal, or panic backtraces.
      Search: `rg -n 'url|password|secret_key|account_key|sas_token' src/`
      after the diff and audit any new emitter.

## 5. Docs

- [ ] README quickstart matches the CLI surface (`rivet --help`).
- [ ] `python3 dev/pytools/changelog.py assemble` folded every `changelog.d/` fragment into
      `## Unreleased`, and that section was renamed to the new version heading.
- [ ] CHANGELOG updated under the new version heading.
- [ ] Cloud smoke verification date in
      [docs/cloud-smoke-tests.md](cloud-smoke-tests.md) is current.
- [ ] [docs/reliability-matrix.md](reliability-matrix.md) reflects any
      coverage tier changes.
- [ ] [docs/reference/cli.md](reference/cli.md) describes any new flag
      or subcommand.
- [ ] If the version bumps the schema version, `schemas/latest/`
      mirror is regenerated.
- [ ] The docs/gifs GIFs show this release's output: `python3 -m dev.release_oracle.gifs` says every tape is current.
      If it names stale tapes, run the printed `python3 -m dev.pytools.render_gifs NAME... && python3 -m dev.release_oracle.gifs --bless NAME...`
      (vhs and a live stand, see [docs/gifs/README.md](gifs/README.md)) merge the result, then run the gate on that commit.
      `release.py` refuses the tag with the same commands; the gate reports a stale GIF as a non-blocking line only.

## 6. Backward compatibility

For non-major releases:

- [ ] Old configs without the new fields still parse and run.
- [ ] State-DB migration roundtrip green: `crates/rivet-state/tests/state_compat.rs`
      (v1 → vN).
- [ ] CLI flag contract unchanged at the offline level
      (`tests/offline/cli_contract.rs`).

## 7. Release artifacts

- [ ] `cargo build --release` succeeds on Linux x86_64 (PR CI build job).
- [ ] `release.yml` cross-build matrix green (Linux x86_64/arm64,
      macOS arm64/Intel).
- [ ] Docker image (multi-arch via native amd64+arm64 runners) tagged.
- [ ] `release.yml` pushed the formula to
      [`rivet-lab/homebrew-tap`](https://github.com/rivet-lab/homebrew-tap) (the step fails the
      job when it cannot), and `brew install rivet-lab/tap/rivet` installs the new version.
- [ ] crates.io publish dry-run: `python3 -m dev.pytools.publish_crates --check` — **automated**: the
      hosted half of the gate runs it on the release commit (job `Packages as crates.io hands them out`), the
      `pre-push` hook whenever the branch bumps the version vs `main`, and `release.yml` before it uploads (this box is the manual backstop if hooks are bypassed).
- [ ] The crates.io token in `CARGO_REGISTRY_TOKEN` has the scopes `publish-new` and `publish-update` and
      covers `rivet-cli*`: a release that adds a crate creates it.
- [ ] A release that adds more than 5 crates: `Publish to crates.io` waits about 10 minutes for each further
      one (the crates.io limit). A failed job is run again as it is; it uploads only what is missing.

## 8. Satellite pre-flight

Two light machines check the gate's sha beside the release gate, with `dev/pytools/satellite.py`. Each
profile writes `verdict.json` and `logs/`; a check is `PASS`, `FAIL` or `NOT-RUN` with its first failing
line, and a `NOT-RUN` never counts as a `PASS`.

| Profile | Command | Checks |
|---|---|---|
| Linux x86_64 | `python3 dev/pytools/satellite.py remote --sha SHA --publish` | checkout, `cargo build --release` (wall time), offline suite, pilot scenario, cleanup |
| Mac | `python3 dev/pytools/satellite.py mac --sha SHA --repo DIR --release-date YYYY-MM-DD` | `changelog.py assemble` dry run, lychee, agnix, gitleaks, `known_red.py` expiry, BigQuery and Snowflake smoke |

The pilot scenario is the pilot client's shape. The previous release runs an incremental export on SQLite
state, the binary under test continues on the same state, the previous release runs again; the destination
is re-read with pyarrow and compared with the source rows, never with rivet's own counters. A second run of
one export started while the first holds the lease must be refused. The sources are PostgreSQL and MySQL
containers published on `127.0.0.1` only.

Machines are named by the operator's environment, never in the repo: `RIVET_SATELLITE_HOST` (an ssh alias of
the Linux machine), `RIVET_GATE_LOGS_HOST` and `RIVET_GATE_LOGS_DIR` (where the gate keeps `<sha>/`; results
land in `<sha>/satellite-<label>/`). The Linux profile builds and tests into one cargo target dir that persists
across runs, `RIVET_SATELLITE_TARGET_DIR` (default `~/.cache/rivet-satellite/target`), so only the crate, LTO and
link remain after the first run; the built binary must still name the sha.

- [ ] A `pilot-*` check that is not `PASS` blocks the release.
- [ ] A `release-notes-*` check that is not `PASS` (a false release note) blocks the release.
- [ ] A `cloud-*` smoke that is `FAIL` in any attempt blocks: it is re-run once, a pass after a failure is `FLAKY` (not a pass) and keeps the first failure's line; `verdict.json` lists what blocks.
- [ ] Every other check is reported and decided by the release owner.

`dev/pytools/release.py` reads these verdicts at the tag: it refuses unless, for each profile (Linux, Mac), the latest
`verdict.json` of exactly the tagged sha under the gate host's logs directory (`--satellite-record DIR` when they were
published to another machine) has an empty `blocking` list and ran a `pilot-*` or `release-notes-*` check. Publish both
with `--publish`.

## 9. Which reds block the tag

Only a silent loss or a silent substitution at exit 0 blocks the tag: data that is missing, altered or
replaced while rivet reports success. A red that is a harness, stand or stale-cell defect does not. It gets
a dated entry in `dev/release_oracle/known_red.py` (or `open_defects.py`) saying why it is accepted and what
closes it, and ships as a known issue in the release notes.

## 10. Tagging a later commit on an earlier gate

After a green full gate for commit A, a later commit B may be tagged without a new full gate only when the
release binary built from B is byte-identical to the one the gate graded at A and the diff A..B touches only
`dev/`, `docs/`, `tests/`, `changelog.d/`, `.githooks/`, `CHANGELOG.md` and `.cargo/mutants.toml`.
Build B with `RIVET_GIT_SHA` set to the stamp A's binary prints (`rivet --version`), then run
`python3 dev/pytools/release.py --graded-sha A [--binary FILE]`: it compares the SHA-256 of that binary with the
`binary_sha256` the full-gate and island runs of A recorded, and reads every other record (seeded recall,
satellites) for A. A record without the hash, another path or a different hash keeps the refusal.

---

## What this checklist does *not* enforce

The point of being explicit:

- **Per-PR real-cloud CI.**  Too costly and noisy at the current project
  stage.  Real S3 / GCS / Azure runs are recorded manually in
  [docs/cloud-smoke-tests.md](cloud-smoke-tests.md).
- **24-hour soak tests.**  Not run.  Tracked in `rivet_roadmap.md`
  § 5.1 as P2 future work.
- **Release-artifact signing / SBOM.**  Tracked in `rivet_roadmap.md`
  § 5.1 as P1/P2 future work.  When shipped, this checklist gains a
  signature-verification step and an SBOM-generation step.
- **Cross-platform binary smoke.**  Per-PR `build-release` only builds
  Linux x86_64.  Release-tag builds run the full matrix; manual
  install verification on macOS and Linux arm64 is operator-driven.

---

## Updating this checklist

This document is intentionally evergreen.  Per-version perf evidence and
exhaustive test counts belong in the changelog or a dedicated report
(see `docs/archive/benchmark_report_v0.5.0.md` for the pattern).  Edit this file
only when:

1. A new gate becomes mandatory (add the row, link the test file).
2. A previous gate is automated end-to-end (move it from the manual
   section into the CI section, or strike it).
3. A new release artifact ships (e.g. a Snap package would add a row
   under § 7).
