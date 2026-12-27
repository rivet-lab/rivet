# ADR-0040: Product Invariants Hold by Construction, Each at One Seam, Each Graded by a Generated Matrix

- **Status:** Proposed. At this ADR's date only D3 (the PR-body check), D5 (the freezing ratchets) and the matrix registry are implemented; the owner seams of D1 are the target state.
- **Date:** 2026-11-10
- **Context:** The handover audits from 2026-10-28 to 2026-11-09 hold 627 unique findings in 41 patterns (`.claude/handoff/2026-11-10/pattern-catalogue.md`, not re-verified there). Five product families carry 201 of the 346 product findings: a credential (13), a value (27), entry parity (62), message truth (76) and a stop (23). Each fix closed its instance and the class came back next to it. The property matrices measure it, as their PRs report: `refusal_names_true_cause` 126 accepted RED cells (#906), `no_debris_after_stop` 16 to 17 RED per SQL engine (#909), `check_equals_run` `red=207` (#908), `no_silent_null` 6435 RED cells over its batch, CDC and load legs (#910); `no_secret_in_output` is #907.

  The cause is structural: each property is enforced at every call site separately instead of at one place every call site passes through.
  - Credentials are `String`: `url` and `password` (`src/config/source.rs:26`, `:36`), the raw load `url` (`src/config/load.rs:87`) and the ClickHouse load `url` (`src/config/load.rs:350`), the notification `webhook_url` (`src/config/notifications.rs:15`). Masking is a text scan, `redact_secrets` (`src/redact.rs:74`), over keyword pairs (`is_password_keyword`, `src/redact.rs:124`) and URL query keys (`redact_query_secrets`, `src/redact.rs:213`), applied by each sink that calls it. No `Secret` type exists in `src/`.
  - A converter decides a value it cannot read inside its own `match`. The delivery builders now refuse a non-NULL value no arm reads (`src/source/mssql/arrow_convert.rs:536` refuses before the `_ => b.append_null()` at `:545`; the decimal, uuid and bytes cells refuse at `:703`, `:723`, `:732`; MySQL since 43099914). What remains are 59 wildcard arms that answer `None`, `Ok(None)`, NULL or a default in the product code under `src/source/`: 35 in the Arrow converters, most in the value-checksum cell accessors of the MySQL, Postgres and SQL Server converters; one in the checksum of a list element (`src/source/value_checksum.rs:198`); 13 in the CDC decoders and the CDC partition guard; the rest in source modules where the arm answers no value (a warning, a proxy or grant probe).
  - check, doctor and plan re-implement decisions of run instead of calling them: 20 PR-SEAM-COPY findings (9 confirmed) in the catalogue.
  - The exit class of an uncoded error comes partly from message text: `classify_exit` (`src/error.rs:570`) returns Retryable when `retry::classify_error` calls it transient (`src/error.rs:581`), and `classify_error` (`src/error/retry.rs:128`) falls back to `msg.contains` needles after its typed checks (`src/error/retry.rs:215`, plus the ORA code lists of `is_oracle_capacity` `:465` and `is_oracle_lost_session` `:507`).
  - Output parts are not owned by a run, publication is not atomic, and cleanup depends on whoever remembers it (the RED cells of #909).

  The tests had the same shape as the code: one hand-written test per instance and hand-synced ledgers. A new command, type, sink or leg had no cell until someone wrote one.

---

## Decision

### D1 - Five invariants, one owner seam each

| # | Invariant | Owner seam (the only place that decides) | Made impossible to bypass by | Matrix |
|---|---|---|---|---|
| I1 | No credential reaches any output | a `Secret` newtype: `Display`/`Debug` print `REDACTED`; the raw value only via `.expose()` at connect | the type: no `String` credential slot in source, state, load or notification config | `no_secret_in_output` |
| I2 | A non-NULL source value is delivered equal, or refused with a code | one compatibility table `source type x override -> read / refuse`, read by check and run before any read | converters have no wildcard arm that answers NULL; an unlisted pair is a compile error or a coded refusal | `no_silent_null` |
| I3 | A pre-run command passes only what run will do from config, catalog and server settings, and refuses with run's code; a refusal only a value decides (`VALUE_CODES`) belongs to run | one planning function that run executes; check, doctor and plan call it and stop before the first write | no pre-run command holds its own copy of a run decision | `check_equals_run` |
| I4 | Every refusal is coded, names the true cause, and its remedy works | typed errors; one precheck pipeline in a fixed order for every command; a remedy names a command from the clap tree | the exit class is decided by the error type, never by message text; remedies are checked against `rivet schema cli` (`SchemaKind::Cli`, `src/cli/args.rs:675`) | `refusal_names_true_cause` |
| I5 | After any stop no debris is left, and a re-run equals an uninterrupted run | a per-run staging directory; atomic publish by manifest; the run that owns the staging removes it | no writer writes into the published location directly | `no_debris_after_stop` |

I2's one table is made of two parts that do not contradict ADR-0038: the types every engine reads the same way are decided once by `CommonKind` (`src/types/kind.rs`, ADR-0038 amendment of 2026-11-20), the types only an engine carries stay in that engine's own table, and the value decoders stay per engine.

Rejected for I5: cleaning orphan parts on the next run. It keeps "who owns this file" a guess made after the fact; a per-run directory makes ownership a property of the path.

The five names are registered once, in `PROPERTIES` (`dev/release_oracle/properties.py`). A matrix is found on the tree by its `property_<name>` files under `tests/offline`, `tests/live`, `dev/release_oracle` and `dev/pytools`. The gate stage `verify_property_matrices` writes a FAIL row for a registered property with no matrix on the tree, and for a `property_*` file that grades no registered property.

### D2 - The matrix is generated from the code, not from a list

Each matrix takes its axes from the product itself: the CLI tree (`rivet schema cli`), `schemas/rivet.schema.json`, the engine, mode, target and type enums, the error registry, the sink list. Per-value data sits in a `match` with no `_` arm. A new command, type, sink or leg joins the matrix by existing; until a cell grades it, it is a `NOT_GRADED` row that is never counted green.

### D3 - A new feature declares its invariants before code

A PR that changes a path where a command (`src/cli/`), a config field (`src/config/`), a source or type converter (`src/source/`, `src/types/`), a destination or output sink (`src/destination/`, `src/format/`) or a write leg (`src/load/`) lives answers, for each of I1-I5 under `## Invariants`: does it touch the invariant, which seam it goes through, and which matrix cell grades it. "Not applicable" is an answer; silence is not. `dev/pytools/pr_ready.py` (`invariants_verdict`, paths in `SEAMS`) fails the PR-rules job when the section or an answer is missing, and fails when a path in `SEAMS` is gone from the tree.

### D4 - A fix closes the class at the seam, or it is not a fix

A defect in one of the five classes is fixed in the owner seam, not at the call site, and is proven by the whole matrix: RED on main, GREEN on the branch. A call-site patch is accepted only as a stop-gap with a ledger row naming the seam PR that removes it.

### D5 - Text scanners and call-site shapes only shrink

Until the seams land, the call-site shapes they replace stay as a safety net and may only shrink. `tests/offline/invariant_ratchets.rs` counts each by a structural read of the product code (comments, literals' contents and `#[cfg(test)]` items left out) and holds each site as one line of `tests/offline/ledgers/<pin>.txt` (a stable id, a date and the reason it stays):

| Ledger | Sites |
|---|---|
| `wildcard-null-arms` | wildcard arms (`_`, `Some(_)`, `Err(_)`, guards dropped) answering NULL, `None`, `Ok(None)` or a default, in every file under `src/source/` |
| `credential-string-fields` | struct and enum-variant fields in `crates/rivet-config/src/config/` typed `String` / `Option<String>` (by any path, with comments between tokens, also in a macro body) whose name ends in a credential word (`*_env`, `*_file`, `*_path` and secret-manager names such as `url_secret` are references, not credentials). Held by the ast-grep rule `lint/ast-grep/rules/credential-field-is-secret.yml` (`make lint-ast`, CI Clippy job): any site fails. In the rest of `src/` and every crate the rule `lint/ast-grep/rules/secret-named-field-is-secret.yml` holds the names that mean only a secret (`password`, `token`, `api_key`, `url`); a bare `key`, `*_uri` or `gcs_url` there names an object or a row, not a credential. |
| `redaction-text-needles` | literals the redaction scanner searches for, compares to or lists in `src/redact.rs` |

The retry verdict left this list: `classify_error` reads the type, the driver's number or the code of an error, and `no_retry_or_exit_verdict_reads_the_text_of_an_error` holds zero searched literals in `error.rs` and `error/retry.rs` of `rivet-core`, with no ledger.

A site with no ledger line fails with its id and the seam to use; a ledger line whose site is gone fails until the line is deleted. No number is kept, so two PRs touching different sites touch different lines. `tests/offline/silent_degrade_ratchet.rs` keeps its own hand list of degrade shapes under `src/source/`; the new count is per match arm and catches a shape that list does not spell. The hand ledgers (`docs/*-matrix.yaml`) are not counted here.

There is no count for I3: the copies of a run decision in check, doctor and plan have no syntactic shape a scanner can read; `check_equals_run` grades them by behaviour.

---

## Consequences

- Five root PRs, one per invariant, each proven by its matrix. I1 and I2 were approved on 2026-11-08; I3, I4 and I5 follow.
- Release 0.33 ships when the five matrices are green on main with their ledgers empty or each remaining row tied to an open seam PR. Until each matrix is on main, the gate's `property matrices` stage is red for it.
- A seam PR lowers the D5 pin it makes redundant in the same PR.
- Not covered by this ADR, and candidates for the same treatment: state, lease and checkpoint identity (one key for export + source + destination); docs checked against clap, schema and the error registry; network calls x silent peer.
- Cost: a seam refactor touches every call site of its class once. The alternative measured over two weeks is one new instance per audit per class.

---

## Amendment (2026-12-25): a refusal known before the run is graded on every pre-run command

**Why.** A search of 2026-12-25 found seven decisions written twice whose copies already answered differently. `check_equals_run` was green on the same code. Measured on 710923f over five engines (1862 PASS, 78 accepted RED, 119 NOT_GRADED):

- 19 of the 23 stored-state codes were printed as NOT_GRADED in a passing test. Three of them were among the seven.
- An accepted RED row named a command and two codes, not a cell, so a new cell with the same codes was accepted too.
- `check` and `doctor` asked again after each of 2461 refused runs of the existing live tests differed from `run` in about twenty more cases, most of them stored state and the destination prefix.

"One error code is raised in one place" was considered and is not the rule: 118 of the 235 codes are raised in more than one function, many for a good reason (each engine's converter refuses its own value), and it would have caught none of the seven. Their code was raised in one place, or there was no code; `check` did not ask that place.

I3 now reads: a pre-run command passes only what `run` will do from the config, the catalog, the server settings, **the stored state and the destination prefix**.

### D6 - The code axis of I3

1. The phase table (`tests/scenarios/src/phase.rs`) holds every registered code and does not compile without a new one. Its row for a code says when the code is decided: before the run (config, catalog, server settings, stored state, destination prefix) or later (a value, the run itself, a service that stops answering it, a flag of `run`, another command).
2. A code decided before the run names its cell: an offline probe, a `check_equals_run` case, or a live test that provokes it with a plain `run`. A row with no cell does not compile.
3. In that cell `check`, `doctor` and `plan` refuse with the code and exit of `run`. The live rig asks them after every refused plain `run`, so each existing refusal test is a cell and no second matrix is written. A `run` with a flag the pre-run commands do not take (`--resume`, `--force`) is not compared, a `run --strict` is compared with `check --strict`, and `plan` is asked for a batch export only: it plans no change stream.
4. A code that is decided before the run in one case and by a value in another (`SOURCE_CDC_TRUNCATED`: a table created again, or a truncate in the log) is compared only in the cells its row names.
5. A cell names the code it provokes. A cell in which `run` ends otherwise is RED, not NOT_GRADED.
6. An accepted RED row names its mode and shape. The list only shrinks, and a new cell never enters it.
7. The matrix blocks a pull request: one CI job per engine, required through the `Tests` check. The comparison inside the other live tests runs nightly.

What it does not catch: a second copy that has no code of its own and still answers the same. It is caught when the copies disagree on a cell. A result that differs without a refusal (rows lost with exit 0) is graded by the delivered rows, not by this axis.

### D7 - Limits on size

A class that collects decisions is where a second copy goes unseen. Owner's numbers of 2026-12-25, with no exception list:

| Limit | Number | How it is counted |
|---|---|---|
| own fields of a struct | 10 | every field that is not plain `pub`; a fully open record does not count |
| own methods of a type | 30 | summed over its inherent `impl` blocks |
| length of a function | 150 code lines, then 100 | clippy `too_many_lines` |

Each limit lands as a lint at zero hits, after the types over it are split; until then nothing holds it.

### State of the amendment

Built with it: the phase of every code and the cell of every code decided before the run (D6.1, D6.2; the phase table names a graded scenario row that holds the code, checked when it compiles), the shape-bound accepted list (D6.6), setting cases that must provoke their own code (D6.5), six more offline probes, the CI job (D6.7), and the comparison in the live rig (D6.3, D6.4; `Rig::held_to_the_pre_run_commands`, with no exception list).
