# Rivet developer shortcuts.
# Requires Rust 1.94+ (see rust-toolchain.toml if present).

# The Python harness runs through its pin (pyproject.toml + uv.lock), so the
# oracle's reader is the same one on every run — `uv run` resolves the locked
# environment, creating it on first use. Override for a bare interpreter:
# `make release-oracle PY=python3` (then the duckdb-backed cells need duckdb
# installed some other way).
PY ?= uv run python

# Live runs share the machine through LIVE_SLOTS slots (dev/pytools/live_slot.py, OS file
# locks): every live target below waits for a free slot, and the release gate takes all of them.
LIVE_SLOTS ?= 2
LIVE = python3 dev/pytools/live_slot.py --slots $(LIVE_SLOTS) --
LIVE_ALL = python3 dev/pytools/live_slot.py --slots $(LIVE_SLOTS) --all --

.PHONY: pr-ready live property-refusal-names-true-cause-live
pr-ready:  ## Everything a PR must pass before it is opened; paste the summary block into the PR body. ARGS=--fast skips mutants (reported NOT RUN); ARGS='--body FILE' grades the PR body's declarations.
	. ./.githooks/repo-venv && python3 dev/pytools/pr_ready.py run $(ARGS)

HUNT = python3 -m dev.pytools.hunt $(if $(LENS),--lens "$(LENS)",) $(if $(RULES),--rules "$(RULES)",) $(ARGS)

.PHONY: hunt hunt-dry
hunt:  ## Bug hunt (dev/pytools/hunt.py): architect lenses, a sweeper per rule and KEY CLAIM, a merge, one verifier pass. LENS=preset|"text" (ARGS=--list-lenses), ARGS=--auto (next lenses in rotation + changed seams), ARGS="--lenses a,b", RULES="title;title", ARGS="--close C3 --pr 812". Paid and long: run it detached.
	$(HUNT)

hunt-dry:  ## The runs `make hunt` would start (agent, predicate, cwd, budget, output), without calling claude or making the worktree.
	$(HUNT) --dry-run

FIX = python3 -m dev.pytools.fix $(ARGS)

.PHONY: fix fix-dry
fix:  ## Fix round (dev/pytools/fix.py): accepted hunt classes to verified PRs, never merged. ARGS="--go --hunt target/hunt/<dir> --classes C1,C3" (--parallel 2, --budget-usd per class, --resume, --only STEP, --force-class ID, --record-closed). Paid and long: run it detached.
	$(FIX)

fix-dry:  ## The plan of a fix round (roles, lanes, branches, budgets) without calling claude. ARGS="--hunt target/hunt/<dir> --classes C1,C3"; a --go in ARGS is dropped.
	python3 -m dev.pytools.fix $(filter-out --go,$(ARGS))

.PHONY: error-sites
error-sites:  ## Regenerate docs/error-sites.md: the offline battery and the live suite under cargo llvm-cov (needs the stand; about an hour).
	python3 dev/pytools/error_sites.py measure
	python3 dev/pytools/error_sites.py report

.PHONY: crate-timing
crate-timing:  ## Incremental cargo check and cargo test --no-run after a code edit in src/load, median of N runs (ADR-0044 step 1). ARGS="--runs 7 --edit PATH".
	python3 -m dev.pytools.crate_timing $(ARGS)

.PHONY: affected-crates
affected-crates:  ## The workspace packages the diff from the merge base with BASE (default origin/main) affects, as CI selects them (ADR-0044 step 8). ARGS="--format nextest --explain".
	python3 -m dev.pytools.affected_crates --base $(or $(BASE),origin/main) $(ARGS)

STMT_ENGINE ?= mysql
.PHONY: statement-truth-up statement-truth-down statement-truth-generate statement-truth-check
statement-truth-up:  ## Start the statement-truth stand of STMT_ENGINE and wait until it is healthy (docs/statement-truth.md).
	python3 dev/pytools/statement_truth.py $(STMT_ENGINE) up

statement-truth-down:  ## Remove the statement-truth stand containers (the stand services only).
	python3 dev/pytools/statement_truth.py $(STMT_ENGINE) down

statement-truth-generate:  ## Rewrite dev/fixtures/statement_truth/<engine>/ from what the stand's servers do (about an hour).
	python3 dev/pytools/statement_truth.py $(STMT_ENGINE) generate

statement-truth-check:  ## Regenerate the corpus from the stand and diff it against the committed fixtures; exit 1 on any difference.
	python3 dev/pytools/statement_truth.py $(STMT_ENGINE) check

live:  ## Any live command inside a slot: make live CMD="cargo nextest run --run-ignored only -E 'test(x)'"
	$(LIVE) $(CMD)

property-refusal-names-true-cause-live:  ## Property P4 with the stand: offline verdicts plus each refusal sabotage cell through live_slot (grades the stand NOT_GRADED rows).
	$(LIVE) python3 dev/pytools/property_refusal_names_true_cause.py live

.PHONY: test-types test-types-live test-types-property test-types-validators test-types-bigquery test-types-snowflake sweep-test-db sweep-test-cloud sweep-test-cloud-gate test-live seed-release seed-db seed-postgres seed-mysql seed-mssql seed-mongo seed-oracle seed-garbage seed-garbage-postgres seed-garbage-mysql seed-garbage-mssql

# PR-fast: offline type-mapping contracts (no docker).
test-types:
	cargo test --test type_roundtrip contract_

# Full type matrix: MySQL + PostgreSQL × Parquet + CSV (docker required).
test-types-live:
	$(LIVE) cargo test --test type_roundtrip -- --include-ignored

# Property-based value round-trip (OPT-3): random in-range values → MySQL →
# Parquet → read-back, asserting every value survives. Requires `docker compose
# up -d mysql`. Tune case count with PROPTEST_CASES (default 12).
test-types-property:
	$(LIVE) cargo test --test type_roundtrip mysql_value_roundtrip -- --ignored

# Independent-reader validators: PG/MySQL matrix → Parquet → {DuckDB, ClickHouse}.
# Requires `docker compose up -d postgres mysql duckdb clickhouse` first.
# See ADR-0014; the duckdb + clickhouse services are oracles for the Parquet
# layer, not productive components.
test-types-validators:
	$(LIVE) cargo test --test type_roundtrip duckdb_validates -- --ignored --test-threads=1
	$(LIVE) cargo test --test type_roundtrip clickhouse_validates -- --ignored --test-threads=1

# Cloud validator: PG/MySQL matrix → Parquet → BigQuery; runs only with RIVET_WAREHOUSE_LIVE=bigquery|all.
test-types-bigquery:
	$(LIVE) $(PY) -m dev.pytools.warehouse_env -- cargo test --test type_roundtrip bigquery_validates -- --include-ignored --test-threads=1

# Cloud validator: PG matrix → Parquet → Snowflake; runs only with RIVET_WAREHOUSE_LIVE=snowflake|all (needs the `snow` CLI).
test-types-snowflake:
	$(LIVE) $(PY) -m dev.pytools.warehouse_env -- cargo test --test type_roundtrip snowflake_validates -- --include-ignored --test-threads=1

# Drop test-fixture tables left behind by INTERRUPTED live runs (a killed test
# process skips the RAII Drop guard, so the slow cloud suites can leak
# `<prefix>_<pid>_<counter>` tables into the shared `rivet` fixture DB). Safe
# anytime — only touches those fixtures, never the init.sql / seeds/fixture tables.
# Best-effort per engine: a down service is skipped. See dev/pytools/sweep.py.
sweep-test-db:
	$(PY) -m dev.pytools.sweep test-cruft

# Also the cloud: BigQuery rivet_tmp_* datasets and rivet_e2e tables, and GCS test-bucket objects,
# older than cloud_ttl_hours (dev/stand/registry.yaml), only with RIVET_WAREHOUSE_LIVE=bigquery|all.
sweep-test-cloud:
	$(PY) -m dev.pytools.sweep test-cruft --cloud

# The same sweep without the switch: what the release gate runs before and after itself.
sweep-test-cloud-gate:
	$(PY) -m dev.pytools.sweep test-cruft --cloud --gate

# Multi-hour soak on the CDC stand (NOT a release gate): sustained writes on all four engines,
# batch + CDC runs on a schedule, graded by an independent journal. See dev/soak/README.md.
# Smoke: `make soak SOAK_ARGS="--duration 10m"`. Output under dev/soak_runs/<timestamp>/.
SOAK_ARGS ?=
.PHONY: soak
soak:
	$(LIVE) $(PY) -m dev.pytools.soak $(SOAK_ARGS)

# Full live suite under nextest, sweeping stale fixtures first; a cloud warehouse only when RIVET_WAREHOUSE_LIVE names it.
# Requires `docker compose up -d` (postgres + mysql + the validator containers).
test-live: sweep-test-db sweep-test-cloud
	$(LIVE) $(PY) -m dev.pytools.warehouse_env -- cargo nextest run --run-ignored all
	@$(MAKE) --no-print-directory sweep-test-db sweep-test-cloud

# ── Fixture seed ────────────────────────────────────────────────────────────
SEED := $(PY) -m dev.pytools.seed_fixture --yes

seed-release:  ## Release-size fixture (1M content_items) on postgres, mysql and sqlserver.
	$(SEED) --source postgres --tier release
	$(SEED) --source mysql --tier release
	$(SEED) --source mssql --tier release --coalesce-rows 0

# Seed EVERY live database. A per-DB target below runs one engine at a time.
seed-db: seed-postgres seed-mysql seed-mssql seed-mongo seed-oracle
	$(PY) -m dev.pytools.stand_seed --load-absent
	$(PY) -m dev.pytools.stand_seed --read-back-seeded

seed-postgres:
	$(SEED) --source postgres --tier standard
	$(PY) -m dev.release_oracle.typed_seed --load postgres
	$(PY) -m dev.pytools.stand_seed --load-absent postgres
	$(PY) -m dev.pytools.stand_seed --read-back postgres

# Oracle 23ai Free: the classic + garbage schema, ported table-for-table from MySQL
# (deviations are listed in the script header). Runs as the stand's `rivet` user.
seed-oracle:
	docker compose exec -T oracle sqlplus -s rivet/rivet@localhost/FREEPDB1 < seeds/common/oracle.sql
	$(PY) -m dev.release_oracle.typed_seed --load oracle
	$(PY) -m dev.pytools.stand_seed --read-back oracle

seed-mysql:
	$(SEED) --source mysql --tier standard
	$(PY) -m dev.release_oracle.typed_seed --load mysql
	$(PY) -m dev.pytools.stand_seed --load-absent mysql
	$(PY) -m dev.pytools.stand_seed --read-back mysql

seed-mssql:
	docker compose exec -T mssql /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P 'Rivet_Passw0rd!' -C -b -i /dev/stdin < dev/mssql/init.sql
	$(SEED) --source mssql --tier standard --coalesce-rows 0
	$(PY) -m dev.release_oracle.typed_seed --load mssql
	$(PY) -m dev.pytools.stand_seed --load-absent mssql
	$(PY) -m dev.pytools.stand_seed --read-back mssql

.PHONY: typed-seed-coverage
typed-seed-coverage:
	$(PY) -m dev.release_oracle.typed_seed_coverage

# The one Mongo seed (seeds/mongo_seed.py) at demo sizes, loaded into the stand's `mongo` entry and read back.
MONGO_SEED_SIZES := RIVET_SEED_USERS=1000 RIVET_SEED_ORDERS=5000 RIVET_SEED_CONTENT_ITEMS=500 RIVET_SEED_WIDE_ROWS=20
seed-mongo:
	$(MONGO_SEED_SIZES) RIVET_MONGO_URI="$$($(PY) -m dev.pytools.stand_seed --url mongo)" $(PY) seeds/mongo_seed.py
	$(MONGO_SEED_SIZES) $(PY) -m dev.pytools.stand_seed --read-back mongo

# ── Garbage-profile fixture ─────────────────────────────────────────────────
# Materialize the obfuscated GARBAGE profile — the anonymized SHAPE of a real
# 200+-table field DB (heterogeneous PK, dual timestamps, non-default schema,
# sparse spans, scale-0 decimal key, BIGINT UNSIGNED past i64::MAX, a wide table)
# — as persistent tables in a NON-default schema/database `ext`, for manual runs
# + exploration. ZERO source identity, ZERO real data. The automated verification
# of these shapes lives in the offline oracle (src/init/catalog_replay.rs) + the
# live stand (tests/live/chunking_stand.rs), which self-seed; this target is for
# poking at rivet by hand against the profile. Idempotent. The sweep never touches
# `ext.*`, so it persists. See docs/cli-flag-matrix.yaml + dev/garbage/*.sql.
seed-garbage: seed-garbage-postgres seed-garbage-mysql seed-garbage-mssql

seed-garbage-postgres:
	docker compose exec -T postgres psql -U rivet -d rivet -v ON_ERROR_STOP=1 -f - < dev/garbage/postgres.sql

seed-garbage-mysql:
	docker compose exec -T mysql mysql -urivet -privet --default-character-set=utf8mb4 rivet < dev/garbage/mysql.sql

seed-garbage-mssql:
	docker compose exec -T mssql /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P 'Rivet_Passw0rd!' -C -d rivet -b -i /dev/stdin < dev/garbage/mssql.sql

# The BARE target ADDS no baseline of its own, so it must GIVE UP the
# prev-release comparison BY NAME. Since a missing `RIVET_PREV_RELEASE_BIN`
# became a FAIL rather than a SKIP (a check that grades nothing must fail —
# 0.24.4 shipped a +1h48m regression through a green gate whose only comparison
# leg SKIPped), a bare invocation without this flag goes red on three stages for
# a reason that has nothing to do with what it is checking.
# `--without-prev-release-comparison` is the deliberate, named escape: it says
# out loud, in every row it records and in the summary, that this run cannot
# support a tag.
#
# The escape only excuses an ABSENT baseline. This target is "whatever is already
# in your shell", so `RIVET_PREV_RELEASE_BIN=… make release-oracle` DOES carry
# one, and the three stages then run and grade for real — the driver's banner and
# its closing line are keyed on the baseline rather than on this flag, so such a
# run is reported honestly instead of being announced as a skip it was not.
property-no-silent-null:  ## Property matrix: every non-NULL source value is delivered equal or refused by code, never NULL (smoke tier; ARGS="--tier full" for the weekly one). Takes one live slot.
	@rc=0; \
	 $(LIVE) $(PY) -m dev.release_oracle.property_no_silent_null --engine all $(ARGS) || rc=$$?; \
	 $(LIVE) $(PY) -m dev.release_oracle.property_no_silent_null_grants || rc=$$?; \
	 $(LIVE) $(PY) -m dev.release_oracle.property_no_silent_null_cdc --engine all || rc=$$?; \
	 $(LIVE) $(PY) -m dev.release_oracle.property_no_silent_null_load || rc=$$?; \
	 exit $$rc

.PHONY: property-no-silent-null-load-cloud
property-no-silent-null-load-cloud:  ## The ledger's edge cells loaded into BigQuery and Snowflake and read back by a second client, beside the declared rows (a json override, a keyset key before year 1, a stored cursor); ARGS="--verdicts DIR" leaves each engine's verdict table in DIR; only with RIVET_WAREHOUSE_LIVE=bigquery|snowflake|all, else NOT_GRADED. Takes one live slot.
	$(LIVE) $(PY) -m dev.pytools.warehouse_env -- $(PY) -m dev.release_oracle.property_no_silent_null_load --targets duck,bigquery,snowflake --declared $(ARGS)

release-oracle:  ## Release gate, BARE: only what is already in your shell. With no RIVET_PREV_RELEASE_BIN in your environment the prev-release comparison is GIVEN UP by name (cannot support a tag); with one exported, those three stages run and grade. The replica/standby topology rows are GIVEN UP by name too (a down stand is SKIP here, FAIL in release-oracle-full). Read the SKIP count — with nothing set it is ~95 PASS / 60 SKIP and still prints RELEASE-READY.
	$(LIVE_ALL) $(PY) -m dev.release_oracle --without-prev-release-comparison --without-replica-topologies $(ARGS)

# ─── the gate's environment, assembled ────────────────────────────────────────
#
# Every URL below points at the CANONICAL dev stand in docker-compose.yaml, and
# every one is `?=` so a caller can override a single service without editing
# this file.
#
# WHY THIS EXISTS. The gate is env-driven and SKIPs — never silently passes —
# when a URL is absent. That is the honest behaviour and it has a trap: a run
# with none of these set is ~95 PASS / 60 SKIP and prints RELEASE-READY, which
# is literally true ("every non-skipped cell is green") and nearly meaningless.
# Assembling twenty variables by hand before every release means the verdict
# depends on someone remembering them. It did: the first end-to-end pass with
# the full environment surfaced SIX latent defects in the gate's own scaffolding
# that no partial run could reach.
#
# The CDC ports are NOT the batch ports. `mysql-cdc` is 3307 and `mssql-cdc` is
# 1434 — separate services with binlog / CDC + Agent enabled. Pointing the CDC
# legs at 3306/1433 makes them fail in a way that reads like a product defect.
RIVET_ORACLE_POSTGRES_URL ?= postgresql://rivet:rivet@127.0.0.1:5432/rivet
RIVET_ORACLE_MYSQL_URL    ?= mysql://rivet:rivet@127.0.0.1:3306/rivet
RIVET_ORACLE_MSSQL_URL    ?= mssql://sa:Rivet_Passw0rd!@127.0.0.1:1433/rivet
RIVET_ORACLE_MONGO_URL    ?= mongodb://127.0.0.1:27017/rivet
RIVET_ORACLE_ORACLE_URL   ?= oracle://rivet:rivet@127.0.0.1:1521/FREEPDB1
# The capture user for the upgrade stage's Oracle CDC legs. Not RIVET_CDC_ORACLE_URL:
# that name would switch on other stages' Oracle CDC cells.
RIVET_UPG_ORACLE_CDC_URL  ?= oracle://c%23%23rivetcdc:rivet@127.0.0.1:1521/FREEPDB1
RIVET_ORACLE_SYSTEM_URL   ?= oracle://system:rivet@127.0.0.1:1521/FREEPDB1
RIVET_CDC_POSTGRES_URL    ?= postgresql://rivet:rivet@127.0.0.1:5434/rivet
RIVET_CDC_MYSQL_URL       ?= mysql://rivet:rivet@127.0.0.1:3307/rivet
RIVET_CDC_MSSQL_URL       ?= mssql://sa:Rivet_Passw0rd!@127.0.0.1:1434/rivet
# `directConnection=true`, not `replicaSet=rs0`: the set advertises a member
# address the host cannot resolve, so the driver reports ReplicaSetNoPrimary and
# every mongo CDC cell dies at init.
RIVET_CDC_MONGO_URL       ?= mongodb://127.0.0.1:27018/rivet?directConnection=true
# One Postgres state DB serves every "grade the other backend" leg.
RIVET_GATE_STATE_URL      ?= postgresql://rivet:rivet@127.0.0.1:5433/rivet_state
RIVET_SWEEP_STATE_CONTAINER ?= rivet-postgres-state-1
RIVET_CONC_SRC_CONTAINER  ?= rivet-postgres-1
# BQ_ORACLE_PROJECT / _DATASET / _BUCKET override the warehouse; left empty, the gate
# takes dev/stand/registry.yaml's when a Google credential is at hand, and its
# BigQuery legs SKIP naming the missing credential otherwise.
# OUTSIDE target/: the oracle's first act is `cargo clean` (the gate builds the
# binary it grades), which silently deleted a baseline downloaded into
# target/prev-release — the regression leg then "declared-skipped" on every
# single full run while the download step reported success. A baseline the
# gate needs must live where the gate's own hygiene cannot eat it.
PREV_RELEASE_DIR          ?= .gate-baseline
PREV_RELEASE_BIN          = $(shell ls -t -d $(PREV_RELEASE_DIR)/rivet-v*/rivet 2>/dev/null | head -1)
PREV_RELEASE_ENV          = $(if $(PREV_RELEASE_BIN),RIVET_PREV_RELEASE_BIN=$(PREV_RELEASE_BIN))
TRIPLE                    = $(or $(TRIPLE_MEMO),$(eval TRIPLE_MEMO := $(shell $(PY) -m dev.release_oracle.field_state --triple))$(TRIPLE_MEMO))
# The field-symptom replay's baseline is NOT the latest release: criterion 1
# needs the release that CARRIES the governor regression (0.24.4 — see
# verify_field_symptom_replay's shelf-life doc). Pinned here explicitly so the
# stage stops going permanently red now that the fix has shipped in 0.24.5+.
FIELD_REPLAY_CARRIER_TAG  ?= v0.24.4
FIELD_REPLAY_CARRIER_BIN  ?= $(PREV_RELEASE_DIR)/carrier/rivet-$(FIELD_REPLAY_CARRIER_TAG)-$(TRIPLE)/rivet
# The MIGRATION carrier: a release from before the last state-schema migration, PINNED like the
# field-replay carrier, so every cell whose premise is an older release (the way-back legs, the
# relative-path move, the lease met at the schema, the doc's rollback) grades a real migration even
# when the previous release writes this tree's schema. Missing is a FAIL in each of them.
MIGRATION_CARRIER_TAG     ?= v0.31.0
MIGRATION_CARRIER_BIN     ?= $(PREV_RELEASE_DIR)/field/rivet-$(MIGRATION_CARRIER_TAG)-$(TRIPLE)/rivet
# The LEASE carrier: a release that holds the run and load leases this tree's migration waits for
# (0.32.0+), writes an older state schema (v37), still advances a Postgres slot past its checkpoint
# (#649, fixed in 0.32.2), and stages Mongo change positions as `_data` only (before #736, 0.33.0).
# PINNED like the carriers above.
LEASE_CARRIER_TAG         ?= v0.32.1
LEASE_CARRIER_BIN         ?= $(PREV_RELEASE_DIR)/field/rivet-$(LEASE_CARRIER_TAG)-$(TRIPLE)/rivet
# The release whose state `rivet state copy` must carry to PostgreSQL: 0.30.0 (state v31), the one a
# client moves from. PINNED like the carriers above.
STATE_COPY_FROM_TAG       ?= v0.30.0
STATE_COPY_FROM_BIN       ?= $(PREV_RELEASE_DIR)/field/rivet-$(STATE_COPY_FROM_TAG)-$(TRIPLE)/rivet

GATE_ENV = \
  PYTHONUNBUFFERED=1 \
  RIVET_ORACLE_POSTGRES_URL='$(RIVET_ORACLE_POSTGRES_URL)' \
  RIVET_ORACLE_MYSQL_URL='$(RIVET_ORACLE_MYSQL_URL)' \
  RIVET_ORACLE_MSSQL_URL='$(RIVET_ORACLE_MSSQL_URL)' \
  RIVET_ORACLE_MONGO_URL='$(RIVET_ORACLE_MONGO_URL)' \
  RIVET_ORACLE_ORACLE_URL='$(RIVET_ORACLE_ORACLE_URL)' \
  RIVET_UPG_ORACLE_CDC_URL='$(RIVET_UPG_ORACLE_CDC_URL)' \
  RIVET_ORACLE_SYSTEM_URL='$(RIVET_ORACLE_SYSTEM_URL)' \
  RIVET_REGRESSION_SOURCE_URL='$(RIVET_ORACLE_POSTGRES_URL)' \
  RIVET_CDC_POSTGRES_URL='$(RIVET_CDC_POSTGRES_URL)' \
  RIVET_CDC_MYSQL_URL='$(RIVET_CDC_MYSQL_URL)' \
  RIVET_CDC_MSSQL_URL='$(RIVET_CDC_MSSQL_URL)' \
  RIVET_CDC_MONGO_URL='$(RIVET_CDC_MONGO_URL)' \
  RIVET_CDC_STATE_URL='$(RIVET_GATE_STATE_URL)' \
  RIVET_CONC_STATE_URL='$(RIVET_GATE_STATE_URL)' \
  RIVET_GATE_STATE_URL='$(RIVET_GATE_STATE_URL)' \
  RIVET_FIELD_REPLAY_BIN='$(FIELD_REPLAY_CARRIER_BIN)' \
  RIVET_MIGRATION_CARRIER_BIN='$(MIGRATION_CARRIER_BIN)' \
  RIVET_LEASE_CARRIER_BIN='$(LEASE_CARRIER_BIN)' \
  RIVET_STATE_COPY_FROM_BIN='$(STATE_COPY_FROM_BIN)' \
  RIVET_TEST_STATE_URL='$(RIVET_GATE_STATE_URL)' \
  RIVET_SWEEP_STATE_CONTAINER='$(RIVET_SWEEP_STATE_CONTAINER)' \
  RIVET_CONC_SRC_CONTAINER='$(RIVET_CONC_SRC_CONTAINER)' \
  RIVET_CONC_SRC_URL='$(RIVET_ORACLE_POSTGRES_URL)' \
  BQ_ORACLE_PROJECT='$(BQ_ORACLE_PROJECT)' \
  BQ_ORACLE_DATASET='$(BQ_ORACLE_DATASET)' \
  BQ_ORACLE_BUCKET='$(BQ_ORACLE_BUCKET)'

define FETCH_PINNED
	-@if [ ! -x "$(2)" ]; then \
	 $(PY) -m dev.release_oracle.field_state --fetch-release $(3) $(1); \
	fi
	@[ -x "$(2)" ] || { echo "  $(4): $(1) was not downloaded to $(2)"; exit 1; }
	@echo "  $(4): $$($(2) --version)"
endef

release-oracle-prev-bin:  ## Download the PREVIOUS release binary (the regression + scale baseline) and the pinned carriers. A downloaded asset, never a locally rebuilt parent.
	@rm -rf $(PREV_RELEASE_DIR) && mkdir -p $(PREV_RELEASE_DIR)
	@$(PY) -m dev.release_oracle.field_state --fetch-release $(PREV_RELEASE_DIR) latest
	$(call FETCH_PINNED,$(FIELD_REPLAY_CARRIER_TAG),$(FIELD_REPLAY_CARRIER_BIN),$(PREV_RELEASE_DIR)/carrier,field-replay carrier)
	-@$(PY) -m dev.release_oracle.field_state --fetch $(PREV_RELEASE_DIR)/field
	$(call FETCH_PINNED,$(MIGRATION_CARRIER_TAG),$(MIGRATION_CARRIER_BIN),$(PREV_RELEASE_DIR)/field,migration carrier)
	$(call FETCH_PINNED,$(LEASE_CARRIER_TAG),$(LEASE_CARRIER_BIN),$(PREV_RELEASE_DIR)/field,lease carrier)
	$(call FETCH_PINNED,$(STATE_COPY_FROM_TAG),$(STATE_COPY_FROM_BIN),$(PREV_RELEASE_DIR)/field,state-copy source release)


.PHONY: release-oracle-nightly release-oracle-compat release-oracle-seeded-recall release-oracle-hosted-half
release-oracle-nightly:  ## The hosted half's stages but the live modules (slice 0 of the hosted half) with the whole GATE_ENV: what a 16 GB hosted runner can grade; the devbox half is graded on the devbox.
	$(LIVE_ALL) env $(GATE_ENV) $(PY) -m dev.release_oracle --without-prev-release-comparison --without-replica-topologies --no-cloud --half hosted --live-shard 0/1 --hosted $(ARGS)

release-oracle-compat: release-oracle-prev-bin  ## The measured stages (previous-release differential, field replay, regression) against the downloaded previous release.
	@prev='$(PREV_RELEASE_BIN)'; \
	 $(LIVE_ALL) env $(GATE_ENV) RIVET_PREV_RELEASE_BIN="$$prev" $(PY) -m dev.release_oracle --island --island-share measured --no-cloud --hosted $(ARGS)

release-oracle-seeded-recall:  ## The island's seeded recall alone (the rows that declare a platform), the share the compat part leaves out.
	$(LIVE_ALL) env $(GATE_ENV) $(PY) -m dev.release_oracle --island --island-share seeded-recall --without-prev-release-comparison --no-cloud --hosted $(ARGS)

release-oracle-hosted-half: release-oracle-prev-bin sweep-test-db  ## The hosted half of the release gate (dev/release_oracle/halves.py) on a hosted runner: seeded recall on, no cloud sweep; ARGS picks the slice with --live-shard i/n.
	@prev='$(PREV_RELEASE_BIN)'; \
	 echo "  previous release: $${prev:-<none>}"; \
	 $(LIVE_ALL) env $(GATE_ENV) RIVET_PREV_RELEASE_BIN="$$prev" $(PY) -m dev.release_oracle --with-seeded-recall --half hosted --hosted $(ARGS)

release-oracle-full: release-oracle-prev-bin sweep-test-db sweep-test-cloud-gate  ## Release gate with the WHOLE environment against the local dev stand, seeded-defect recall included. This is the one a release is judged by: its green verdict for HEAD is what dev/pytools/release.py requires.
	@# The gate grades `target/release/rivet`. A stale one grades yesterday's
	@# code, and `cargo package` poisons the fingerprints so cargo reports
	@# `Fresh` on a binary that predates your edits — drop the snapshot first.
	@rm -rf target/package
	@# No `cargo build` here: the gate's clean-tree phase rebuilds the release
	@# profile from nothing, so a build here was thrown away (measured 5.5 min).
	@# newest by mtime, not lexical order (accumulating dir would mis-tail)
	@# An ABSENT baseline is now a FAIL, not a SKIP, on all three prev-release
	@# stages (release regression / previous-release differential / field symptom
	@# replay) — so the echo says FAIL and names the escape. A gate run that
	@# reaches here with an empty $$prev is telling you the download failed.
	@prev='$(PREV_RELEASE_BIN)'; \
	 echo "  previous release: $${prev:-<none — the scale legs will SKIP and the regression / differential / field-replay legs will FAIL; re-run release-oracle-prev-bin, or give the comparison up by name with ARGS=--without-prev-release-comparison>}"; \
	 $(LIVE_ALL) env $(GATE_ENV) RIVET_PREV_RELEASE_BIN="$$prev" $(PY) -m dev.release_oracle --with-seeded-recall $(ARGS)
	@# A gate that passed leaves the stand and the cloud swept too: no orphaned slot pins WAL into
	@# the next run, and no test output stays billed in storage.
	@$(MAKE) --no-print-directory sweep-test-db sweep-test-cloud-gate

release-oracle-island: release-oracle-prev-bin sweep-test-db  ## The measuring island alone (release regression, perf, source harm, previous-release differential, field symptom replay, scale memory, flat RSS) on the whole machine. Its green record for the tag's sha is what dev/pytools/release.py requires beside release-oracle-full; run it nightly on main.
	@rm -rf target/package
	@prev='$(PREV_RELEASE_BIN)'; \
	 echo "  previous release: $${prev:-<none: the regression / differential / field-replay legs will FAIL; re-run release-oracle-prev-bin>}"; \
	 $(LIVE_ALL) env $(GATE_ENV) RIVET_PREV_RELEASE_BIN="$$prev" $(PY) -m dev.release_oracle --island $(ARGS)
	@$(MAKE) --no-print-directory sweep-test-db

release-oracle-bless: release-oracle-prev-bin  ## Re-capture the verdict + duckdb-type goldens. Deliberate: a golden must be written by rivet's own code, never edited by hand.
	@rm -rf target/package
	cargo build --release
	@# It DEPENDS on release-oracle-prev-bin, so it downloads a baseline — and
	@# used to then not pass it, failing three stages over the absence of a
	@# binary it had just fetched. Same threading as release-oracle-full.
	@prev='$(PREV_RELEASE_BIN)'; \
	 echo "  previous release: $${prev:-<none — the scale legs will SKIP and the regression / differential / field-replay legs will FAIL; re-run release-oracle-prev-bin, or give the comparison up by name with ARGS=--without-prev-release-comparison>}"; \
	 $(LIVE_ALL) env $(GATE_ENV) RIVET_PREV_RELEASE_BIN="$$prev" $(PY) -m dev.release_oracle --bless-local $(ARGS)

# Seeded-defect recall (docs/seeded-recall.md): each known bug class in dev/seeded/seeds.yaml is
# applied as a source patch to a scratch worktree of HEAD, built, and must turn its catching cells
# red (after the same cells passed on the unpatched tree). Needs the live stand. Narrow it with
# SEEDED_ARGS="--seeds committed-every-event --engines postgres". In the gate: --with-seeded-recall.
SEEDED_ARGS ?=
.PHONY: open-defects
open-defects:  ## Every open_defect_ live cell against its line in dev/release_oracle/known_red.py; CI does not run these cells, so run this after a fixture or harness change.
	$(LIVE) $(PY) -m dev.release_oracle.open_defects

.PHONY: property-cloud-legs
property-cloud-legs:  ## Cloud legs of the property matrices (BigQuery, Snowflake, GCS, S3, Azure): the offline tier replays recorded server answers, the cloud tier runs against the real test project and is NOT_GRADED without credentials. Takes one live slot.
	cargo test --test offline_suite property_no_silent_null_cloud_legs
	$(LIVE) $(PY) -m dev.pytools.warehouse_env -- $(PY) -m dev.release_oracle.cloud_legs --tier cloud

.PHONY: property-no-secret-in-output
property-no-secret-in-output:  ## Credential-sink property matrix: every command x engine x credential slot x path, graded on every byte a run leaves; one verdict line per cell.
	cargo build --bin rivet
	$(LIVE) $(PY) -m dev.release_oracle.property_no_secret_in_output --bin target/debug/rivet

.PHONY: property-no-debris-after-stop
property-no-debris-after-stop:  ## Property matrix P5: every engine x shape x hook x stop, then a re-run; no debris and the re-run equals an uninterrupted run. One verdict line per cell; RIVET_NO_DEBRIS_AFTER_STOP_CELLS=<substring> narrows it. Takes one live slot.
	cargo test --test offline_suite property_no_debris_after_stop
	$(LIVE) cargo nextest run --test live_suite --run-ignored only --no-fail-fast --no-capture -E 'test(/^property_no_debris_after_stop::/)'

.PHONY: seek-order-matrix
seek-order-matrix:  ## Seek-order matrix (order_equals_seek): every engine x text key type x seeking mode seeks where the page order ends. One verdict line per cell. Takes one live slot.
	cargo test --test offline_suite seek_order_matrix
	$(LIVE) cargo nextest run --test live_suite --run-ignored only --no-fail-fast --no-capture -E 'test(/^seek_order_matrix::/)'

.PHONY: property-check-equals-run
property-check-equals-run:  ## Property matrix check_equals_run: every pre-run command passes only what run or apply will do. Takes one live slot.
	cargo nextest run --test live_suite -E 'test(/^property_check_equals_run::/)'
	$(LIVE) cargo nextest run --test live_suite --run-ignored only --no-fail-fast --no-capture -E 'test(/^property_check_equals_run::/)'

.PHONY: evidence-record evidence-report
evidence-record:  ## Record the last nextest run's green live cells (target/nextest/default/junit.xml) in docs/evidence/last-green.yaml. EVIDENCE_BY=local|gate|nightly|ci.
	$(PY) dev/pytools/evidence.py record --junit target/nextest/default/junit.xml --by $(or $(EVIDENCE_BY),local)

evidence-report:  ## The live cells of every coverage ledger with no green run in the last N days (report, not a gate). EVIDENCE_DAYS overrides the ledger's window.
	$(PY) dev/pytools/evidence.py report $(if $(EVIDENCE_DAYS),--days $(EVIDENCE_DAYS),)

.PHONY: seeded-recall
seeded-recall:  ## Seeded-defect recall: re-introduce every known bug class and require the harness to catch it; a baseline fetched by release-oracle-prev-bin is the previous release its cells run beside.
	$(LIVE) env $(GATE_ENV) $(PREV_RELEASE_ENV) $(PY) -m dev.seeded $(SEEDED_ARGS)
