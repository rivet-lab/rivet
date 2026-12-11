# ADR-0043: The Harness by Derived Axes, Centred on the Stand Registry

- **Status:** Proposed. Only step H0 (the stand census, `tests/offline/stand_census_ratchet.rs`) is implemented at this ADR's date; H1-H13 are the target state.
- **Date:** 2026-12-11 (owner approved the direction and decisions 1-7 on 2026-12-11)
- **Context:** Facts at `origin/main` da28da9c, each re-measured at that commit unless marked **(reported)** (coordinator, not re-measured) or **(estimate)**. The first six counts are the H0 pins and are re-measured by the census test on every offline run.
  - **Measurement scope.** The counts in the steps table that the census does not pin (hand engine lists 74, Python `engine ==` comparisons 312, sibling families 13, `STATE_TABLES` 24 rows, lock-helper call counts, healthcheck counts, the 33 of 69 preflight coverage) are the harness-lens measurements of the draft's revision 2, checked by rivet-verifier at da28da9c; H1-H11 re-measure each one before it is used as a done check.
  - **The stand has no module of its own.** Its knowledge is spread over six hand tables:
    1. `LiveService::addr` (`tests/common/env.rs:540`): a port table of 25 variants. It has no variant for `postgres-cdc`, `mysql-cdc` or `mssql-cdc`.
    2. Three CDC URL constants (`tests/common/env.rs:81-83`) that repeat `dev/stand/registry.yaml:14,16,18`.
    3. `dev/stand/registry.yaml`: `sources:` (10 entries) and `gate_profiles:` (17 entries, one container each). Its keys use underscores where compose uses hyphens.
    4. Two untyped readers of that YAML: `tests/common/registry.rs` and `dev/pytools/registry.py`.
    5. The container-side address arms in `tests/common/duckdb.rs:491-627`.
    6. Three hand container lists (core, lean, full) in `.github/actions/live-stack/action.yml:29-31`.
  - **Baselines (the H0 census, outside `tests/offline`, over the harness tree `tests/ dev/ .github/ .githooks/ scripts/ Makefile`):**

    | What | Count at da28da9c | Note |
    |---|---|---|
    | Port literals (a whole token equal to a published host port of a stand compose file, counted by the cue rules under "H0 as implemented") | 812 | comments count; the draft's 555 used a narrower address shape and hand-excluded ports 3000 and 9090; the first pin of this PR (989) read `port` as a substring and counted row counts, timeouts and issue numbers |
    | Container-name literals (names derived from the two compose files) | 229 | the draft's 245 regex also matched 16 names no compose file defines |
    | DSN literals (any `scheme://` URL carrying `@` or a `127.0.0.1`, `localhost`, `0.0.0.0` or `host.docker.internal` host) | 450 | any scheme, `http://` included; `seeds/` is in scope; the draft's 345 was a hand list of six database schemes |
    | `require_alive(` calls | 1,225 | 71 are `DuckDb` calls that go through `require_docker_healthy` (`env.rs:442-443`) |
    | `#[ignore = "..."]` reasons that name a compose service | 3,696 | the census counts only reasons that name a compose service, in plain, raw and multi-line `#[ignore = ...]`; the draft's 3,698 also counted 2 in `tests/offline` |
    | Hand nextest test names (`test(=...)` in `.config/nextest.toml`) | 297 | kept in step by text in `tests/offline/nextest_groups_guard.rs` |
    | Compose containers / without a healthcheck / with a restart policy | 51 root + 18 `dev/stand` = 69 / 7, all root / 0 of 51 root, 18 of 18 `dev/stand` | |

  - **Readiness is answered in seven places:** compose `healthcheck:`; `dev/pytools/stand_wait.py`; `dev/release_oracle/stand_profiles.py` (`bring_up`, `unusable`, `replica_problem`, `stores_problem`); `stand_health.py` (`container_verdict`, `watchdog`); `tests/common/env.rs` `require_alive` (`:439`) and `require_url_reachable` (`:457`); 18 Rust test files and 12 Python files with their own socket probe; `_tcp_open` and `_listening` in `scenarios.py` and `shared_state.py`. Only compose and `replica_problem` look past a TCP accept. Nothing checks which server answers on a port.
  - **Preflight covers up to 33 of 69 containers:** the 17 `gate_profiles`, the replica-topology ports, the three stores and the containers that mount the worktree. 36 stay outside, among them the core sources mongo, mssql and oracle and the CDC servers mysql-cdc and postgres-cdc.
  - **A cell finds a down container by panicking, and the gate reads the panic as text.**
    - `require_alive` panics with `live test requires {service:?} reachable on {host}:{port}` (`env.rs:449`). The regex `PANIC` (`stand_health.py:47`) matches that text, the one at `env.rs:486` and "the stand at". It does not match `require_url_reachable`'s text (`env.rs:466`); `from_text` returns ALIVE for anything else.
    - In a live-module cell a down container whose cell dies with other text (a driver error from a CDC cell with no `LiveService` variant) is graded FAIL: a stand fault read as a product red. In a `run_rig_tests` stage a closed port named in `services` is a SKIP (`shared_state.py:50-72`).
    - `container_verdict` reads docker events since the run started: a container that exited before the run, or stopped with exit 0, reads ALIVE.
    - Six gate sites skip on a down container: `start_stores` (`__main__.py:96-109`), `scenarios.py:1648`, `:1717`, `:2079`, `:2257` and the `services` of `run_rig_tests`.
    - STAND-DOWN already makes the run not green: recall files it as `led.ungraded` (`dev/seeded/recall.py:578-580`) and the verdict is NOT GRADED (`dev/release_oracle/core.py:80-85`, `:451-455`). The run is loud at the end, as a count; it never names the container before the first cell. `not_graded_here_ceiling` is 7 (`docs/release-gate-matrix.yaml:467`); the gate reports 22 **(reported)**.
  - **A cell declares what it needs in free text.** 3,696 ignore reasons name a compose service. `Need` (`tests/common/mod.rs:68-73`) has Credential, MacOs, Stand and Timing, and `Need::Stand` does not say which entry. `dev/release_oracle/live_needs.py` (293 lines) re-derives the needs by lexing Rust.
  - **Locks are keyed by test family, not by what they protect.** `cross_process_serial` (7 names, 248 calls in 34 files), `quiet_window_guard` (20), `pgbouncer_alone` (30), `toxiproxy_guard` (25). Two lock names sit on the one container mysql-cdc, and neither guards state the other reads. The one server-global mutation on that container takes no lock (defect row below). `live_slot` is anonymous: it meters load and knows no container.
  - **Three grammars decide whether a server object is a test leftover** (`unique_name` against `test_object_suffix`; `stand_sweep.py:25-26`; `legacy_slot_names`), and four fixed replication-slot names fit none (`bl_pg`, `soak_pg`, `perf_pg`, `sweep_slot`). A killed tool leaves a slot that pins WAL (1.7 GB on 2026-10-17, `registry.yaml:9`).
  - **Seeds come in by many paths** and no seed is tied to its container by anything but a path. There are two Mongo seeds (`seeds/mongo_seed.py`, `dev/stand/seeds/mongo_seed.py`) that differ by 54 insertions and 97 deletions.
  - **Five places decide what a failed run may leave:** the `Stand` trait (`tests/scenarios/src/lib.rs:92-126`, two adapters), `tests/common/refusal.rs` (`FAILED_RUN_LEAVES_ENV`, `KNOWN_PRODUCT_DEFECTS`, `STATE_TABLES` 24 hand rows, `Leftover::ALL` a hand `[Leftover; 19]`), the rig verifier, `dev/release_oracle/rig_oracle.py`, and direct read-back of delivered files in 60 Rust and 40 Python files.
  - **Matrices and ledgers:** 40 matrix files with 11,772 lines, none generated; `KNOWN_RED` holds 16 entries, 14 keyed by printed line text; `LONG_FUNCTIONS` holds 33 entries with no sum pin; mutants `exclude_re` holds 251 entries, how many need live reach is not measured. Three axis generators exist (`for_each_unit_phase!`, `phase_cells!`, `runner_cells!`); #1468 adds a fourth (`state_cells!`).
  - **The typed seed is hand-copied** (measured at `origin/main` c1966efd, 2026-12-11). `rivet_type_matrix` is defined by hand in 11 files: `seeds/common/{postgres,mysql,mssql,oracle}.sql` (28, 38, 23 and 38 columns), `dev/{postgres,mysql,mssql}/init.sql` and `dev/sql/rivet_type_matrix{,_full}_{postgres,mysql}.sql` (9 to 11 columns). Six more files, `tests/type_roundtrip/fixtures/*`, hold the same schema shape under a `{table_name}` placeholder (postgres 28, mysql 38, mssql 23 columns); none names `rivet_type_matrix`. No Mongo seed holds it. The type ledger `docs/type-capability-matrix.yaml` holds postgres 103, mysql 82, mssql 55, oracle 57 and mongo 20 native types. `dev/release_oracle/type_matrix.py` builds the `pm_tm` tables from the ledger at run time, but the release-oracle scenarios (`dev/release_oracle/scenarios.py:1083`), the BigQuery leg (`dev/release_oracle/bigquery.py:65`) and `dev/release-oracle/golden/duckdb_type_matrix.json` read the hand table's name, so a type added to the ledger never reaches them. The one docs recipe with a type table (`docs/recipes/airflow/dags/mssql.yaml:213`) reads `dbo.type_matrix`, not this table.
  - **Source load is graded only against the previous release** (measured at `origin/main` c1966efd). `dev/release_oracle/perf.py:342-346` grades wall ×1.5, cpu ×1.3, rss ×1.3 and harm ×1.25 + 200 against the previous release, so a release no worse than an already heavy one passes. `PERF_MATRIX` (`dev/release_oracle/perf_matrix.py`) has 8 stages × 5 engines = 40 cells: 33 run, 5 Gap (batch and batch-conns on oracle and mongo, harm on oracle), 2 NotApplicable (cdc-spill on oracle and mongo). The harm counters are logical reads, disk reads and rows processed (`perf.py:193`, `:203`). Not graded by any gate: neighbour workload latency while rivet runs, snapshot or transaction age and xmin, WAL or binlog hold during a run, locks taken by a run, a census of catalog and data statements against the previous release, and an absolute rows/s floor (`docs/perf-matrix.yaml` holds 2026-07 baselines; `perf.py` has no absolute floor). The README promises "without hurting either" and "Source-safe by construction" (`README.md:16`, `:32`).
  - **Defect row (for the class issue #1098; filed by the coordinator, not here):** `cdc_non_utc_server_timezone_matches_batch_and_utc_instant` (`tests/live/live_cdc.rs:711-730`) runs `SET GLOBAL time_zone = '+09:00'` and restores it on drop, and takes no lock. Every mysql-cdc cell that runs beside it reads the server in +09:00. Class: environment leak, a lock not keyed by what it protects. Closed by H5.

---

## Decision

The stand becomes one deep module, the **stand registry**. It is keyed by the product's own engine types and owns, per entry: the container, the ports, the DSN, readiness, the seed, the lock and the object-name grammar. A cell declares the entries it needs; the declaration is the only way the cell gets a DSN. The test binary lists every cell's needs. Before the first cell the gate brings up and checks exactly those entries, and refuses up front, naming the entry and its cells, when one is down. No cell skips or misreads a down container.

The matrix and ledger work follows the stand and reuses its typed cell identity and the one generator of ADR-0042 D8.

### Owner decisions (2026-12-11)

1. **H4 refuses before the first cell and names the down container.** The core sources (mongo, mssql, oracle) join preflight. This is a gate behaviour change.
2. **The registry truth is typed labels in `docker-compose`, read by Rust.** The compose files stay the deployment form; the registry reads them, it does not generate them. Python reads a JSON view the Rust side emits.
3. **#1468 merges before #1459.** H8 and H9 assume that order.
4. **H1 starts after #1458 merges** (the `SourceType::ALL` axis).
5. **Restart policies and the Mac tunnel identity probe are done along the way:** restart policies for all 51 root containers in H2, before H4 refuses on them; the identity probe in H2.
6. **The typed seed is generated from the type ledger (H12).** `rivet_type_matrix` in `seeds/common/<engine>.sql` (Mongo in its own seed form) is the output of one generator that reads `docs/type-capability-matrix.yaml`. A guard fails when a committed seed file differs from the generator output. The other hand copies are removed or replaced by the generated file. The seed stays a native file per engine (seeds in native SQL, no Rust).
7. **The source load is graded in absolute bounds (H13).** For batch and CDC, per engine, cells with absolute bounds sit beside the relative ones: neighbour OLTP p99 with and without rivet per profile (safe, balanced); max transaction or snapshot age and log hold; only shared read locks; a statement census where a new statement is red until decided; a rows/s floor on the reference seed and hardware. Each README source-safety claim names the cell that grades it.

### Not decided

- **H5 lock scope.** One stand lock per entry and scope changes gate wall time; mysql-cdc carries 322 cells. Only the cells that declare a server-global scope would serialise. The owner decides the scope after the wall time is measured.
- **The offline-fake scope** (S1's second adapter, H10): what the fake answers for the mutants run, and which `exclude_re` entries it may retire.
- **Reopening the stand item of #1102.**

### Seams

- **S1. The stand registry.** Rust under `tests/common/`, with a JSON view for the Python gate. Every entry the product types demand: the engine axis comes from `SourceType::ALL` and the load and destination enums; each entry has a role (batch, cdc, replica, standby, shard router, proxy, pooler, store, warehouse) and a version. The registry is total over the product enums; an engine missing from the stand carries a typed reason, so a new `SourceType` variant does not compile until the stand answers for it. Container name and published ports are read once from compose and joined by a typed label.
  - **Adapters:** the compose deployment on devbox and CI, and an offline fake for mutants. The Mac tunnel is the first adapter behind an identity check. With two adapters the seam is real.
  - **Readiness** is one deep answer per entry. Compose's healthcheck is the definition and the 7 containers without one get one. The topology checks of `stand_profiles.py` move into their entries, and each entry adds what nobody checks today: standby replay, mongos shards, ProxySQL backends, PgBouncer pools and server identity, so a tunnelled port held by another host is refused.
  - **Deletion test:** delete it and the six tables above, and the literals the census counts, come back.
- **S2. Cell needs, typed and listed by the binary.** A cell names its entries once; the returned handle is the only way to a DSN. The gate reads the list the binary prints, not a lexer, ignore text or the `PANIC` regex.
- **S3. Locks keyed by (entry, scope).** Scope is "server-global" or "objects only"; objects-only takes no lock because S4 names keep objects disjoint. nextest groups and gate serialisation are derived from S2. `live_slot` stays as the capacity meter.
- **S4. One object-name grammar** mints every test object name (table, slot, publication, capture instance, bucket prefix, dataset) and recognises its own names and their owner. Sweep and the dev tools use only it.
- **S5. Seeds by entry.** Each entry seeds itself and grades the seed by reading back the bytes the server holds. The CI stack is the union of the job's needs.
- **S6. What a run may leave.** Given (runner, engine, crash phase, state backend) it answers what may remain and reads it back through the second client. Axes: `UnitPhase`, `BatchRunner::ALL` (#1459), `StateDb` (#1468).
- **S7. One axis registry and one generator.** `runner_cells!`, `phase_cells!` and `state_cells!` become one generator over compiler-checked `ALL`s (ADR-0042 amendment items 1-2). Engine lists are read from the binary.
- **S8. Typed ledgers; matrices as generator output.** `KNOWN_RED` and `skip_allow` are keyed by (cell id, code, engine). A matrix that only one file reads is emitted or deleted.

What stays: the compose files (deployment form); `rig_oracle.py` (the DuckDB second client; only its leftover rules move); `live_slot`; the `Stand` and `Destination` traits (real seams, two adapters each); engine-specific cells for engine-specific behaviour; Python for gate tooling; dated ledger reasons; the offline DSN, port and container fixtures.

---

## Steps

No step changes product code. A step is done when a measured number shrinks and a RED shows the new module catches what the old shape missed. Steps marked **gate behaviour change** change verdicts or wall time. Every step proves it lost no cell: `cargo nextest list` per binary before and after must give equal names, `dev/seeded/recall.py` outcomes per row stay equal (H4 adds a row), and the census does not grow. From H3 on a live cell with no declaration fails offline. PR counts are **(estimate)**.

| Step | Change | Done check | RED proof | Depends on |
|---|---|---|---|---|
| **H0** (this PR) | CONTEXT.md stand vocabulary; the shrink-only census with the six pins above | six counts equal their pins; growth fails; a shrink must lower its pin in the same diff | add `127.0.0.1:5434` to a `tests/live` file: `port literals: 813 against pin 812 (grew)` | none |
| **H1** Stand registry (2 PRs) | typed compose labels joined to product types; `LiveService::addr`, `env.rs:81-83`, `registry.rs`, `registry.py` and the `sources:`/`gate_profiles:` rows of `registry.yaml` delegate, then go | Rust hand port rows 25 + 3 to 0; YAML hand rows 27 to 0; untyped readers 2 to 0 | move mysql-cdc's host port in compose: today `env.rs:82` keeps 3307 and the live-module cells die with a driver error and are graded FAIL; after, the registry follows compose and a label that does not parse is refused offline | #1458 |
| **H2** Readiness owned by the entry (2 PRs) | one deep readiness per entry; the 7 missing healthchecks; `restart: unless-stopped` on the root file's containers; the AG and store checks of `stand_profiles.py` moved in; the identity probe | readiness places 7 to 1 module; containers without a healthcheck 7 to 0; root restart policies 0 to all; `dev/stand/README.md:47-48` "read the printed version" to a coded refusal | port open, wrong server: a tunnel or stale container answers on the entry's port with another identity; every TCP probe says up, the entry says DOWN and names both identities (the AG-secondary case is not a RED: `replica_problem` catches it) | H1 |
| **H3** Typed needs listed by the binary (1 PR, then 6-10 migration PRs by family) | the declaration hands out the DSN; `require_alive` and the hand ignore stand words go. Verdict contract: until H4 deletes `PANIC`, the need declaration prints the same down text, held by an offline test | `require_alive` 1,225 to 0; reasons naming a service 3,696 to derived; `live_needs.py` 293 lines to 0 | a cell that uses mysql-cdc but declares only mysql gets no URL (compile error); an offline test fails if the declaration's down text stops matching `PANIC` | H1 |
| **H4** The gate refuses before the first cell (1 PR) **gate behaviour change**, owner decision 1 | preflight reads the needs of the selected cells and checks exactly those entries; a down entry stops the gate naming the entry and its cells; `container_verdict` also reads current state; `PANIC`, the six skip-on-down sites and `skip_allow.STAND_SKIPS` are deleted; the NOT-GRADED-HERE ceiling becomes a typed host reason per cell | containers outside preflight 36 to 0; skip-on-down gate sites 6 to 0; live-module cells graded FAIL because their container is down to 0 | stop mysql-cdc (or oracle), both outside preflight today: the CDC cells die with driver errors graded FAIL and `run_rig_tests` stages SKIP; after, the gate refuses before the first cell naming mysql-cdc; a seeded recall row "container stopped" grades the refusal | H2, H3 |
| **H5** Locks keyed by (entry, scope) (2 PRs) **gate behaviour change**: wall time; scope not decided | one stand lock; nextest groups generated from S2; family names and helpers become (entry, scope) locks | lock names 7 + 3 helpers to entries; hand nextest names 297 to 0; `nextest_groups_guard.rs` (386 lines) to 0 | a cell that loses the race every time: hold a second mysql-cdc cell open and assert its session time zone while the `SET GLOBAL time_zone` cell runs; today it reads +09:00 every time, after, the time-zone cell declares server-global scope and the second cell waits | H3 |
| **H6** One object-name grammar (1 PR) | grammars 1-3 and the 4 fixed slot names fold into S4 | grammars 3 to 1; fixed names 4 to 0; `legacy_slot_names` 1 to 0 | create `perf_pg` as `cdc_stand.py:585` does, kill the tool: no sweep claims the slot today; after, it is swept | H1 |
| **H7** Seeds by entry (2 PRs) | each entry names its seed and its read-back; one Mongo seed; the CI stack is derived | Mongo seeds 2 to 1; CI hand lists 3 to 0 | drop a seed row: the read-back fails before any cell runs; today the loader exits 0 | H1, H3 |
| **H8** What a run may leave: one module (2 PRs) | S6 takes over `removes_dead_parts`, `first_part_rows` or #1459's `failed_run_manifest_files`, `Leftover`, `STATE_TABLES` and `FAILED_RUN_LEAVES_ENV`; `Leftover::ALL` compiler-checked, `STATE_TABLES` derived from the `StateDb` schema | deciding places 5 to 1; `STATE_TABLES` 24 hand rows to 0 | a mutant leaves an extra manifest row after a failed run; caught on every engine, per-engine table | #1468, then #1459 rebased on it |
| **H9** One generator, engine lists from the binary (3 PRs) | fold `state_cells!`; restore #1459's exact runner pin; generate init cells and the CDC and type bodies | `runner_cells!` and `phase_cells!` (and #1468's `state_cells!`) to 1; hand engine lists 74 to 0; sibling families 13 to 0; Python `engine ==` comparisons 312 to engine-specific only, ledgered | a throwaway `SourceType` variant fails to compile (E0004) | #1458, #1468, #1459, ADR-0042's init step |
| **H10** Ledgers by typed tuples (2 PRs) | `KNOWN_RED` and `skip_allow` keyed by (cell id, code, engine); a `LONG_FUNCTIONS` sum pin; the offline fake as S1's second adapter (scope not decided) | text-keyed `KNOWN_RED` entries 14 of 16 to 0; `*` patterns to 0; `LONG_FUNCTIONS` sum pinned; `exclude_re` entries the fake kills, measured on a CI mutants run | reword a known red's panic text: the match is by code and does not move | H3 |
| **H13** Source load graded in absolute bounds (2-3 PRs) | per engine, batch and CDC: neighbour OLTP p99 with vs without rivet per profile (safe, balanced); max transaction or snapshot age and log hold; shared read locks only; a statement census (a new statement is red until decided); a rows/s floor on the reference seed and hardware; each README source-safety claim names its cell | cells with absolute bounds 0 to the claimed set; statements outside the census 0; README source-safety claims without a graded cell 0 | a seeded slow neighbour query or a long-held snapshot on the reference stand: the absolute cell goes RED while the relative cell stays green (a release no worse than the previous one) | H2, H5, H7, H12 |
| **H12** Typed seed generated from the type ledger (1 PR) | `seeds/common/<engine>.sql` (Mongo in its own seed form) is generated from `docs/type-capability-matrix.yaml`; the other hand copies are deleted or replaced by the generated file; the release-oracle scenarios, the BigQuery leg and the golden read the generated table | hand copies 17 to 0 (11 files defining `rivet_type_matrix`, 6 fixture files); a committed seed file that differs from the generator output fails the guard | edit one value in `seeds/common/postgres.sql`: the guard goes RED and names the file; add a ledger row with no seed row: the guard goes RED | H1 |
| **H11** Matrices as generator output (2 PRs) | the 9 single-reader matrices are emitted or deleted; `docs/bench/matrix.yaml` gets a guard; `dev/matrices/_common/compose_profiles.yaml` goes in H1 | hand matrices 39 to 30; generated 0 to 9; unguarded 1 to 0 | delete a test a row names: the guard goes red | H9 |

**Order.** H0 then H1 (after #1458), H2, H3, H4. After H3: H5, H6, H7 in parallel, and H10. H12 after H1, alongside H5, H6, H7 and H10 (owner 2026-12-11). H13 after H2, H5, H7 and H12 (owner 2026-12-11). H8 after #1468 and #1459. H9 after #1458, #1468 and #1459. H11 last. About 25-30 PRs **(estimate)**.

### H0 as implemented

- `tests/offline/stand_census_ratchet.rs` counts, outside `tests/offline`, the six numbers of the baseline table and fails when any differs from its pin. Each pin carries a `ratchet-pin:` marker, so `pr_ready.py pins` reports a raise.
- **Scope.** The census reads the tracked files of `tests/ dev/ .github/ .githooks/ scripts/ seeds/` and `Makefile` with the extensions `.rs .py .yml .yaml .sh .toml .json .sql .js .cnf .xml`. The offline fixtures (`tests/offline/`), `tests/fixtures/`, `dev/research/`, `dev/spikes/`, `dev/stand/registry.yaml` and every compose file are excluded: the last two are the source of the names.
- **One compose reader.** Compose discovery, services, container names and host ports come from `tests/offline/compose_stand.rs`, which `live_service_ports_guard.rs` also uses. The `${VAR:-default}` host port is read as its default (`127.0.0.1:${MONGO_RS_HOST_PORT:-27018}:27017` publishes 27018) and tested in that module. A tracked compose file is a stand file when `dev/stand/registry.yaml` names it: the `project` of the `gate_profiles` entry carrying its path, or the `sources` container prefix when the file's services hold every source container; the union must be one project. The airflow recipe is not named, so it is not a stand file.
- **Port rules.** A compose host port of 1,000 or more is a whole token (no letter, digit, `_`, `-`, `#` or `.` around it). It is counted when its line carries a cue, or the line is the number alone (a multi-line tuple), or the line assigns the number to a name (`const PG: i32 = 5432;`, `pg = 5432`). A cue is a whole word or attached form: `port`, `_port`, `port_`, `url`, `_url`, `url_`, `host`, `_host`, `addr`, `127.0.0.1`, `localhost`, `0.0.0.0`, `host.docker.internal`, `://`, `u16`, `u32`, `i16`, `i32`, `on <n>`, `<digit>:<port>`, `}:<port>` and `<compose name>:<port>`. A port that is a multiple of 1,000 (3000, 9000, 10000) is an everyday quantity too, so it is counted only straight after an address (`http://127.0.0.1:9000`, `minio:9000`, `("127.0.0.1", 9000`) or alone on a line below one.
- The compose project of each stand file is read from `dev/stand/registry.yaml`, never a hand pair.
- **Stated limits.** Comments count: a port or name in a comment is a literal to migrate. Out of scope: `docs/`, `src/`, every file outside the listed directories and extensions (for example `.md`, `.env`, `.conf`, `Dockerfile`), untracked files, and the offline fixtures. In scope but not seen: a port that is not a multiple of 1,000 and sits on a line with no cue that is neither the number alone nor an assignment (`connect(db, 5432)`); a multiple of 1,000 not straight after an address (`"port": 9000`, a bare `9000` in a call); container names built at run time (`format!("rivet-{}-1", ..)`); a DSN with neither credentials nor a loopback host (`sqlite://x`); an `#[ignore]` reason outside `#[ignore = ...]`; a `require_alive` called through an alias (the `as` import is the one site). A quantity equal to a compose port on a cued line (a row count next to the word `host`) is counted. The count is a ratchet, so a blind spot narrows what it can catch and never makes a pin wrong.
- Re-measure: `cargo test --test offline_suite stand_census_ratchet`.
- Sync points removed: 2 (the census's own compose port parser, and its hard-coded list of compose files; the loopback guard's parser and discovery are the same code). Guards added: 1 (the census), which cannot be a derived list: it is the ratchet that H1-H5 shrink to zero.

## Relation to ADR-0042

ADR-0042 owns the product seams and, of its D8, only the rule that a refactor step lands with the axis that grades it. This ADR owns the test-side items: the amendment of 2026-12-10 (axis enums with a compiler-checked `ALL`, one runner vocabulary, no test-side capability tables), delivered by H8-H11, and the owner's harness items 2-4 (the queued list of that amendment's item 5). There is no separate ADR-0042 amendment.

## Bug classes each step closes

| Step | Vacuous green or misread verdict | Hand-sync drift | Environment leak |
|---|---|---|---|
| H0 | none | growth of the six counts stops | none |
| H1 | a moved port read as a product FAIL | 6 hand tables | inline DSNs that ignore env overrides |
| H2 | port open, wrong server | readiness in 7 places | Mac tunnel answers for devbox |
| H3 | a lost skip-log line reads as a pass | 3,696 reasons; the lexer | none |
| H4 | stand faults graded FAIL; 6 skip-on-down sites; events-only watchdog | none | 36 containers never checked |
| H5 | none | 297 hand nextest names | unlocked `SET GLOBAL time_zone`; family-keyed locks |
| H6 | none | 3 grammars | fixed slots pin WAL |
| H7 | seed graded by loader exit | two Mongo seeds | none |
| H8 | none | 5 leftover deciders | none |
| H9 | none | 74 engine lists | none |
| H10 | a known red matched by wording | text keys | none |
| H11 | an unguarded bench matrix | 9 single-reader matrices | none |
| H12 | a typed seed that drifts from the type ledger (no read of the ledger) | 17 hand copies of `rivet_type_matrix` | none |
| H13 | a release no worse than the previous one still hurts the source | relative-only source grading (wall, cpu, rss, harm) | none |

## Risks

- **H3's verdict contract.** Until H4 deletes `PANIC`, a migrated family whose down text changes silently moves from STAND-DOWN to FAIL. An offline test holds the text.
- **H4** reports before the first cell. With 0 restart policies in the root compose the gate would refuse more often; H2 adds them first (decision 5).
- **New live cells raise the census** until H3: each new `require_alive(` call or container-naming ignore reason needs a pin raise under "Ratchets raised" in its PR body. That is the intended cost of the ratchet.
- **#1468 / #1459 order** (decision 3): H8 and H9 assume #1468 first.
- **H5** may serialise more; its scope is not decided.

## Consequences

- A down container is reported once, before the first cell, under one cause, and no cell's FAIL is a stand fault. Today the run already ends non-green; what changes is where and how it is reported.
- The stand's names, ports and DSNs are written in compose only; the six hand tables and the literals the census counts go.
- The harness gains no new product behaviour; the gate gains a refusal (H4) and possibly a wall-time change (H5).
