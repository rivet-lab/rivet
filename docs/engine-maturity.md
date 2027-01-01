# Engine maturity: Preview and GA

A new source or warehouse ships as **Preview** first and becomes **GA** only when every
criterion below holds and is shown by a test or a gate cell. A criterion argued from reading the
code does not count.

## The criteria

| # | Criterion | Preview | GA |
|---|---|---|---|
| M1 | Every value type the engine documents either round-trips losslessly, compared cell by cell with an independent reader (DuckDB, or the engine's own rendering), or is refused by name. | the common types | every documented type |
| M2 | No silent loss or change: every lossy path either refuses or appears as a divergence in the type report. | required | required |
| M3 | Crash and resume: a fault at every hook the runner has loses nothing and duplicates only within at-least-once. | the main paths | every hook, in the fault catalog |
| M4 | Session and server state: one live test in a non-default state (zone, NLS, datestyle…) matches the default. | required | required |
| M5 | Evidence: every ledger with an engine column has a `test` cell or a justified `na`. Every `sound` cell is RED-proven. | required | required |
| M6 | Release gate: the engine has cells in the gate, green on the release candidate. | live module in the gate | gate cells for each mode, plus the version matrix |
| M7 | Mutation: in-diff mutants for the engine's code are CAUGHT or have a written, reviewed exclusion. | required | required |
| M8 | Docs: the reference page states prerequisites, refusals and known limits, and a document-driven run of it (followed literally) finds no divergence. | the reference page | a driven run |
| M9 | Field: a real workload outside the stand has run it. A source with no production database to run on is instead checked on two server versions, with loads into two warehouses compared with the source in every column and an independent CDC reader that agrees. A warehouse with none is instead checked on every supported server version, with every documented type compared with the source. | — | required |

## Where each engine stands (2026-09-28)

### Oracle source, batch — GA (2026-12-24, #309)

- **Met:**
  - M1 (the type matrix and every `columns:` override decoder — `int2`, `float4`,
    `float8` from BINARY_FLOAT, `date`, `timestamp_ns`, `timestamp_tz(_ns)`, `uuid`,
    `text` from every type — compared with Oracle's own rendering; a WE8ISO8859P1
    database's character types compared byte for byte with `UTL_I18N.STRING_TO_RAW`);
  - M2 (a `date` override on a value with a time of day, a `uuid` override on a RAW
    that is not 16 bytes and a `timestamp_ns` value past Arrow's range fail the run
    by code with the column named: `RIVET_SOURCE_VALUE_UNREPRESENTABLE`, exit 5);
  - M3 (every batch runner hook — single, incremental, chunked range with and
    without the checkpoint, sequential and parallel, keyset sequential and parallel —
    faulted on Oracle, then recovered, with every declared row compared with the
    database's own values; four Oracle faults in `dev/fault_catalog.yaml`, all
    detected);
  - M4 (a non-default NLS session);
  - M5;
  - M6 (the `live_oracle` module and an engine-matrix cell);
  - `rivet init` scaffolds no keyset key the planner refuses
    (`an_init_generated_config_runs_on_a_key_the_oracle_planner_cannot_seek`);
  - a `columns:` key in the wrong case is refused by `rivet check` as well as the run.
  - M9, on two server versions: 26ai Free (every change) and 21c XE (by hand, 2026-12-24), into ClickHouse and
    BigQuery from both. No production Oracle has run it.
- **Known limits:**
  - 19c is not verified: it has no freely pullable image;
  - 21c XE is amd64-only, so no stand cell runs it on every change. There a table of exactly 1000
    columns with LOBs fails by `chunk_by_key` (ORA-01792);
  - an override pairing with no decoder (a number type on a character column,
    `decimal(p > 38, s)`) passes `check` and fails at run;
  - M7: of the crate's mutants (2026-12-24, unit tests and then the live tests that reach each) two
    are caught by nothing, because they change nothing: `<=` for `<` in `before_year_one` (Oracle has
    no year 0) and an empty `Drop` of the change stream (the session it ends closes with the
    connection). They have no reviewed exclusion yet;
  - the driver: Oracle has published no stable `oracledb` crate, only betas.

### Oracle source, CDC through LogMiner — GA (2026-12-24, #324, ADR-0037)

- **Met:**
  - M8: a driven run on 2026-12-23 followed the reference page and the CDC section with new
    accounts holding only the listed grants: init, doctor, check, run, load into ClickHouse and an
    insert/update/delete cycle, and the documented refusals;
  - M1 (NUMBER, FLOAT, BINARY_*, DATE, TIMESTAMP in every form, character types, RAW; everything else is refused by name);
  - M2;
  - M3 (crash before ack, a large transaction crashed mid-flush);
  - M4 (a hostile logon NLS session);
  - M5 (every defect of `cdc-evidence-matrix` caught or na);
  - `rivet load` into ClickHouse (the snapshot and the changes, every captured type, a load killed after appending, a moved partition value, an added column, two tables, a re-baseline);
  - `rivet load` and `rivet compact` into BigQuery (both layouts, every captured type, crashes on the CDC leg, a config `rivet init` writes; on 2026-12-23 also about 1100 rows over three rounds of changes compared with Oracle in every column, 0 differences);
  - commits not yet on disk at the bound, and a checkpoint from before a PDB rewind (live cells);
  - long rows (`CSF`), one transaction across four log switches, a NOLOGGING direct-path insert
    (refused, exit 5): run by hand on 2026-12-23, no cell;
  - rows written by a direct-path insert are delivered; a DDL that moves rows without row changes stops the
    stream by code (live cells; the same cases by hand on 21c);
  - M9, on 26ai Free and 21c XE (2026-12-24): loads into ClickHouse and BigQuery from both, no difference in
    any column; Debezium 3.7.1 agrees in 8 of 8 scenarios on both, OpenLogReplicator 1.9 on 26ai by hand.
    No production Oracle has run it.
- **Known limits:**
  - bounded runs only;
  - LOB and the other types the reference page lists are refused by name;
  - `rivet load` of an Oracle stream into Snowflake is refused by code until the pre-release check of Snowflake;
  - 19c is not verified;
  - M6: the release gate runs the live module; its CDC stage has no Oracle arm yet;
  - the driver: Oracle has published no stable `oracledb` crate, only betas.

### ClickHouse load target — GA (2026-12-25, #308, ADR-0035)

- **Met:**
  - M1 (every row of `docs/type-capability-matrix.yaml` from each source engine, loaded and compared with the source's own values: 5430 checks, 0 red, on each of the five server versions, 2026-12-25; `dev/release_oracle/property_no_silent_null_load.py`);
  - M2 (a part holding a timestamp past DateTime64's range, or one whose footer cannot bound it, is refused before insert whether rivet sends it or ClickHouse pulls it, CH12; the rest are divergences in the type report);
  - M3 (a load killed after appending re-runs without changing the view; a load killed after adopting the table resumes into the log; a full load killed at each of its four fault points in `crates/rivet-core/src/test_hook.rs` re-runs to the source; a lost INSERT answer is resent only where a copy collapses, CH13);
  - M4 (a naive timestamp, declared `DateTime64(p, 'UTC')`, reads back as written in three session zones and on a server in Asia/Tokyo; a zone-less column of an older table loads with a warning naming the `ALTER`);
  - M5;
  - M6 (`clickhouse_load` gate cells for CDC per engine, full, incremental, the crash re-runs, the range refusal pushed and pulled, the retries, and the loader's three live lib tests);
  - M7 (the loader's HTTP methods are excluded in `.cargo/mutants.toml`, each exclusion naming the live test that kills it, all of which the gate runs);
  - `partition:` by column and granularity in every mode, the change log's view pinned to a cross-partition `FINAL` (CH8; live cells for full, CDC with a moving partition value, incremental, and a changed partition refused);
  - version order across a MySQL binlog renumbering: a checkpoint into a binlog `RESET MASTER` renumbered, or on another server, is refused with a remedy that empties the change log (#729); a changes-only stream whose checkpoint file is gone is refused (#730);
  - server versions: 24.8, 25.8, 26.3, 26.8 and 26.10 (2026-12-25, on commit a25f4b3d). On each, the gate's ClickHouse
    cells (40), the type matrix of M1, 76 load cells from the five sources (three load cycles of every mode, dropped and
    emptied tables, equal parts, a changed column type), and 23 cells on two replicas of a `Replicated` database, read back from both.
    Repeated on 8485bb20, the first commit that loads an Oracle change stream: 90 load cells, the 40 gate cells and 25
    replica cells pass on every version.
    The release gate runs 24.8; `dev/clickhouse/version_matrix.py` runs its cells on the others when started by hand;
  - `load.ca_file`: a load over `https://` to a server whose certificate a private CA signed is refused by its TLS cause without `ca_file` and lands with it (the stand serves HTTPS on 8443);
  - the named-collection pull from real GCS through an HMAC key: a live cell stages a CDC stream on a real bucket and ClickHouse reads its parts itself (`RIVET_TEST_GCS_HMAC_ID`/`_SECRET`; measured 2026-10-31);
  - M8 (the reference page, [recipes/clickhouse-load.md](recipes/clickhouse-load.md), with its known limits; a driven run on 2026-11-02 followed it on ClickHouse 24.8 from PostgreSQL CDC into real GCS: init, run, load, an insert/update/delete cycle, a re-load, `compact`, the type report, the pull through an HMAC-key collection with and without its grant, a changed partition with and without new parts, all under exactly the grants the page lists. The source took `--tls disable`, because the stand's PostgreSQL has no TLS; the divergences it found are fixed in the page and the messages).
  - M9, by the version runs above. No production workload has run it.
- **Known limits:**
  - ClickHouse Cloud is not tested;
  - the limits the [recipe](recipes/clickhouse-load.md#known-limits) lists.
