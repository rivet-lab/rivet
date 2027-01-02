//! Engine-agnostic chunking scenario STAND.
//!
//! Declare a scenario once (a table SHAPE + the export CONFIG + the EXPECTed
//! outcome); the stand seeds the shape on each engine, runs rivet, and asserts.
//! The ONLY engine-specific code is the per-engine seeder (`seed_*`) and the
//! per-engine URL/Rig constructor — everything else is shared. This closes the
//! coverage gap the `docs/chunking-matrix.yaml` ledger records: several guards
//! (sparse bail/warn, NULL-keyed bail) had ZERO engine-level tests, only
//! unit coverage inside `crates/rivet-pipeline/src/pipeline/chunked/detect.rs`.
//!
//! First scenario: the sparse-key guard — the exact footgun that shipped. A key
//! whose SPAN vastly exceeds its row count makes range chunking explode into
//! near-empty windows; the planner must refuse (bail) where a scan-free estimate
//! PROVES it (PG/MSSQL) and warn where it can only suspect it (MySQL — no
//! trustworthy estimate).
//!
//! Run: `docker compose up -d postgres mysql mssql && cargo test --test live_suite -- --ignored chunking_stand`.

use crate::common::need::{
    Azurite, DuckDb, Minio, Mssql, Mysql, Needs, Postgres, needs, needs_source,
};
use crate::common::*;

use mysql::prelude::Queryable;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rivet::config::SourceType;

/// Total rows across every parquet part under `dir` — for "no row loss" asserts.
fn count_parquet_rows(dir: &std::path::Path) -> usize {
    let mut n = 0;
    for path in files_with_extension(dir, "parquet") {
        let bytes = std::fs::read(&path).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
            .unwrap()
            .build()
            .unwrap();
        for batch in reader {
            n += batch.unwrap().num_rows();
        }
    }
    n
}

/// The three SQL engines the stand runs a scenario across. (Mongo pages `_id`
/// and has no BETWEEN-over-span shape, so the sparse guard is n/a there.)
#[derive(Clone, Copy)]
enum Eng {
    Pg,
    My,
    Ms,
    Or,
}

/// One committed Oracle statement as the stand's `rivet` user.
#[cfg(feature = "oracle")]
fn ora(sql: &str) {
    ora_exec(sql);
}

#[cfg(not(feature = "oracle"))]
fn ora(_sql: &str) {
    unreachable!("Eng::Or cells are compiled only with the `oracle` feature");
}

/// A row source of `n` = 1..=`rows`: two small `CONNECT BY` sets joined, so a 300k-row seed holds no 300k-level hierarchy in PGA (three at once hit ORA-04036 on Oracle Free); with `APPEND` into a `NOLOGGING` table it also writes almost no redo for the LogMiner cells beside it to mine.
fn ora_series(rows: i64) -> String {
    format!(
        "(SELECT (a.l - 1) * 1000 + b.l AS n \
           FROM (SELECT LEVEL l FROM dual CONNECT BY LEVEL <= {}) a, \
                (SELECT LEVEL l FROM dual CONNECT BY LEVEL <= 1000) b) WHERE n <= {rows}",
        (rows + 999) / 1000
    )
}

/// Gather optimizer statistics, Oracle's `ANALYZE` (fills `NUM_ROWS` and `AVG_ROW_LEN`).
fn ora_stats(table: &str) {
    ora(&format!(
        "BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER, '{table}'); END;"
    ));
}

impl Eng {
    /// The stand's name for the source `kind`.
    fn of(kind: SourceType) -> Eng {
        match kind {
            SourceType::Postgres => Eng::Pg,
            SourceType::Mysql => Eng::My,
            SourceType::Mssql => Eng::Ms,
            SourceType::Oracle => Eng::Or,
            SourceType::Mongo => no_cell(kind),
        }
    }

    /// Declare this engine's batch stand entry as the cell's need.
    fn require(self) {
        self.require_with::<()>();
    }

    /// Declare this engine's batch stand entry and `N` as the cell's needs, and hand back `N`'s handles.
    fn require_with<N: Needs>(self) -> N::Held {
        let engine =
            SourceType::from_key_name(self.ledger_key()).expect("a ledger key names an engine");
        needs_source::<N>(engine)
    }

    /// A fresh table name as the engine's catalog stores it (Oracle folds unquoted names to upper case).
    fn table_name(self, prefix: &str) -> String {
        let name = unique_name(prefix);
        match self {
            Eng::Or => name.to_uppercase(),
            Eng::Pg | Eng::My | Eng::Ms => name,
        }
    }

    /// A fixture column as a config key must spell it (the Oracle catalog holds it upper-case).
    fn col(self, name: &str) -> String {
        match self {
            Eng::Or => name.to_uppercase(),
            Eng::Pg | Eng::My | Eng::Ms => name.to_string(),
        }
    }

    /// The engine's key in docs/type-capability-matrix.yaml and its seed's name under seeds/generated.
    fn ledger_key(self) -> &'static str {
        match self {
            Eng::Pg => "postgres",
            Eng::My => "mysql",
            Eng::Ms => "mssql",
            Eng::Or => "oracle",
        }
    }

    /// The generated type matrix's timezone-aware column: the column of the ledger dialect's `seed.tz_native` type in `seeds/generated/<engine>.sql`.
    fn tz_column(self) -> String {
        let root = env!("CARGO_MANIFEST_DIR");
        let read =
            |p: String| std::fs::read_to_string(&p).unwrap_or_else(|e| panic!("read {p}: {e}"));
        let ledger: serde_yaml_ng::Value =
            serde_yaml_ng::from_str(&read(format!("{root}/docs/type-capability-matrix.yaml")))
                .expect("the type ledger parses");
        let native = ledger["engines"][self.ledger_key()]["seed"]["tz_native"]
            .as_str()
            .unwrap_or_else(|| panic!("engines.{}.seed.tz_native is missing", self.ledger_key()))
            .to_string();
        read(format!("{root}/seeds/generated/{}.sql", self.ledger_key()))
            .lines()
            .filter_map(|l| l.trim().strip_suffix(','))
            .find_map(|d| {
                d.strip_suffix(native.as_str())
                    .and_then(|n| n.strip_suffix(' '))
            })
            .unwrap_or_else(|| panic!("the generated seed declares no {native} column"))
            .to_string()
    }

    fn rig(self, table: &str) -> Rig {
        match self {
            Eng::Pg => Rig::pg_batch(&format!("public.{table}")),
            Eng::My => Rig::mysql_batch(table),
            Eng::Ms => Rig::mssql_batch(&format!("dbo.{table}")),
            Eng::Or => Rig::oracle_batch(table),
        }
    }

    /// The schema-qualified table name to embed in a raw `also_export` query —
    /// same qualification [`Eng::rig`] applies to the main export's `table:`.
    fn qualified(self, table: &str) -> String {
        match self {
            Eng::Pg => format!("public.{table}"),
            Eng::My | Eng::Or => table.to_string(),
            Eng::Ms => format!("dbo.{table}"),
        }
    }
}

/// As [`insert_dense_range`], but also fills the `pad` column — for the SEEDING
/// leg of a split fixture, whose giant must carry bytes across its whole span.
/// The grow leg deliberately keeps using the narrow twin: `pad` is NULLable, and
/// the width is only needed for the PRIMING run that sets the split ratio.
fn insert_dense_range_padded(eng: Eng, table: &str, lo: i64, hi: i64, pad_bytes: usize) {
    let (pg, my, ms) = (
        format!("repeat('x', {pad_bytes})"),
        format!("REPEAT('x', {pad_bytes})"),
        format!("REPLICATE('x', {pad_bytes})"),
    );
    match eng {
        Eng::Pg => {
            let mut c = pg_connect();
            c.batch_execute(&format!(
                "INSERT INTO {table} (id, payload, pad) \
                 SELECT g, g, {pg} FROM generate_series({lo}, {hi}) g"
            ))
            .unwrap();
        }
        Eng::My => {
            let mut c = mysql_connect();
            c.query_drop(format!(
                "SET SESSION cte_max_recursion_depth = {}",
                hi - lo + 10
            ))
            .unwrap();
            c.query_drop(format!(
                "INSERT INTO {table} (id, payload, pad) \
                 WITH RECURSIVE seq AS (SELECT {lo} n UNION ALL SELECT n+1 FROM seq WHERE n < {hi}) \
                 SELECT n, n, {my} FROM seq"
            ))
            .unwrap();
        }
        Eng::Ms => {
            mssql_exec(&format!(
                "INSERT INTO {table} (id, payload, pad) \
                 SELECT value, value, {ms} FROM GENERATE_SERIES(CAST({lo} AS BIGINT), CAST({hi} AS BIGINT))"
            ));
        }
        Eng::Or => ora(&format!(
            "INSERT /*+ APPEND */ INTO {table} (id, payload, pad) \
             SELECT {lo} - 1 + n, {lo} - 1 + n, RPAD('x', {pad_bytes}, 'x') FROM {}",
            ora_series(hi - lo + 1)
        )),
    }
}

/// Append `id`s `lo..=hi` (payload = id) to a `(id BIGINT PK, payload INT)` stand
/// table — the source-GROWTH leg of the split-resume scenario, per engine.
fn insert_dense_range(eng: Eng, table: &str, lo: i64, hi: i64) {
    match eng {
        Eng::Pg => {
            let mut c = pg_connect();
            c.batch_execute(&format!(
                "INSERT INTO {table} (id, payload) SELECT g, g FROM generate_series({lo}, {hi}) g"
            ))
            .unwrap();
        }
        Eng::My => {
            let mut c = mysql_connect();
            c.query_drop(format!(
                "SET SESSION cte_max_recursion_depth = {}",
                hi - lo + 10
            ))
            .unwrap();
            c.query_drop(format!(
                "INSERT INTO {table} (id, payload) \
                 WITH RECURSIVE seq AS (SELECT {lo} n UNION ALL SELECT n+1 FROM seq WHERE n < {hi}) \
                 SELECT n, n FROM seq"
            ))
            .unwrap();
        }
        Eng::Ms => {
            mssql_exec(&format!(
                "INSERT INTO {table} (id, payload) \
                 SELECT value, value FROM GENERATE_SERIES(CAST({lo} AS BIGINT), CAST({hi} AS BIGINT))"
            ));
        }
        Eng::Or => ora(&format!(
            "INSERT /*+ APPEND */ INTO {table} (id, payload) SELECT {lo} - 1 + n, {lo} - 1 + n FROM {}",
            ora_series(hi - lo + 1)
        )),
    }
}

/// Seed a GAPPY (but not sparse) `(id BIGINT PK, payload INT)` table at split
/// scale: two dense blocks of `block` rows separated by a `block`-wide hole
/// (`1..=block` and `2*block+1..=3*block`), `2*block` rows over a span of
/// `3*block` (ratio ~1.5, below the sparse floor so the split is not refused).
/// The interior split boundaries land in or beside the hole — the exact shape a
/// re-sample would place differently after growth. Returns the table, cleanup,
/// and the full id set.
fn seed_gappy_split(
    eng: Eng,
    block: i64,
) -> (String, StandCleanup, std::collections::BTreeSet<i64>) {
    let (table, guard) = seed_dense_wide(eng, block, SPLIT_PAD_BYTES); // 1..=block
    insert_dense_range_padded(eng, &table, 2 * block + 1, 3 * block, SPLIT_PAD_BYTES);
    let ids: std::collections::BTreeSet<i64> =
        (1..=block).chain(2 * block + 1..=3 * block).collect();
    (table, guard, ids)
}

/// Split+pool crash-resume across a stand shape — the engine-agnostic proof of
/// finding 2 (split-window persistence). `table` holds `original_ids`; a small
/// sibling export makes the giant the clear long pole so `advise_split` realizes
/// the split into the pool. Run 1 splits and crashes a unit mid-way; if `grow`
/// is set the source then GAINS rows `grow.0..=grow.1` (the input that shifts a
/// re-sampled partition); run 2 resumes. The manifest must DECLARE every
/// ORIGINAL id afterwards — read with the orphan-immune `dir_manifest_copy_id_set`
/// (a crash leaves pre-shift orphans a raw read would miscount). Every unit is
/// unfinished after the crash and plans the keys its window holds now, the last
/// window has no ceiling, so the rows gained land too: every current id, once.
fn run_pool_split_resume(
    eng: Eng,
    table: &str,
    original_ids: &std::collections::BTreeSet<i64>,
    grow: Option<(i64, i64)>,
) {
    // Default arm: RANGE chunking (`chunk_column`), crashed mid-chunk via the chunked
    // runner's `chunk_export` error hook.
    run_pool_split_resume_with(
        eng,
        table,
        original_ids,
        grow,
        &format!("chunk_column: {}", eng.col("id")),
        ("RIVET_TEST_ERROR_AT", "chunk_export:1"),
    );
}

/// As [`run_pool_split_resume`] but with the key STRATEGY line and the mid-run crash
/// hook parameterised, so the identical split→crash→(grow)→resume proof runs over BOTH
/// range chunking (`chunk_column` + `chunk_export` error) AND keyset (`chunk_by_key` +
/// the `after_keyset_page` PANIC — the keyset runner has no `chunk_export` hook, and a
/// panic is the hard-crash-with-no-manifest shape the reconstruct fill must survive).
fn run_pool_split_resume_with(
    eng: Eng,
    table: &str,
    original_ids: &std::collections::BTreeSet<i64>,
    grow: Option<(i64, i64)>,
    key_line: &str,
    crash: (&str, &str),
) {
    run_pool_split_rerun_with(eng, table, original_ids, grow, key_line, crash, true);
}

/// As [`run_pool_split_resume_with`], with run 2 passing `--resume` only when `resume` is set.
fn run_pool_split_rerun_with(
    eng: Eng,
    table: &str,
    original_ids: &std::collections::BTreeSet<i64>,
    grow: Option<(i64, i64)>,
    key_line: &str,
    crash: (&str, &str),
    resume: bool,
) {
    let n = i64::try_from(original_ids.len()).unwrap();
    let chunk = (n / 4).max(1); // 2 units of n/2 → 2 chunks/pages each → the hook fires
    let sibling_q = format!("SELECT id FROM {} WHERE id <= 100", eng.qualified(table));
    let sibling = unique_name("split_sibling");
    let rig = eng
        .rig(table)
        .mode("chunked")
        .export_line(key_line)
        .export_line(&format!("chunk_size: {chunk}"))
        .export_line("parallel_safe: true")
        .also_export(&sibling, &sibling_q)
        .also_export_line("parallel_safe: true");
    let cfg = rig.config_path();

    // Prime durations, clear, so the split fires on run 1.
    let primed = run_rivet_env(&["apply", cfg.to_str().unwrap(), "--pool", "2"], &[]);
    assert!(
        primed.status.success(),
        "priming run must succeed ({}):\n{}",
        primed.status,
        String::from_utf8_lossy(&primed.stderr)
    );
    record_as_dominating(&cfg, rig.export_name(), &sibling);
    let d = rig.out_dir();
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();

    // Run 1: split + crash a unit mid-way.
    let crashed = run_rivet_env(
        &["apply", cfg.to_str().unwrap(), "--pool", "2", "--split"],
        &[crash],
    );
    // PRECONDITION before the product assertion. `--split` is purely ADVISORY:
    // `pool::advise_split` declines unless the giant beats the next-longest by
    // more than R (3.0 at the `apply --pool --split` call site in run.rs) on
    // PREDICTED seconds, which come from the priming run's recorded durations.
    // The sibling is 100 rows but still pays a full connect + plan + write, so
    // on a fast engine or a loaded runner the ratio can fall under 3 and NO
    // units are produced — nothing to error, run 1 succeeds, and the assertion
    // below then blames the product for an inert fixture. That is exactly how
    // this read in CI (`stand_pool_split_gappy_key_{mysql,mssql}` and
    // `..._resume_grows_mssql`, red on the 2026-08-16 nightly while green
    // locally, and green on postgres in the same run — a ratio, not a bug).
    //
    // So: check the fixture FIRST, and when it is inert say so with the numbers
    // the advisor actually used, rather than reporting a product failure.
    {
        let runs = recorded_export_runs(&cfg, &[rig.export_name(), &sibling]);
        // ANY status: this run crashes its units on purpose, so a unit that did
        // its job records a FAILED row, not a successful one.
        let units = runs.iter().filter(|(n, ..)| n.contains('#')).count();
        {
            // The priming run's successes are what the advisor predicted from.
            // ONE entry per export NAME (its longest run): the advisor compares
            // the longest export to the next-longest OTHER export, so a list
            // that repeats one name would report it dominating ITSELF — ratio
            // 1.00 on a giant that in fact dominates 15x (caught RED-proving
            // this guard, 2026-08-16).
            let mut best: std::collections::BTreeMap<String, (i64, i64)> =
                std::collections::BTreeMap::new();
            for (n, st, ms, rows) in &runs {
                if n.contains('#') || st != "success" {
                    continue;
                }
                let e = best.entry(n.clone()).or_insert((0, 0));
                if *ms > e.0 {
                    *e = (*ms, *rows);
                }
            }
            let mut primed: Vec<_> = best
                .into_iter()
                .map(|(n, (ms, rows))| (n, ms, rows))
                .collect();
            primed.sort_by_key(|(_, ms, _)| -*ms);
            let ratio = match primed.as_slice() {
                [(_, a, _), (_, b, _), ..] if *b > 0 => f64_of(*a) / f64_of(*b),
                _ => f64::NAN,
            };
            // Report the MARGIN on every run, not only on the failing one. The
            // ratio is a property of the machine as much as the fixture (local
            // 15x, CI 1.52), so a nightly that passes at 3.1 is one slow disk
            // away from the failure this guard exists to explain — and without
            // this line the log says nothing until it is already red.
            eprintln!(
                "split fixture margin: ratio {ratio:.2} vs R=3.0, {units} unit(s), primed {primed:?}"
            );
            assert!(
                units >= 2,
                "FIXTURE INERT, not a product failure: `--split` produced {units} unit(s), so no \
                 unit could error and run 1 was always going to succeed — the assertion below \
                 would blame the product for the fixture's own failure to set up. \
                 `pool::advise_split` declines unless the giant beats the next-longest by more \
                 than R=3.0 on PREDICTED seconds (from the priming run) AND the split lowers the \
                 predicted wall. The priming run measured {primed:?} (ratio {ratio:.2} vs R=3.0). \
                 If the ratio is comfortably past 3, the decline came from another gate — read \
                 `pool::advise_split`. Do not relax the assertion below."
            );
        }
    }

    assert!(
        !crashed.status.success(),
        "run 1 must fail (a unit errored mid-split):\n{}",
        String::from_utf8_lossy(&crashed.stderr)
    );
    let partial = i64::try_from(duckdb_total_parquet_rows(&rig.out_dir())).unwrap();
    assert!(
        partial < n,
        "run 1 must leave the split INCOMPLETE (a unit crashed), got {partial} of {n}"
    );
    let left = run_rivet_env(&["validate", "-c", cfg.to_str().unwrap()], &[]);
    let refusal = match std::fs::read_to_string(rig.out_dir().join("manifest.json")) {
        Err(_) => (Some(3), "RIVET_VERIFY_DELIVERY_ABSENT"),
        Ok(m) if m.contains("\"status\": \"failed\"") => {
            (Some(1), "RIVET_VERIFY_RUN_NOT_SUCCESSFUL")
        }
        Ok(_) => (Some(3), "RIVET_VERIFY_DELIVERY_UNFINISHED"),
    };
    let said = String::from_utf8_lossy(&left.stdout);
    assert!(
        left.status.code() == refusal.0 && said.contains(refusal.1),
        "`validate` over a split that did not finish owes {refusal:?}: {:?} {said}",
        left.status
    );

    // Optional source growth between the crash and the resume.
    if let Some((lo, hi)) = grow {
        insert_dense_range(eng, table, lo, hi);
    }

    // Run 2: split + resume — must reconstruct the ORIGINAL partition.
    let mut args = vec!["apply", cfg.to_str().unwrap(), "--pool", "2", "--split"];
    if resume {
        args.push("--resume");
    }
    let resumed = beside_files_that_come_and_go(&rig.out_dir(), || run_rivet_env(&args, &[]));
    assert!(
        resumed.status.success(),
        "resume run must succeed:\n{}",
        String::from_utf8_lossy(&resumed.stderr)
    );

    let declared = dir_manifest_copy_id_set(&rig.out_dir());
    let missing: Vec<i64> = original_ids
        .iter()
        .copied()
        .filter(|id| !declared.contains(id))
        .collect();
    assert!(
        missing.is_empty(),
        "resume must preserve every ORIGINAL id in the manifest: {} of {n} missing (e.g. {:?})",
        missing.len(),
        &missing[..missing.len().min(8)]
    );
    let grown = grow.map_or(0, |(lo, hi)| hi - lo + 1);
    assert_eq!(
        (
            i64::try_from(declared.len()).unwrap(),
            dir_manifest_copy_total_rows(&rig.out_dir())
        ),
        (n + grown, n + grown),
        "a re-run, resumed or fresh, declares every current id exactly once"
    );
    assert_an_unmarkable_prefix_stops_by_code(&rig);
    assert_validate_ignores_a_collected_failed_unit(&rig);
}

/// `apply --pool --split --resume` over whole units whose prefix `_SUCCESS` cannot be written stops by the marker's code; the marker is put back after.
fn assert_an_unmarkable_prefix_stops_by_code(rig: &Rig) {
    let cfg = rig.config_path();
    let marker = rig.out_dir().join("_SUCCESS");
    let body = std::fs::read(&marker).expect("a whole split prefix is marked");
    std::fs::remove_file(&marker).unwrap();
    std::fs::create_dir(&marker).unwrap();
    let args = ["apply", cfg.to_str().unwrap(), "--pool", "2", "--split"];
    let blocked = run_rivet_env(&[&args[..], &["--resume"]].concat(), &[]);
    std::fs::remove_dir(&marker).unwrap();
    std::fs::write(&marker, body).unwrap();
    let stderr = String::from_utf8_lossy(&blocked.stderr);
    assert_eq!(
        (
            blocked.status.success(),
            stderr.contains("[RIVET_DEST_SUCCESS_MARKER_NOT_WRITTEN]")
        ),
        (false, true),
        "(exit 0, coded)\n{stderr}"
    );
}

/// A failed attempt of a unit whose parts were collected must not fail `validate --depth full` on a prefix whose successes are whole.
fn assert_validate_ignores_a_collected_failed_unit(rig: &Rig) {
    let export = rig.export_name();
    let control = rig.cli(&["validate", "--export", export, "--depth", "full"]);
    assert!(
        control.status.success(),
        "control: validate --depth full of the whole split prefix must exit 0:\n{}{}",
        String::from_utf8_lossy(&control.stdout),
        String::from_utf8_lossy(&control.stderr)
    );
    let dir = rig.out_dir();
    let unit = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("manifest-"))
        })
        .expect("a unit manifest copy");
    let mut failed: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&unit).unwrap()).unwrap();
    failed["run_id"] = "collected-failed-attempt".into();
    failed["status"] = "failed".into();
    failed["finished_at"] = "2000-01-01T00:00:00+00:00".into();
    for part in failed["parts"].as_array_mut().unwrap() {
        part["path"] = "collected-by-gc.parquet".into();
    }
    std::fs::write(
        dir.join(rivet::manifest::run_unique_manifest_name(
            "collected-failed-attempt",
        )),
        serde_json::to_vec(&failed).unwrap(),
    )
    .unwrap();
    let after = rig.cli(&["validate", "--export", export, "--depth", "full"]);
    assert!(
        after.status.success(),
        "a failed attempt whose parts were collected must not fail a prefix whose successes are whole:\n{}{}",
        String::from_utf8_lossy(&after.stdout),
        String::from_utf8_lossy(&after.stderr)
    );
}

/// Drops the stand's temp table on scope exit, per engine.
struct StandCleanup(Eng, String);
impl Drop for StandCleanup {
    fn drop(&mut self) {
        match self.0 {
            Eng::Pg => drop(PgTable::adopt(self.1.clone())),
            Eng::My => drop(MysqlTable::adopt(self.1.clone())),
            Eng::Ms => mssql_drop_table(&self.1),
            Eng::Or => {
                let sql = format!("DROP TABLE {} PURGE", self.1);
                let _ = std::panic::catch_unwind(|| ora(&sql));
            }
        }
    }
}

/// Seed a SPARSE integer-PK table: `rows` rows whose `id` is spread across a
/// span vastly larger than the row count (`id = 1 + i*step`), so range chunking
/// at `chunk_size` produces ~span/chunk_size near-empty windows. `rows` stays
/// ABOVE chunk_size so the small-table Snapshot escape does not pre-empt the
/// range plan. Returns the table name + a cleanup guard.
fn seed_sparse(eng: Eng, rows: i64, step: i64) -> (String, StandCleanup) {
    let table = eng.table_name("stand_sparse");
    let guard = StandCleanup(eng, table.clone());
    match eng {
        Eng::Pg => {
            let mut c = pg_connect();
            c.batch_execute(&format!(
                "CREATE TABLE {table} (id BIGINT PRIMARY KEY, payload INT NOT NULL);
                 INSERT INTO {table} (id, payload)
                 SELECT 1 + g * {step}, g FROM generate_series(0, {n}) g;
                 ANALYZE {table};",
                n = rows - 1
            ))
            .unwrap();
        }
        Eng::My => {
            let mut c = mysql_connect();
            c.query_drop(format!(
                "CREATE TABLE {table} (id BIGINT PRIMARY KEY, payload INT NOT NULL)"
            ))
            .unwrap();
            c.query_drop(format!(
                "SET SESSION cte_max_recursion_depth = {}",
                rows + 10
            ))
            .unwrap();
            c.query_drop(format!(
                "INSERT INTO {table} (id, payload) \
                 WITH RECURSIVE seq AS (SELECT 0 n UNION ALL SELECT n+1 FROM seq WHERE n < {last}) \
                 SELECT 1 + n * {step}, n FROM seq",
                last = rows - 1
            ))
            .unwrap();
        }
        Eng::Ms => {
            mssql_exec(&format!(
                "CREATE TABLE {table} (id BIGINT PRIMARY KEY, payload INT NOT NULL)"
            ));
            mssql_exec(&format!(
                "INSERT INTO {table} (id, payload) \
                 SELECT 1 + CAST(value AS BIGINT) * {step}, value \
                 FROM GENERATE_SERIES(CAST(0 AS BIGINT), CAST({last} AS BIGINT))",
                last = rows - 1
            ));
            mssql_exec(&format!("UPDATE STATISTICS {table}"));
        }
        Eng::Or => {
            ora(&format!(
                "CREATE TABLE {table} (id NUMBER(18) PRIMARY KEY, payload NUMBER(9) NOT NULL)"
            ));
            ora(&format!(
                "INSERT INTO {table} (id, payload) SELECT 1 + (LEVEL - 1) * {step}, LEVEL - 1 \
                 FROM dual CONNECT BY LEVEL <= {rows}"
            ));
            ora_stats(&table);
        }
    }
    (table, guard)
}

/// Seed a table whose intended chunk key `k` is NULLABLE and actually CONTAINS
/// NULLs (every other row). Range chunking filters `WHERE k BETWEEN min AND max`,
/// which excludes NULL — so those rows would silently vanish. The planner must
/// refuse (`bail_if_null_keyed`). `id` is a NOT NULL PK so the table is otherwise
/// well-formed. Small is fine: the NULL guard fires before chunk generation.
fn seed_nullable_key(eng: Eng, rows: i64) -> (String, StandCleanup) {
    let table = eng.table_name("stand_nullkey");
    let guard = StandCleanup(eng, table.clone());
    match eng {
        Eng::Pg => {
            let mut c = pg_connect();
            c.batch_execute(&format!(
                "CREATE TABLE {table} (id BIGINT PRIMARY KEY, k INT);
                 INSERT INTO {table} (id, k)
                 SELECT g, CASE WHEN g % 2 = 0 THEN NULL ELSE g END
                 FROM generate_series(1, {rows}) g;"
            ))
            .unwrap();
        }
        Eng::My => {
            let mut c = mysql_connect();
            c.query_drop(format!(
                "CREATE TABLE {table} (id BIGINT PRIMARY KEY, k INT NULL)"
            ))
            .unwrap();
            c.query_drop(format!(
                "SET SESSION cte_max_recursion_depth = {}",
                rows + 10
            ))
            .unwrap();
            c.query_drop(format!(
                "INSERT INTO {table} (id, k) \
                 WITH RECURSIVE seq AS (SELECT 1 n UNION ALL SELECT n+1 FROM seq WHERE n < {rows}) \
                 SELECT n, IF(n % 2 = 0, NULL, n) FROM seq"
            ))
            .unwrap();
        }
        Eng::Ms => {
            mssql_exec(&format!(
                "CREATE TABLE {table} (id BIGINT PRIMARY KEY, k INT NULL)"
            ));
            mssql_exec(&format!(
                "INSERT INTO {table} (id, k) \
                 SELECT value, IIF(value % 2 = 0, NULL, value) \
                 FROM GENERATE_SERIES(CAST(1 AS BIGINT), CAST({rows} AS BIGINT))"
            ));
        }
        Eng::Or => {
            ora(&format!(
                "CREATE TABLE {table} (id NUMBER(18) PRIMARY KEY, k NUMBER(9))"
            ));
            ora(&format!(
                "INSERT INTO {table} (id, k) \
                 SELECT LEVEL, CASE WHEN MOD(LEVEL, 2) = 0 THEN NULL ELSE LEVEL END \
                 FROM dual CONNECT BY LEVEL <= {rows}"
            ));
        }
    }
    (table, guard)
}

/// Seed a table whose intended chunk key `k` is a TEXT/VARCHAR column (a
/// NOT NULL `id` BIGINT PK keeps the table otherwise well-formed). Range
/// chunking derives integer min/max boundaries and slices with `BETWEEN`, so a
/// text key would silently drop every value between two window boundaries — the
/// planner must REFUSE it (#103). Small is fine: the integer-family guard fires
/// at plan time, before any chunk generation.
fn seed_text_keyed(eng: Eng, rows: i64) -> (String, StandCleanup) {
    let table = eng.table_name("stand_textkey");
    let guard = StandCleanup(eng, table.clone());
    match eng {
        Eng::Pg => {
            let mut c = pg_connect();
            c.batch_execute(&format!(
                "CREATE TABLE {table} (id BIGINT PRIMARY KEY, k VARCHAR(20) NOT NULL);
                 INSERT INTO {table} (id, k) SELECT g, 'v' || g FROM generate_series(1, {rows}) g;
                 ANALYZE {table};"
            ))
            .unwrap();
        }
        Eng::My => {
            let mut c = mysql_connect();
            c.query_drop(format!(
                "CREATE TABLE {table} (id BIGINT PRIMARY KEY, k VARCHAR(20) NOT NULL)"
            ))
            .unwrap();
            c.query_drop(format!(
                "SET SESSION cte_max_recursion_depth = {}",
                rows + 10
            ))
            .unwrap();
            c.query_drop(format!(
                "INSERT INTO {table} (id, k) \
                 WITH RECURSIVE seq AS (SELECT 1 n UNION ALL SELECT n+1 FROM seq WHERE n < {rows}) \
                 SELECT n, CONCAT('v', n) FROM seq"
            ))
            .unwrap();
        }
        Eng::Ms => {
            mssql_exec(&format!(
                "CREATE TABLE {table} (id BIGINT PRIMARY KEY, k VARCHAR(20) NOT NULL)"
            ));
            mssql_exec(&format!(
                "INSERT INTO {table} (id, k) \
                 SELECT value, 'v' + CAST(value AS VARCHAR(20)) \
                 FROM GENERATE_SERIES(CAST(1 AS BIGINT), CAST({rows} AS BIGINT))"
            ));
            mssql_exec(&format!("UPDATE STATISTICS {table}"));
        }
        Eng::Or => {
            ora(&format!(
                "CREATE TABLE {table} (id NUMBER(18) PRIMARY KEY, k VARCHAR2(20) NOT NULL)"
            ));
            ora(&format!(
                "INSERT INTO {table} (id, k) SELECT LEVEL, 'v' || LEVEL \
                 FROM dual CONNECT BY LEVEL <= {rows}"
            ));
            ora_stats(&table);
        }
    }
    (table, guard)
}

/// Seed a table whose sole unique PK is a `DECIMAL(15,0)` — a keyset key the
/// cursor cannot advance (`extract_last_cursor_value` has no decimal arm). The
/// planner must refuse `chunk_by_key` on it at plan time, not fail mid-run after a
/// partial write (#dogfood).
fn seed_decimal_pk(eng: Eng, rows: i64) -> (String, StandCleanup) {
    let table = eng.table_name("stand_deckey");
    let guard = StandCleanup(eng, table.clone());
    match eng {
        Eng::Pg => {
            let mut c = pg_connect();
            c.batch_execute(&format!(
                "CREATE TABLE {table} (dkey DECIMAL(15,0) PRIMARY KEY, v TEXT NOT NULL);
                 INSERT INTO {table} (dkey, v) SELECT g, 'v'||g FROM generate_series(1, {rows}) g;
                 ANALYZE {table};"
            ))
            .unwrap();
        }
        Eng::My => {
            let mut c = mysql_connect();
            c.query_drop(format!(
                "CREATE TABLE {table} (dkey DECIMAL(15,0) PRIMARY KEY, v VARCHAR(20) NOT NULL)"
            ))
            .unwrap();
            c.query_drop(format!(
                "SET SESSION cte_max_recursion_depth = {}",
                rows + 10
            ))
            .unwrap();
            c.query_drop(format!(
                "INSERT INTO {table} (dkey, v) \
                 WITH RECURSIVE seq AS (SELECT 1 n UNION ALL SELECT n+1 FROM seq WHERE n < {rows}) \
                 SELECT n, CONCAT('v', n) FROM seq"
            ))
            .unwrap();
        }
        Eng::Ms => {
            mssql_exec(&format!(
                "CREATE TABLE {table} (dkey DECIMAL(15,0) PRIMARY KEY, v VARCHAR(20) NOT NULL)"
            ));
            mssql_exec(&format!(
                "INSERT INTO {table} (dkey, v) SELECT value, CONCAT('v', value) \
                 FROM GENERATE_SERIES(CAST(1 AS BIGINT), CAST({rows} AS BIGINT))"
            ));
            mssql_exec(&format!("UPDATE STATISTICS {table}"));
        }
        // Scale 2: Oracle's `NUMBER(15,0)` is an integer key the cursor reads.
        Eng::Or => {
            ora(&format!(
                "CREATE TABLE {table} (dkey NUMBER(15,2) PRIMARY KEY, v VARCHAR2(20) NOT NULL)"
            ));
            ora(&format!(
                "INSERT INTO {table} (dkey, v) SELECT LEVEL, 'v' || LEVEL \
                 FROM dual CONNECT BY LEVEL <= {rows}"
            ));
            ora_stats(&table);
        }
    }
    (table, guard)
}

/// #dogfood: `chunk_by_key` on a DECIMAL PK must BAIL at plan time (the cursor
/// can't read a decimal) — a clean refusal naming the type, NOT a partial write
/// then a mid-run "could not read the key value" failure.
fn run_keyset_decimal_key_bails(kind: SourceType) {
    let eng = Eng::of(kind);
    eng.require();
    let (table, _guard) = seed_decimal_pk(eng, 250);
    let rig = eng
        .rig(&table)
        .mode("chunked")
        .export_line(&format!("chunk_by_key: {}", eng.col("dkey")))
        .export_line("chunk_size: 100");
    let out = run_rivet_env(
        &["run", "--config", rig.config_path().to_str().unwrap()],
        &[("RUST_LOG", "warn")],
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success(),
        "a DECIMAL keyset key must BAIL, not run; stderr:\n{stderr}"
    );
    let cause = match eng {
        Eng::Or => {
            "Column 'DKEY' is a NUMBER with a scale or a FLOAT, which the cursor cannot advance past exactly"
        }
        Eng::Pg | Eng::My | Eng::Ms => "is a decimal, which the cursor cannot advance past exactly",
    };
    assert!(
        stderr.contains("not a usable keyset key") && stderr.contains(cause),
        "the bail must name the TYPE reason ({cause}), not just 'unique'; stderr:\n{stderr}"
    );
    assert_eq!(
        count_parquet_rows(&rig.out_dir()),
        0,
        "the refusal must be at PLAN time — zero rows written, no partial write"
    );
}

/// Seed a DENSE contiguous integer-PK table (`id` = 1..rows), the well-behaved
/// shape for range chunking / chunk_count.
fn seed_dense(eng: Eng, rows: i64) -> (String, StandCleanup) {
    seed_dense_wide(eng, rows, 0)
}

/// The dense fixture the `apply --pool --split` tests need.
///
/// 200 bytes a row, so the giant's export is dominated by BYTES WRITTEN rather
/// than by how fast the machine gets through 300k narrow ints. That is what
/// makes `pool::advise_split`'s R=3.0 threshold clear on a fast runner as well
/// as a slow laptop — see [`seed_dense_wide`] for the measurements that forced
/// it. The width is the only thing that changes: the id space, `dense_ids`, the
/// grow ranges and every caller stay exactly as they were.
fn seed_dense_wide_for_split(eng: Eng, rows: i64) -> (String, StandCleanup) {
    seed_dense_wide(eng, rows, SPLIT_PAD_BYTES)
}

/// One width for every split fixture. Named rather than repeated so widening it
/// again (if a future runner still lands under R=3.0) is one edit, and so a
/// reader can see the dense and gappy fixtures are deliberately the same shape.
/// 200 -> 600 (2026-10-02): the gate measured MSSQL at ratio 2.64-2.69 (sibling ~310 ms);
/// at 600 the three MSSQL split cells measured 5.04-11.74 over three runs (200: 3.03-5.97).
const SPLIT_PAD_BYTES: usize = 600;

/// `seed_dense` with a `pad` column of `pad_bytes` characters.
///
/// The split fixtures need it. `pool::advise_split` declines unless the giant
/// beats the next-longest by more than R=3.0 on PREDICTED SECONDS, and the
/// sibling — 100 rows — costs whatever a connect + plan + tiny write costs on
/// that machine, a FIXED floor that does not shrink with the fixture. Measured
/// on CI 2026-08-17: the giant did 300k narrow rows in 601 ms while the sibling
/// took 201-403 ms, so the ratio landed at 1.52-2.99 against a threshold of 3.0
/// and `--split` produced no units at all. Locally the same fixture reads 15x,
/// because the local giant takes 3.3 s — the ratio was measuring the machine.
///
/// Widening the ROW rather than adding rows is deliberate: export time is
/// dominated by bytes written, so this buys the giant seconds without touching
/// `dense_ids(300_000)`, the grow ranges, or anything else every caller passes,
/// and the seed stays one bulk INSERT.
fn seed_dense_wide(eng: Eng, rows: i64, pad_bytes: usize) -> (String, StandCleanup) {
    let table = eng.table_name("stand_dense");
    let guard = StandCleanup(eng, table.clone());
    let (pad_col, pad_val_pg, pad_val_my, pad_val_ms) = if pad_bytes == 0 {
        (String::new(), String::new(), String::new(), String::new())
    } else {
        (
            format!(
                // NULLable on purpose: `insert_dense_range` (the GROW step) inserts
                // (id, payload) only, and the width is needed just for the PRIMING
                // run, whose durations set the split ratio — the grow happens after.
                ", pad VARCHAR({pad_bytes})"
            ),
            format!(", repeat('x', {pad_bytes})"),
            format!(", REPEAT('x', {pad_bytes})"),
            format!(", REPLICATE('x', {pad_bytes})"),
        )
    };
    let cols = if pad_bytes == 0 { "" } else { ", pad" };
    match eng {
        Eng::Pg => {
            let mut c = pg_connect();
            c.batch_execute(&format!(
                "CREATE TABLE {table} (id BIGINT PRIMARY KEY, payload INT NOT NULL{pad_col});
                 INSERT INTO {table} (id, payload{cols}) SELECT g, g{pad_val_pg} FROM generate_series(1, {rows}) g;
                 ANALYZE {table};"
            ))
            .unwrap();
        }
        Eng::My => {
            let mut c = mysql_connect();
            c.query_drop(format!(
                "CREATE TABLE {table} (id BIGINT PRIMARY KEY, payload INT NOT NULL{pad_col})"
            ))
            .unwrap();
            c.query_drop(format!(
                "SET SESSION cte_max_recursion_depth = {}",
                rows + 10
            ))
            .unwrap();
            c.query_drop(format!(
                "INSERT INTO {table} (id, payload{cols}) \
                 WITH RECURSIVE seq AS (SELECT 1 n UNION ALL SELECT n+1 FROM seq WHERE n < {rows}) \
                 SELECT n, n{pad_val_my} FROM seq"
            ))
            .unwrap();
        }
        Eng::Ms => {
            mssql_exec(&format!(
                "CREATE TABLE {table} (id BIGINT PRIMARY KEY, payload INT NOT NULL{pad_col})"
            ));
            mssql_exec(&format!(
                "INSERT INTO {table} (id, payload{cols}) \
                 SELECT value, value{pad_val_ms} FROM GENERATE_SERIES(CAST(1 AS BIGINT), CAST({rows} AS BIGINT))"
            ));
            mssql_exec(&format!("UPDATE STATISTICS {table}"));
        }
        Eng::Or => {
            let pad_col = if pad_bytes == 0 {
                String::new()
            } else {
                format!(", pad VARCHAR2({pad_bytes})")
            };
            ora(&format!(
                "CREATE TABLE {table} (id NUMBER(18) PRIMARY KEY, payload NUMBER(9) NOT NULL{pad_col}) NOLOGGING"
            ));
            if pad_bytes == 0 {
                insert_dense_range(eng, &table, 1, rows);
            } else {
                insert_dense_range_padded(eng, &table, 1, rows, pad_bytes);
            }
            ora_stats(&table);
        }
    }
    (table, guard)
}

/// Seed a MySQL table with a `BIGINT UNSIGNED` PK (Arrow UInt64) — the field-bug
/// shape (0.21.2, prod affiliate DB). `rows` dense low ids PLUS three ids PAST
/// i64::MAX (up to u64::MAX), so a keyset cursor must page through ALL of them —
/// advancing across the signed/unsigned boundary — without loss or truncation.
/// MySQL-only: PostgreSQL has no unsigned integer type, SQL Server has no
/// unsigned BIGINT. Returns the table + cleanup guard; total rows = `rows + 3`.
fn seed_mysql_unsigned_key(rows: i64) -> (String, StandCleanup) {
    let table = unique_name("stand_unsigned");
    let guard = StandCleanup(Eng::My, table.clone());
    let mut c = mysql_connect();
    c.query_drop(format!(
        "CREATE TABLE {table} (id BIGINT UNSIGNED PRIMARY KEY, payload INT NOT NULL)"
    ))
    .unwrap();
    c.query_drop(format!(
        "SET SESSION cte_max_recursion_depth = {}",
        rows + 10
    ))
    .unwrap();
    c.query_drop(format!(
        "INSERT INTO {table} (id, payload) \
         WITH RECURSIVE seq AS (SELECT 1 n UNION ALL SELECT n+1 FROM seq WHERE n < {rows}) \
         SELECT n, n FROM seq"
    ))
    .unwrap();
    // Three ids PAST i64::MAX (9223372036854775807); u64::MAX = 18446744073709551615.
    // These break any path that reads the key as i64.
    c.query_drop(format!(
        "INSERT INTO {table} (id, payload) VALUES \
         (18446744073709551613, 100), (18446744073709551614, 101), (18446744073709551615, 102)"
    ))
    .unwrap();
    (table, guard)
}

/// `chunk_count: N` divides the key range into EXACTLY N windows → N part files
/// on a dense key. Assert the run succeeds and emits exactly N parquet parts.
fn run_chunk_count(kind: SourceType) {
    let eng = Eng::of(kind);
    let n = 4;
    eng.require_with::<DuckDb>();
    const ROWS: i64 = 4000;
    let (table, _guard) = seed_dense(eng, ROWS);
    let rig = eng
        .rig(&table)
        .duckdb_oracle()
        .mode("chunked")
        .export_line(&format!("chunk_column: {}", eng.col("id")))
        .export_line(&format!("chunk_count: {n}"));
    let cfg = rig.config_path();
    let out = run_rivet_env(
        &["run", "--config", cfg.to_str().unwrap()],
        &[("RUST_LOG", "warn")],
    );
    assert!(
        out.status.success(),
        "chunk_count run must succeed; stderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let files = files_with_extension(&rig.out_dir(), "parquet");
    assert_eq!(
        files.len(),
        n,
        "chunk_count: {n} must emit exactly {n} part files on a dense key; got {}: {files:?}",
        files.len()
    );
    // The file COUNT is the shape; the ROWS are the point. `chunk_count` divides
    // the key range into N windows, so the failure this knob can produce is a
    // divisor that drops or double-covers a boundary — and that leaves the part
    // count untouched. Until 2026-08-17 nothing anywhere in the tree read a row
    // from a `chunk_count` export, on any engine (audit).
    //
    // DuckDB, not `count_parquet_rows`: the arrow helper decodes with the same
    // crate rivet encodes with, so a fault in that shared path cancels out.
    // Distinct-on-`id` is what separates the two failures — a lost window and a
    // double-covered one can both leave the row total looking plausible.
    rig.assert_complete("id", ROWS, "chunk_count over a dense key");
}

/// Create the empty `(id BIGINT PK, d DATE NOT NULL)` table the `chunk_by_days` cells key on.
fn create_dated(eng: Eng) -> (String, StandCleanup) {
    let table = eng.table_name("stand_dated");
    let guard = StandCleanup(eng, table.clone());
    let id = match eng {
        Eng::Or => "NUMBER(18)",
        Eng::Pg | Eng::My | Eng::Ms => "BIGINT",
    };
    run_on(
        eng,
        &format!("CREATE TABLE {table} (id {id} PRIMARY KEY, d DATE NOT NULL)"),
    );
    (table, guard)
}

/// Seed a table keyed by a DATE column `d` spanning `days` distinct days
/// (id BIGINT PK, d DATE NOT NULL), for `chunk_by_days` date-window chunking.
fn seed_dated(eng: Eng, rows: i64, days: i64) -> (String, StandCleanup) {
    let (table, guard) = create_dated(eng);
    let d = |i: &str| match eng {
        Eng::Pg => format!("DATE '2023-01-01' + (({i} % {days}) || ' days')::interval"),
        Eng::My => format!("DATE_ADD('2023-01-01', INTERVAL ({i} % {days}) DAY)"),
        Eng::Ms => format!("DATEADD(day, {i} % {days}, CAST('2023-01-01' AS DATE))"),
        Eng::Or => format!("DATE '2023-01-01' + MOD({i}, {days})"),
    };
    match eng {
        Eng::Pg => {
            let mut c = pg_connect();
            c.batch_execute(&format!(
                "INSERT INTO {table} (id, d) SELECT g, {} FROM generate_series(1, {rows}) g;
                 ANALYZE {table};",
                d("g")
            ))
            .unwrap();
        }
        Eng::My => {
            let mut c = mysql_connect();
            c.query_drop(format!(
                "SET SESSION cte_max_recursion_depth = {}",
                rows + 10
            ))
            .unwrap();
            c.query_drop(format!(
                "INSERT INTO {table} (id, d) \
                 WITH RECURSIVE seq AS (SELECT 1 n UNION ALL SELECT n+1 FROM seq WHERE n < {rows}) \
                 SELECT n, {} FROM seq",
                d("n")
            ))
            .unwrap();
        }
        Eng::Ms => {
            mssql_exec(&format!(
                "INSERT INTO {table} (id, d) \
                 SELECT value, {} FROM GENERATE_SERIES(CAST(1 AS BIGINT), CAST({rows} AS BIGINT))",
                d("value")
            ));
            mssql_exec(&format!("UPDATE STATISTICS {table}"));
        }
        Eng::Or => {
            ora(&format!(
                "INSERT INTO {table} (id, d) SELECT LEVEL, {} FROM dual CONNECT BY LEVEL <= {rows}",
                d("LEVEL")
            ));
            ora_stats(&table);
        }
    }
    (table, guard)
}

/// `chunk_by_days: 7` on a 35-day span → 5 weekly windows → 5 part files. Assert
/// the run succeeds and emits exactly 5 parts on every engine. Fix cell of #2273.
fn run_chunk_by_days(kind: SourceType) {
    let eng = Eng::of(kind);
    eng.require_with::<DuckDb>();
    const ROWS: i64 = 350;
    let (table, _guard) = seed_dated(eng, ROWS, 35);
    let rig = eng
        .rig(&table)
        .duckdb_oracle()
        .mode("chunked")
        .export_line(&format!("chunk_column: {}", eng.col("d")))
        .export_line("chunk_by_days: 7");
    let cfg = rig.config_path();
    let out = run_rivet_env(
        &["run", "--config", cfg.to_str().unwrap()],
        &[("RUST_LOG", "warn")],
    );
    assert!(
        out.status.success(),
        "chunk_by_days run must succeed; stderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let files = files_with_extension(&rig.out_dir(), "parquet");
    assert_eq!(
        files.len(),
        5,
        "chunk_by_days: 7 over a 35-day span must emit 5 weekly parts; got {}: {files:?}",
        files.len()
    );
    // Five files is the shape; the rows are the point. Date windows are the
    // likeliest place in the tree for an off-by-one — an inclusive/exclusive
    // slip at a week boundary loses a day's rows or emits them twice, and both
    // leave FIVE parts sitting there looking correct. Until 2026-08-17 no test
    // on any engine read a row out of a `chunk_by_days` export (audit).
    //
    // Distinct-on-`id` separates the two: a dropped boundary day shows up in the
    // row total, a double-covered one only in the distinct count.
    rig.assert_complete("id", ROWS, "chunk_by_days over a 35-day span");
    date_windows_reach_both_ends(kind);
}

/// The ends of this engine's date types, and an edge of its zoned types and of a text that holds days, as `(type, the end, a day about three days inside)`, each a literal the engine reads.
fn date_ends(eng: Eng) -> Vec<(&'static str, String, String)> {
    let plain = |(ty, end, inside): (&'static str, &str, &str)| {
        (ty, format!("'{end}'"), format!("'{inside}'"))
    };
    match eng {
        Eng::Pg => [
            ("DATE", "4713-01-01 BC", "4713-01-04 BC"),
            ("DATE", "9999-12-31", "9999-12-28"),
            ("DATE", "10000-01-01", "10000-01-04"),
            ("TIMESTAMP", "0044-03-15 01:02:03.5 BC", "0044-03-18 BC"),
            (
                "TIMESTAMPTZ",
                "2024-03-10 00:30:00+05",
                "2024-03-13 12:00:00+00",
            ),
            (
                "TIMESTAMPTZ",
                "2024-03-10 23:30:00-05",
                "2024-03-07 12:00:00+00",
            ),
            ("TEXT", "2024-03-10 23:30:00", "2024-03-07"),
        ]
        .map(plain)
        .to_vec(),
        Eng::My => [
            ("DATE", "0000-02-27", "0000-03-02"),
            ("DATETIME", "0000-12-31 23:59:59", "0001-01-03"),
            ("DATE", "1000-01-01", "1000-01-04"),
            ("DATE", "9999-12-31", "9999-12-28"),
            ("DATETIME", "9999-12-31 23:59:59", "9999-12-28"),
            ("TIMESTAMP", "2038-01-19 03:14:07", "2038-01-16"),
            ("VARCHAR(30)", "2024-03-10 23:30:00", "2024-03-07"),
        ]
        .map(plain)
        .to_vec(),
        Eng::Ms => [
            ("DATE", "0001-01-01", "0001-01-04"),
            ("DATE", "9999-12-31", "9999-12-28"),
            ("DATETIME", "9999-12-31T23:59:59", "9999-12-28T00:00:00"),
            ("SMALLDATETIME", "2079-06-06", "2079-06-03"),
            (
                "DATETIMEOFFSET(6)",
                "2024-03-10T00:30:00+05:00",
                "2024-03-13T12:00:00+00:00",
            ),
            (
                "DATETIMEOFFSET(6)",
                "2024-03-10T23:30:00-05:00",
                "2024-03-07T12:00:00+00:00",
            ),
            ("VARCHAR(30)", "2024-03-10", "2024-03-07"),
            ("NVARCHAR(30)", "2024-03-10 23:30:00", "2024-03-07"),
        ]
        .map(plain)
        .to_vec(),
        Eng::Or => [
            ("DATE", "DATE '-4712-01-01'", "DATE '-4712-01-04'"),
            ("DATE", "DATE '-0044-03-15'", "DATE '-0044-03-18'"),
            ("DATE", "DATE '-0001-02-27'", "DATE '-0001-03-02'"),
            ("DATE", "DATE '9999-12-31'", "DATE '9999-12-28'"),
            (
                "TIMESTAMP WITH TIME ZONE",
                "TIMESTAMP '2024-03-10 00:30:00 +05:00'",
                "TIMESTAMP '2024-03-13 12:00:00 +00:00'",
            ),
            (
                "TIMESTAMP WITH TIME ZONE",
                "TIMESTAMP '2024-03-10 23:30:00 -05:00'",
                "TIMESTAMP '2024-03-07 12:00:00 +00:00'",
            ),
            ("VARCHAR2(30)", "'2024-03-10 23:30:00'", "'2024-03-07'"),
        ]
        .map(|(ty, end, inside)| (ty, end.to_string(), inside.to_string()))
        .to_vec(),
    }
}

/// `chunk_by_days` and `partition_by` deliver a row at each end of the engine's date types once.
fn date_windows_reach_both_ends(kind: SourceType) {
    let eng = Eng::of(kind);
    let mut wrong = Vec::new();
    for (ty, end, inside) in date_ends(eng) {
        let table = eng.table_name("stand_date_ends");
        let _guard = StandCleanup(eng, table.clone());
        let d = eng.col("d");
        run_on(
            eng,
            &format!("CREATE TABLE {table} (id INT PRIMARY KEY, d {ty} NOT NULL)"),
        );
        sql(kind).insert_rows(&table, "id, d", 1..=2, |id| {
            format!("({id}, {})", if id == 1 { &end } else { &inside })
        });
        for lines in [
            vec![format!("chunk_column: {d}"), "chunk_by_days: 2".to_string()],
            vec![
                format!("partition_by: {d}"),
                "partition_granularity: day".to_string(),
            ],
            vec![
                format!("partition_by: {d}"),
                "partition_granularity: year".to_string(),
            ],
        ] {
            let root = tempfile::tempdir().unwrap();
            let chunked = lines[0].starts_with("chunk_column");
            let (mode, path) = match chunked {
                true => ("chunked", root.path().join("out")),
                false => ("full", root.path().join("{partition}")),
            };
            let rig = lines.iter().fold(eng.rig(&table).mode(mode), |rig, line| {
                rig.export_line(line)
            });
            let rig = rig.dest_path(path);
            let ran = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| rig.run()));
            let mut ids: Vec<i64> = files_under(root.path())
                .iter()
                .filter(|f| f.extension().is_some_and(|e| e == "parquet"))
                .flat_map(|f| parquet_ids(f))
                .collect();
            ids.sort_unstable();
            if !ran.is_ok_and(|out| out.status.success()) || ids != [1, 2] {
                wrong.push(format!("{ty} {end} by {lines:?}: delivered ids {ids:?}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} cases:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// Run one statement on the stand's server of `eng`.
fn run_on(eng: Eng, sql: &str) {
    match eng {
        Eng::Pg => pg_connect().batch_execute(sql).unwrap(),
        Eng::My => mysql_connect().query_drop(sql).unwrap(),
        Eng::Ms => mssql_exec(sql),
        Eng::Or => ora(sql),
    }
}

/// The rows of `table`, counted by the source itself.
fn source_rows(eng: Eng, table: &str) -> i64 {
    let from = eng.qualified(table);
    match eng {
        Eng::Pg => pg_connect()
            .query_one(&format!("SELECT COUNT(*) FROM {from}"), &[])
            .unwrap()
            .get(0),
        Eng::My => mysql_connect()
            .query_first(format!("SELECT COUNT(*) FROM {from}"))
            .unwrap()
            .unwrap(),
        Eng::Ms => mssql_query_strings(&format!(
            "SELECT CONVERT(varchar(32), COUNT(*)) FROM {from}"
        ))[0]
            .parse()
            .unwrap(),
        #[cfg(feature = "oracle")]
        Eng::Or => ora_text_rows(&format!("SELECT TO_CHAR(COUNT(*)) FROM {from}"))[0][0]
            .as_deref()
            .unwrap()
            .parse()
            .unwrap(),
        #[cfg(not(feature = "oracle"))]
        Eng::Or => unreachable!("Eng::Or cells are compiled only with the `oracle` feature"),
    }
}

/// What a chunked run over an empty table left behind, digits masked where a run id or a time goes.
#[derive(Debug, PartialEq)]
struct EmptyRun {
    exit: Option<i32>,
    files: Vec<String>,
    manifest_rows: i64,
    journal: Vec<String>,
    recorded: String,
}

/// Run `lines` over the empty `table` (the rig oracle grades source against destination) and read what the run left: exit, destination files, manifest rows, the metrics journal and `state files`.
fn empty_run_delivery(eng: Eng, table: &str, lines: &[&str]) -> EmptyRun {
    let rig = lines
        .iter()
        .fold(eng.rig(table).mode("chunked"), |r, l| r.export_line(l));
    let out = rig.run_args_env(&[], &[("RUST_LOG", "warn")]);
    assert!(
        out.status.success(),
        "an empty table chunked by {lines:?} exports zero rows with exit 0; got {:?}, stderr:\n{}",
        out.status.code(),
        String::from_utf8_lossy(&out.stderr)
    );
    let mut files: Vec<String> = files_under(&rig.out_dir())
        .iter()
        .map(|p| mask_digit_runs(&p.strip_prefix(rig.out_dir()).unwrap().to_string_lossy()))
        .collect();
    files.sort();
    let metrics =
        String::from_utf8_lossy(&rig.cli(&["metrics", "--last", "1"]).stdout).into_owned();
    let journal: Vec<String> = metrics
        .lines()
        .filter(|l| l.starts_with(rig.export_name()))
        .map(|l| {
            let cols: Vec<&str> = l.split_whitespace().collect();
            format!("status={} rows={} files={}", cols[1], cols[2], cols[5])
        })
        .collect();
    let recorded = String::from_utf8_lossy(&rig.cli(&["state", "files"]).stdout)
        .trim()
        .to_string();
    EmptyRun {
        exit: out.status.code(),
        files,
        manifest_rows: manifest_rows(&rig.out_dir()),
        journal,
        recorded,
    }
}

/// An empty table under `chunk_by_days` exports zero rows with exit 0 and delivers what an empty integer-range run delivers.
fn run_empty_table_under_chunk_by_days(kind: SourceType) {
    let eng = Eng::of(kind);
    eng.require();
    let (table, _guard) = create_dated(eng);
    assert_eq!(source_rows(eng, &table), 0, "fixture: the table is empty");
    let by_range = empty_run_delivery(
        eng,
        &table,
        &[
            &format!("chunk_column: {}", eng.col("id")),
            "chunk_size: 100",
        ],
    );
    let by_days = empty_run_delivery(
        eng,
        &table,
        &[
            &format!("chunk_column: {}", eng.col("d")),
            "chunk_by_days: 7",
        ],
    );
    assert_eq!(
        (
            by_range.manifest_rows,
            by_range.files.contains(&"_SUCCESS".to_string()),
            by_range.journal.clone()
        ),
        (0, true, vec!["status=success rows=0 files=0".to_string()]),
        "the empty range-chunked run this cell compares with marks a whole, empty dataset: {by_range:?}"
    );
    assert_eq!(
        by_days, by_range,
        "an empty table under chunk_by_days delivers what the same empty table range-chunked on its id delivers"
    );
}

/// The stand body: seed sparse, run a range plan (`chunk_column: id`,
/// `chunk_size` small enough to blow the span into many windows), assert the
/// engine's expected outcome. PG/MSSQL PROVE sparseness from a scan-free estimate
/// → bail; MySQL cannot (no trustworthy estimate) → warn but run.
fn run_sparse_guard(kind: SourceType) {
    let eng = Eng::of(kind);
    eng.require();
    // 5000 rows, step 240 → span ≈ 1.2M; chunk_size 1000 → ~1200 windows vs 5
    // dense (ratio ~240). Above the 1000-window no-estimate warn floor AND the
    // 4x proven-bail ratio, and rows (5000) > chunk_size (1000) so no escape.
    let (table, _guard) = seed_sparse(eng, 5000, 240);

    let rig = eng
        .rig(&table)
        .mode("chunked")
        .export_line(&format!("chunk_column: {}", eng.col("id")))
        .export_line("chunk_size: 1000");
    let cfg = rig.config_path();
    let out = run_rivet_env(
        &["run", "--config", cfg.to_str().unwrap()],
        &[("RUST_LOG", "warn")],
    );
    let stderr = String::from_utf8_lossy(&out.stderr);

    match eng {
        // Proven sparse (scan-free estimate) → refuse.
        Eng::Pg | Eng::Ms | Eng::Or => {
            assert!(
                !out.status.success(),
                "sparse range must BAIL on this engine; stderr:\n{stderr}"
            );
            assert!(
                stderr.contains("refusing to run a sparse range plan"),
                "bail must be the sparse-guard refusal; stderr:\n{stderr}"
            );
        }
        // Unprovable (no trustworthy estimate) → warn, but run.
        Eng::My => {
            assert!(
                out.status.success(),
                "MySQL sparse range must WARN (not bail) and complete; stderr:\n{stderr}"
            );
            assert!(
                stderr.contains("chunk windows on a range key"),
                "MySQL must emit the sparse WARN; stderr:\n{stderr}"
            );
        }
    }
}

/// NULL-keyed range bail: range-chunking a nullable key with actual NULLs must
/// refuse on every engine — the NULL rows would be silently excluded by BETWEEN.
fn run_null_keyed_bail(kind: SourceType) {
    let eng = Eng::of(kind);
    eng.require();
    let (table, _guard) = seed_nullable_key(eng, 200);
    let rig = eng
        .rig(&table)
        .mode("chunked")
        .export_line(&format!("chunk_column: {}", eng.col("k")))
        .export_line("chunk_size: 50");
    let cfg = rig.config_path();
    let out = run_rivet_env(
        &["run", "--config", cfg.to_str().unwrap()],
        &[("RUST_LOG", "warn")],
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success(),
        "a NULL-keyed range plan must BAIL (BETWEEN drops NULL rows); stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("found NULL in chunk_column"),
        "bail must be the NULL-keyed refusal; stderr:\n{stderr}"
    );
}

/// #103 (variant 1): a non-integer (text/varchar) explicit `chunk_column` under
/// range chunking must be REFUSED on every SQL engine — range slicing derives
/// integer min/max and `BETWEEN`, silently dropping values between windows.
/// `chunk_count` puts the config in `explicit_chunk_shape` so the small-table
/// escape is bypassed and the integer-family guard is what fires. This proves
/// each engine's `int_columns` introspection query classifies the real column
/// correctly (PG `pg_type`, MySQL `DATA_TYPE`, MSSQL `sys.types` STRING_AGG) —
/// the offline unit test runs on a mock introspection, this on the live catalog.
fn run_non_integer_chunk_column_bail(kind: SourceType) {
    let eng = Eng::of(kind);
    eng.require();
    let (table, _guard) = seed_text_keyed(eng, 100);
    let rig = eng
        .rig(&table)
        .mode("chunked")
        .export_line(&format!("chunk_column: {}", eng.col("k")))
        .export_line("chunk_count: 4");
    let cfg = rig.config_path();
    let out = run_rivet_env(
        &["run", "--config", cfg.to_str().unwrap()],
        &[("RUST_LOG", "warn")],
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success(),
        "a non-integer chunk_column under range chunking must BAIL; stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("not an integer-family column"),
        "bail must be the #103 integer-family refusal; stderr:\n{stderr}"
    );
}

/// A bare `table:` the login finds through its search_path is probed where it is read: every row on the explicit `chunk_column:`, no can't-verify warning.
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_chunked_nondefault_schema_is_probed_and_exports_all_postgres() {
    let pg = needs::<Postgres>();
    let pg_url = pg.url();
    let held = ScratchSchema::new("nd_schema");
    let schema = &held.name;
    let mut c = pg_connect();
    c.batch_execute(&format!(
        "CREATE TABLE {schema}.t (id BIGINT PRIMARY KEY, v text); \
         INSERT INTO {schema}.t SELECT g, 'r'||g FROM generate_series(1, 40) g;"
    ))
    .unwrap();
    let url = format!("{pg_url}?options=-c%20search_path%3D{schema},public");
    let rig = Rig::pg_batch("t")
        .source_url(&url)
        .mode("chunked")
        .export_line("chunk_column: id")
        .export_line("chunk_size: 10");
    let cfg = rig.config_path();
    let out = run_rivet_env(
        &["run", "--config", cfg.to_str().unwrap()],
        &[("RUST_LOG", "warn")],
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    assert!(
        !stderr.contains("introspection probe failed"),
        "the probe must find the table the read finds; stderr:\n{stderr}"
    );
    assert_eq!(count_parquet_rows(&rig.out_dir()), 40, "{stderr}");
}

/// PostgreSQL was the one engine with no `chunk_count` EXPORT at all. The
/// chunking matrix pointed its `chunk_count_n x postgres` cell at
/// `roast_small_table_escape_respects_explicit_chunk_count`, which runs `rivet
/// plan` and asserts the resolved strategy — planning, not data. So the knob's
/// row-level behaviour was unproven on PG in both directions: no export ran, and
/// the cell read `test` (audit 2026-08-17).
/// FIELD BUG (0.21.2, prod affiliate DB): keyset over a `BIGINT UNSIGNED` key
/// bailed "keyset could not read the 'id' value … unsupported type" on the first
/// MULTI-PAGE table — extract_last_cursor_value (the cursor read-back) had no
/// UInt arm, so an unsigned id (Arrow UInt64) couldn't advance the cursor. ~37
/// exports failed. The strategy harness never seeded an unsigned key (every
/// fixture was signed BIGINT), and the type harness never ran a strategy — the
/// bug fell in the seam. This closes it end-to-end: a multi-page keyset over an
/// unsigned key with three ids PAST i64::MAX must export EVERY row (none lost, no
/// dup, no truncation), where the pre-fix run bailed on page 1. MySQL-only
/// (unsigned integers don't exist on PG/MSSQL).
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_keyset_unsigned_key_completeness_mysql() {
    let _mysql = needs::<Mysql>();
    let dense = 20i64;
    let (table, _guard) = seed_mysql_unsigned_key(dense);
    let expected = usize::try_from(dense + 3).unwrap(); // dense low ids + 3 past i64::MAX
    let rig = Rig::mysql_batch(&table)
        .mode("chunked")
        .export_line("chunk_by_key: id")
        .export_line("chunk_size: 5"); // < dense → multi-page → forces the cursor advance
    let cfg = rig.config_path();
    let out = run_rivet_env(
        &["run", "--config", cfg.to_str().unwrap()],
        &[("RUST_LOG", "warn")],
    );
    assert!(
        out.status.success(),
        "keyset over a BIGINT UNSIGNED key must succeed (pre-fix it bailed 'could not \
         read the id value … unsupported type'); stderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    // Completeness: every seeded row present exactly once. A dropped page (the
    // cursor failing to advance) reads < expected; a re-read page reads > expected.
    assert_eq!(
        count_parquet_rows(&rig.out_dir()),
        expected,
        "keyset over an unsigned key must export EVERY row, incl. the three ids past i64::MAX"
    );
}

/// #21 bughunt (garbage profile — a WIDE table): the MSSQL introspection probes
/// STRING_AGG the column names, whose result caps at 8000 bytes and raises Msg 9829
/// once the table is wide enough — so EVERY chunked/keyset plan on that table failed
/// to build. A 160-int-column table (30-char names) crosses the cap. With the
/// CONVERT(nvarchar(max), ..) fix the probe returns nvarchar(max) (no cap), so the
/// plan builds and the export completes. RED against the un-CONVERTed query.
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_wide_table_introspection_mssql() {
    let _mssql = needs::<Mssql>();
    let table = unique_name("stand_wide");
    let guard = StandCleanup(Eng::Ms, table.clone());
    // 160 int columns of 30-char names — the STRING_AGG of the names exceeds 8000
    // bytes, the exact shape that raised Msg 9829 before the CONVERT fix.
    let cols: Vec<String> = (0..160)
        .map(|i| format!("col_{i:030} int NOT NULL DEFAULT 0"))
        .collect();
    mssql_exec(&format!(
        "CREATE TABLE {table} (id BIGINT PRIMARY KEY, {})",
        cols.join(", ")
    ));
    mssql_exec(&format!(
        "INSERT INTO {table} (id) VALUES (1),(2),(3),(4),(5)"
    ));
    let rig = Rig::mssql_batch(&format!("dbo.{table}"))
        .mode("chunked")
        .export_line("chunk_column: id")
        .export_line("chunk_size: 2");
    let out = run_rivet_env(
        &["run", "--config", rig.config_path().to_str().unwrap()],
        &[("RUST_LOG", "warn")],
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    drop(guard); // drop the table before asserting so a failure never leaks it
    assert!(
        out.status.success(),
        "a 160-column table must not fail the STRING_AGG introspection probe (#21, Msg 9829); \
         stderr:\n{stderr}"
    );
    assert!(
        !stderr.contains("code: 9829"),
        "STRING_AGG must not hit the 8000-byte cap: {stderr}"
    );
    assert_eq!(
        count_parquet_rows(&rig.out_dir()),
        5,
        "all 5 rows must export once the plan builds"
    );
}

// ── cross-config scenarios (docs/cross-config-matrix.yaml) ──────────────────

/// THE GUARD: every type the fixture carries must survive every mechanism that
/// CONSUMES a cell value — in one export, so adding a column to the matrix
/// exercises all of them at once and none can be forgotten.
///
/// Three consumers exist and each renders a value independently:
///
///   `enrich::row_hash_array`      the `_rivet_row_hash` meta column
///   `ExportSink::track_checksum`  the per-column value checksum `validate` re-reads
///   `quality::QualityTracker::track`  the `unique_columns` gate (via `enrich::CanonColumn`)
///
/// Every defect this guard exists for had the same shape: a type the product
/// PRODUCES met a consumer nobody had run it through, and the consumer degraded
/// to a value instead of refusing.
///
///   2026-03-28  `_rivet_row_hash` shipped hashing arrays by their rendered text,
///               so `["a, b"]` and `["a","b"]` collided. Arrays landed six weeks
///               later and nobody asked whether the hash could canonicalise one.
///   2026-08-05  a timestamp with a NAMED timezone — 278 of 1184 columns in a real
///               production database — could not be rendered at all. `row_hash`
///               swallowed it (empty cell in the hash) until 0.24.0 and then
///               refused, costing 63 of 65 exports. The type matrix had carried
///               `created_at_ts TIMESTAMP(6)` the whole time; the row_hash test
///               ran over a two-INTEGER table instead.
///
/// So the guard is not "does the fixture contain the type" — it did — but "does
/// the type reach every consumer". Executable rather than declarative on
/// purpose: a ledger of type × mechanism would need updating by the same person
/// who forgot the mechanism.
fn run_type_matrix_through_every_value_consumer(eng: Eng) {
    eng.require_with::<DuckDb>();
    let table = "rivet_type_matrix".to_string();
    let rig = eng
        .rig(&table)
        .duckdb_oracle()
        .mode("full")
        // consumer 1: the row hash, over EVERY column (no declared subset)
        .export_line("meta_columns:")
        .export_line("  row_hash: true")
        // consumer 3: the uniqueness gate, over the primary key
        .export_line("quality:")
        .export_line(&format!("  unique_columns: [{}]", eng.tz_column()))
        .export_line("  unique_max_entries: 100000");
    let cfg = rig.config_path();

    // consumer 2: `--validate` re-reads the parts and re-checks the per-column
    // value checksums the sink recorded while writing.
    let out = run_rivet_env(
        &["run", "--config", cfg.to_str().unwrap(), "--validate"],
        &[("RUST_LOG", "warn")],
    );
    assert!(
        out.status.success(),
        "the type matrix must survive row_hash + value checksum + quality in ONE export. \
         A failure here means a type the product can PRODUCE reached a consumer that \
         cannot handle it.\nstderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Not just "exit 0": the hash must actually DISTINGUISH the rows. A consumer
    // that silently drops a cell still exits 0 — that is precisely how this class
    // hides — so read the output back with a decoder rivet does not share.
    let dir = rig.duckdb_dir();
    let rows = duckdb_parquet_rows(dir);
    assert!(
        rows > 1,
        "the matrix must have >1 row to distinguish anything"
    );
    let distinct = duckdb_parquet_distinct(dir, "_rivet_row_hash");
    assert_eq!(
        distinct, rows,
        "{rows} matrix rows hashed to {distinct} distinct values — a collision over \
         distinct rows means a consumer swallowed the cells that differ"
    );
}

#[test]
#[ignore = "live: requires docker compose up -d postgres with the golden seed"]
fn stand_type_matrix_every_consumer_postgres() {
    run_type_matrix_through_every_value_consumer(Eng::Pg);
}

#[test]
#[ignore = "live: requires docker compose up -d mysql with the golden seed"]
fn stand_type_matrix_every_consumer_mysql() {
    run_type_matrix_through_every_value_consumer(Eng::My);
}

#[test]
#[ignore = "live: requires docker compose up -d mssql with the golden seed"]
fn stand_type_matrix_every_consumer_mssql() {
    run_type_matrix_through_every_value_consumer(Eng::Ms);
}

/// The azure twin of `an_s3_destination_holds_every_row` — the destination matrix's last `gap:`.
///
/// The `CloudDestination` path is shared with S3/GCS and proven there, so what
/// this adds is the AZURE-specific leg: the account/key/endpoint config shape,
/// the blob naming, and a read-back over the store's own list+get. The cell asked
/// for CONTENT rather than object presence, so it sums the downloaded parquet's
/// rows through the shared `azure_parquet_total_rows` — the same reader
/// `live_azure_multipart.rs` uses, not a second definition of delivered.
fn run_dest_azure(eng: Eng) {
    let _azurite = eng.require_with::<Azurite>();
    let (table, _guard) = seed_dense(eng, 100);
    let container = unique_name("stand-az").to_lowercase().replace('_', "-");
    ensure_azure_container(&container);
    let prefix = unique_name("stand_az");
    let rig = eng
        .rig(&table)
        .export_named("ca")
        .mode("full")
        .dest_azure(&container, &prefix);
    let out = rig.run_args_env(
        &[],
        &[
            ("RIVET_TEST_AZURITE_KEY", AZURITE_KEY),
            ("RUST_LOG", "warn"),
        ],
    );
    assert!(
        out.status.success(),
        "azure run failed; stderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let blobs = azure_blob_names(&container, &prefix);
    assert!(
        blobs.iter().any(|b| b.ends_with(".parquet")),
        "azurite must hold >=1 parquet under {prefix}; got: {blobs:?}"
    );
    assert_eq!(
        azure_parquet_total_rows(&container, &prefix),
        100,
        "all rows: the downloaded azure blobs must hold every seeded row (presence is not content)"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_dest_azure_mysql() {
    run_dest_azure(Eng::My);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_dest_azure_postgres() {
    run_dest_azure(Eng::Pg);
}

// ─── range bounds that cannot be read must not become an empty export ────────

/// A range-chunked export whose min/max the planner cannot read as `i64` must not report success having written nothing.
// AUDIT-RED chunk-bounds-collapse: unreadable min/max → `unwrap_or(0)` → one `BETWEEN 0 AND 0` window → 0 of N rows exported, status success, exit 0. Asserts CORRECT behavior; expected to FAIL until fixed.
fn run_unreadable_range_bounds_must_not_export_nothing(eng: Eng) {
    eng.require_with::<DuckDb>();
    const ROWS: i64 = 100;
    let (table, _guard) = seed_decimal_pk(eng, ROWS);

    // `query:` rather than `table:` on purpose: with `table:` the planner
    // introspects the column type and refuses at plan time, which is the
    // behaviour we WANT. The curated-query form is what `rivet init` emits for
    // every non-keyset chunked export, and it is the shape that reaches the
    // runner unchecked.
    let rig = eng
        .rig(&table)
        .mode("chunked")
        .query(&format!("SELECT dkey, v FROM {table}"))
        .export_line("chunk_column: dkey")
        .export_line("chunk_size: 10");
    let cfg = rig.config_path();
    let out = run_rivet_env(
        &["run", "--config", cfg.to_str().unwrap()],
        &[("RUST_LOG", "warn")],
    );

    // Either outcome is acceptable — refuse loudly, or export the rows. What
    // must never happen is the third: exit 0 having written nothing.
    if !out.status.success() {
        return; // refused: correct
    }
    // DuckDB, not the parquet crate rivet wrote with: a symmetric read/write
    // fault cannot be seen by the reader that shares the writer's code.
    let got = i64::try_from(duckdb_total_parquet_rows(&rig.out_dir())).unwrap();
    assert_eq!(
        got,
        ROWS,
        "range-chunked export of {ROWS} rows on a {} DECIMAL key reported SUCCESS but wrote \
         {} row(s). The bounds could not be parsed as i64, so both collapsed to 0 and the plan \
         became the single window `BETWEEN 0 AND 0`. A run that exits 0 having exported nothing \
         is the worst of the three possible outcomes: refusing would be safe, exporting would be \
         correct, and this is neither.\nstderr:\n{}",
        match eng {
            Eng::Pg => "PostgreSQL numeric",
            Eng::My => "MySQL decimal",
            Eng::Ms => "SQL Server decimal",
            Eng::Or => "Oracle number",
        },
        got,
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
#[ignore = "live: requires docker compose up -d postgres"]
fn stand_unreadable_range_bounds_must_not_export_nothing_postgres() {
    run_unreadable_range_bounds_must_not_export_nothing(Eng::Pg);
}

#[test]
#[ignore = "live: requires docker compose up -d mysql"]
fn stand_unreadable_range_bounds_must_not_export_nothing_mysql() {
    run_unreadable_range_bounds_must_not_export_nothing(Eng::My);
}

#[test]
#[ignore = "live: requires docker compose up -d mssql"]
fn stand_unreadable_range_bounds_must_not_export_nothing_mssql() {
    run_unreadable_range_bounds_must_not_export_nothing(Eng::Ms);
}

// ─── a PARTIAL unique index is not a unique key ──────────────────────────────

/// Seed the soft-delete shape: a column carrying duplicates, plus a unique index
/// that only covers the live rows.
///
/// `dups` rows share one key value and are all soft-deleted, so the partial index
/// permits them; `live` rows have distinct keys and `deleted_at IS NULL`. On
/// MySQL — which cannot express a partial index at all — the closest honest
/// equivalent is a plain NON-unique index, which is the control this matrix
/// needs: the probe must refuse that key.
fn seed_partial_unique(eng: Eng, dups: i64, live: i64) -> (String, StandCleanup) {
    let table = eng.table_name("stand_partuk");
    let guard = StandCleanup(eng, table.clone());
    match eng {
        Eng::Pg => {
            let mut c = pg_connect();
            c.batch_execute(&format!(
                "CREATE TABLE {table} (k TEXT NOT NULL, deleted_at TIMESTAMPTZ, v TEXT NOT NULL);
                 INSERT INTO {table} SELECT 'dup', now(), 'd'||g FROM generate_series(1,{dups}) g;
                 INSERT INTO {table} SELECT 'u'||lpad(g::text,4,'0'), NULL, 'l'||g
                   FROM generate_series(1,{live}) g;
                 CREATE UNIQUE INDEX {table}_live ON {table} (k) WHERE deleted_at IS NULL;
                 ANALYZE {table};"
            ))
            .unwrap();
        }
        Eng::My => {
            let mut c = mysql_connect();
            c.query_drop(format!(
                "CREATE TABLE {table} (k VARCHAR(64) NOT NULL, deleted_at DATETIME NULL, \
                 v VARCHAR(32) NOT NULL, KEY {table}_k (k))"
            ))
            .unwrap();
            c.query_drop(format!(
                "SET SESSION cte_max_recursion_depth = {}",
                dups + live + 10
            ))
            .unwrap();
            c.query_drop(format!(
                "INSERT INTO {table} (k, deleted_at, v) \
                 WITH RECURSIVE s AS (SELECT 1 n UNION ALL SELECT n+1 FROM s WHERE n < {dups}) \
                 SELECT 'dup', NOW(), CONCAT('d', n) FROM s"
            ))
            .unwrap();
            c.query_drop(format!(
                "INSERT INTO {table} (k, deleted_at, v) \
                 WITH RECURSIVE s AS (SELECT 1 n UNION ALL SELECT n+1 FROM s WHERE n < {live}) \
                 SELECT CONCAT('u', LPAD(n, 4, '0')), NULL, CONCAT('l', n) FROM s"
            ))
            .unwrap();
        }
        Eng::Ms => {
            mssql_exec(&format!(
                "CREATE TABLE {table} (k VARCHAR(64) NOT NULL, deleted_at DATETIME2 NULL, \
                 v VARCHAR(32) NOT NULL)"
            ));
            mssql_exec(&format!(
                "INSERT INTO {table} (k, deleted_at, v) SELECT 'dup', SYSDATETIME(), \
                 CONCAT('d', value) FROM GENERATE_SERIES(CAST(1 AS BIGINT), CAST({dups} AS BIGINT))"
            ));
            mssql_exec(&format!(
                "INSERT INTO {table} (k, deleted_at, v) \
                 SELECT CONCAT('u', RIGHT('0000' + CAST(value AS VARCHAR(8)), 4)), NULL, \
                 CONCAT('l', value) FROM GENERATE_SERIES(CAST(1 AS BIGINT), CAST({live} AS BIGINT))"
            ));
            // A FILTERED unique index — SQL Server's spelling of a partial index.
            mssql_exec(&format!(
                "CREATE UNIQUE INDEX {table}_live ON {table} (k) WHERE deleted_at IS NULL"
            ));
            mssql_exec(&format!("UPDATE STATISTICS {table}"));
        }
        Eng::Or => unreachable!("Oracle has no partial index over a plain column"),
    }
    (table, guard)
}

/// A keyset key backed only by a PARTIAL (filtered) unique index must not be accepted: the index does not make the key unique over the rows read.
// AUDIT-RED keyset-partial-unique: a partial/filtered unique index is accepted as a keyset key; duplicates past the first page are dropped, status success. Asserts CORRECT behavior; expected to FAIL until fixed.
fn run_partial_unique_index_is_not_a_keyset_key(eng: Eng) {
    eng.require_with::<DuckDb>();
    const DUPS: i64 = 50;
    const LIVE: i64 = 50;
    let (table, _guard) = seed_partial_unique(eng, DUPS, LIVE);

    let rig = eng
        .rig(&table)
        .mode("chunked")
        .export_line("chunk_by_key: k")
        .export_line("chunk_size: 10");
    let cfg = rig.config_path();
    let out = run_rivet_env(
        &["run", "--config", cfg.to_str().unwrap()],
        &[("RUST_LOG", "warn")],
    );

    // Refusing is the correct outcome — the key is not unique over the read set.
    if !out.status.success() {
        return;
    }
    // If it ran, it must have read EVERY row. DuckDB, not the parquet crate
    // rivet wrote with.
    let got = i64::try_from(duckdb_total_parquet_rows(&rig.out_dir())).unwrap();
    assert_eq!(
        got,
        DUPS + LIVE,
        "keyset over a key backed only by a PARTIAL/FILTERED unique index reported SUCCESS with \
         {} of {} rows. {} duplicate rows share one key; the seek emits one page of them and then \
         asks for `k > <that key>`, dropping the rest. The loss is invisible to a DISTINCT check \
         — every distinct key value is still present — so counts of distinct values agree with \
         the source while whole rows are gone.\nstderr:\n{}",
        got,
        DUPS + LIVE,
        DUPS,
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
#[ignore = "live: requires docker compose up -d postgres"]
fn stand_partial_unique_index_is_not_a_keyset_key_postgres() {
    run_partial_unique_index_is_not_a_keyset_key(Eng::Pg);
}

#[test]
#[ignore = "live: requires docker compose up -d mysql"]
fn stand_partial_unique_index_is_not_a_keyset_key_mysql() {
    run_partial_unique_index_is_not_a_keyset_key(Eng::My);
}

#[test]
#[ignore = "live: requires docker compose up -d mssql"]
fn stand_partial_unique_index_is_not_a_keyset_key_mssql() {
    run_partial_unique_index_is_not_a_keyset_key(Eng::Ms);
}

// ─── Split+pool crash-resume across engines, on GOOD and JUNK stand data ───────
//
// Finding 2 (split-window persistence) is engine-agnostic in the code but the
// RESUME mechanism is per-engine (PG slot-free chunk checkpoint, MySQL, MSSQL
// from-LSN-free chunk checkpoint), so it is proven empirically on each. GOOD
// data = a dense contiguous key (`seed_dense`); JUNK data = a gappy key with a
// hole the interior split boundaries fall into (`seed_gappy_split`). BOTH the
// dense and the gappy runs GROW the source between crash and resume — the input
// that shifts a re-sampled partition and drops the crashed unit's original range.
// The growth is what makes these go RED against the finding-2 mutant: on an
// UNCHANGED source the re-sample (`sample_key_boundaries`, pure over the row set)
// reproduces the persisted partition byte-for-byte, so a no-growth resume cannot
// tell reconstruct from re-sample and the test would be vacuous.
//
// 300k rows so the giant's scan time DECISIVELY dominates fixed per-export overhead
// and `advise_split` reliably realizes the split, matching the proven-stable size of
// the `pool_split_resume_*` toxiproxy tests. A smaller giant is mostly fixed overhead
// (its predicted duration does not clear 3× the sibling's), so the split — and thus
// the crash the test needs — becomes timing-flaky across engines/CI runners.

fn dense_ids(n: i64) -> std::collections::BTreeSet<i64> {
    (1..=n).collect()
}

/// A range split whose source grows between the crash and the resume declares every id once.
fn a_split_over_a_grown_source_resumes_whole(kind: SourceType) {
    let eng = Eng::of(kind);
    eng.require_with::<DuckDb>();
    let (table, _g) = seed_dense_wide_for_split(eng, 300_000);
    run_pool_split_resume(eng, &table, &dense_ids(300_000), Some((300_001, 450_000)));
}

/// The same split over a key with a hole as wide as its blocks.
fn a_split_over_a_gappy_key_resumes_whole(kind: SourceType) {
    let eng = Eng::of(kind);
    eng.require_with::<DuckDb>();
    let (table, _g, ids) = seed_gappy_split(eng, 150_000);
    run_pool_split_resume(eng, &table, &ids, Some((450_001, 525_000)));
}

/// The same split on a keyset key, killed after its first page.
fn a_keyset_split_recovers_from_a_crash(kind: SourceType) {
    let eng = Eng::of(kind);
    eng.require_with::<DuckDb>();
    let (table, _g) = seed_dense_wide_for_split(eng, 300_000);
    run_pool_split_resume_with(
        eng,
        &table,
        &dense_ids(300_000),
        Some((300_001, 450_000)),
        &format!("chunk_by_key: {}", eng.col("id")),
        ("RIVET_TEST_PANIC_AT", "after_keyset_page:0"),
    );
}

// ─── Split+pool crash-resume on a KEYSET key (chunk_by_key), across engines ─────
//
// The runner-bypass check the review demanded: `chunk_by_key` (keyset) IS splittable
// (splittable_key returns Some for it — only CDC and cursor_column/incremental are
// refused), and the split window is applied at the SHARED build_plan seam
// (wrap_key_range), so it composes with the keyset runner exactly as with range
// chunking. These prove keyset pool-split works END-TO-END across a crash (split →
// crash → grow → resume → every original id declared), per engine via the Rig + DuckDB
// manifest oracle.
//
// SCOPE (honest): these do NOT isolate the finding-2 reconstruct mutant. The single
// keyset runner has only PANIC hooks (`after_keyset_page`), no returning-error hook
// like the chunked runner's `chunk_export`; a panic kills the whole pool process with
// both giant units mid-page, so NO completed giant unit survives to misalign against a
// re-sample — with reconstruct disabled the resume simply re-runs both fresh and still
// completes (verified: the mutant stays GREEN here). The finding-2 reconstruct
// guarantee is RUNNER-AGNOSTIC (it operates on the manifests, not the runner) and is
// RED-proven by the unit tests `reconstruct_{covers_a_leading,fills_an_interior}_
// adjacent_crash_*`; the RANGE stand tests above (`stand_pool_split_resume_grows_*`,
// `stand_pool_split_gappy_key_*`) are the live finding-2 guards that DO bite the mutant.
//
// A TRAILING adjacent crash needs NO extra guard: it lowers `max_pos`, so the reconstruct's
// tail unit becomes an OPEN `(b, None]` window baked into `base_query` as `WHERE key > b` (no
// upper bound). The crashed unit's PERSISTED ranges record `ceil = None` for their last range
// (a split unit is non-incremental → floor/ceil are None; the window lives in `base_query`, not
// the range endpoints), so on resume that last range re-runs `WHERE key > last_bound` under the
// WIDENED base_query and naturally covers everything up to the current max — the widened tail is
// complete, not dropped. (A post-0.24.3 bughunt finding claimed this dropped `(b', None]` by
// assuming the persisted last `hi = b'`; it is `None`, and the widened base_query covers the top
// — verified by reading `partition_ranges` + the `(None, None)` floor/ceil for split units.)

/// `apply --pool --split` on a skewed keyset key the catalog puts above the row-percentile limit cuts its units at the key's value midpoint, snapped to an existing key: every row once.
#[test]
#[ignore = "live: requires docker compose up -d postgres"]
fn stand_pool_split_skewed_keyset_key_cuts_units_by_key_value_postgres() {
    Eng::Pg.require_with::<DuckDb>();
    let (table, _g) = seed_dense_wide_for_split(Eng::Pg, 270_000);
    pg_connect()
        .batch_execute(&format!(
            "INSERT INTO {table} (id, payload, pad) \
             SELECT 270000 + g * 171, g, repeat('x', {SPLIT_PAD_BYTES}) FROM generate_series(1, 30000) g;"
        ))
        .unwrap();
    pg_catalog_says_rows(&mut pg_connect(), &table, 20_000_000);
    let sibling = unique_name("split_sibling");
    let rig = Eng::Pg
        .rig(&table)
        .mode("chunked")
        .export_line("chunk_by_key: id")
        .export_line("chunk_size: 75000")
        .export_line("parallel_safe: true")
        .also_export(
            &sibling,
            &format!(
                "SELECT id FROM {} WHERE id <= 100",
                Eng::Pg.qualified(&table)
            ),
        )
        .also_export_line("parallel_safe: true");
    let cfg = rig.config_path();
    let apply = |extra: &[&str]| {
        let out = run_rivet_env(
            &[&["apply", cfg.to_str().unwrap(), "--pool", "2"], extra].concat(),
            &[],
        );
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    apply(&[]);
    record_as_dominating(&cfg, rig.export_name(), &sibling);
    let d = rig.out_dir();
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    apply(&["--split"]);
    let mut units: Vec<(String, i64)> = recorded_export_runs(&cfg, &[rig.export_name()])
        .into_iter()
        .filter(|(n, st, ..)| n.contains('#') && st == "success")
        .map(|(n, _, _, rows)| (n, rows))
        .collect();
    units.sort();
    assert!(
        units.len() >= 2,
        "FIXTURE INERT, not a product failure: `--split` produced {units:?}"
    );
    assert_eq!(
        units.iter().map(|(_, r)| *r).collect::<Vec<_>>(),
        vec![284_211, 15_789],
        "rows per unit: {units:?}"
    );
    let expected: std::collections::BTreeSet<i64> = (1..=270_000)
        .chain((1..=30_000).map(|g| 270_000 + g * 171))
        .collect();
    assert_eq!(
        dir_manifest_copy_id_set(&rig.out_dir()),
        expected,
        "every source id once"
    );
}

/// A crashed keyset split re-run WITHOUT `--resume` re-samples its windows; a unit must not
/// continue its old checkpoint inside a moved window.
#[test]
#[ignore = "live: requires docker compose up -d postgres"]
fn stand_pool_split_keyset_rerun_without_resume_after_a_crash_postgres() {
    Eng::Pg.require_with::<DuckDb>();
    let (table, _g) = seed_dense_wide_for_split(Eng::Pg, 300_000);
    run_pool_split_rerun_with(
        Eng::Pg,
        &table,
        &dense_ids(300_000),
        Some((300_001, 450_000)),
        "chunk_by_key: id",
        ("RIVET_TEST_PANIC_AT", "after_keyset_page:0"),
        false,
    );
}

/// `apply --pool --split` into a CLOUD prefix — the combination with zero
/// coverage, and the one where every silent-loss class this repo has paid for
/// meets at once.
///
/// Locally, `stand_pool_split_*` prove split (and split+resume) on a filesystem.
/// On a bucket the same run has three extra ways to lose data, all already
/// bitten here: split UNITS write into ONE shared prefix (part-name collision),
/// each unit writes its own manifest SIDECAR there (the fixed-name clobber that
/// under-counted 30 parts as 55 rows), and the read-back has historically been a
/// DIFFERENT reader from the local one (the cloud oracle that counted every
/// object under the prefix, orphans included, and read 2000 rows from 1000).
///
/// So the oracle is deliberately NOT cloud-specific: the prefix is PULLED whole
/// and graded by `dir_manifest_copy_id_set`, the identical function the local
/// tests use. One definition of "what was delivered", not two that drift.
///
/// `crash` injects a unit failure into run 1; the resume then has to reconstruct
/// the original partition with run 1's ORPHAN parts already sitting in the
/// bucket — unmanifested objects a prefix-wide reader would happily count.
fn pool_split_cloud(crash: Option<(&str, &str)>) {
    let (minio, _duckdb) = Eng::Pg.require_with::<(Minio, DuckDb)>();
    const ROWS: i64 = 300_000;
    let (table, _g) = seed_dense_wide_for_split(Eng::Pg, ROWS);

    let bucket = "rivet-qa-parity";
    ensure_minio_bucket(bucket);
    let prefix = unique_name("pool_split_cloud");

    let sibling_q = format!(
        "SELECT id FROM {} WHERE id <= 100",
        Eng::Pg.qualified(&table)
    );
    let sibling = unique_name("split_sibling");
    let rig = Eng::Pg
        .rig(&table)
        .mode("chunked")
        .export_line("chunk_column: id")
        .export_line(&format!("chunk_size: {}", ROWS / 4))
        .export_line("parallel_safe: true")
        .also_export(&sibling, &sibling_q)
        .also_export_line("parallel_safe: true")
        .dest_s3(bucket, &prefix, &minio.url());
    let cfg = rig.config_path();
    let creds = [
        ("RIVET_TEST_MINIO_AK", MINIO_ACCESS_KEY),
        ("RIVET_TEST_MINIO_SK", MINIO_SECRET_KEY),
        ("AWS_EC2_METADATA_DISABLED", "true"),
    ];

    // Prime: `advise_split` predicts from RECORDED durations, so a first run must
    // exist before `--split` can decide anything.
    let prime = run_rivet_env(&["apply", cfg.to_str().unwrap(), "--pool", "2"], &creds);
    assert!(
        prime.status.success(),
        "priming run failed:\n{}",
        String::from_utf8_lossy(&prime.stderr)
    );
    record_as_dominating(&cfg, rig.export_name(), &sibling);

    let mut env: Vec<(&str, &str)> = creds.to_vec();
    if let Some(c) = crash {
        env.push(c);
    }
    let run1 = run_rivet_env(
        &["apply", cfg.to_str().unwrap(), "--pool", "2", "--split"],
        &env,
    );

    // PRECONDITION, before any product assertion: `--split` is ADVISORY, and on a
    // machine where the giant does not beat the sibling by R=3.0 it declines and
    // produces no units at all — then the assertion below would pass while
    // grading a plain pool run. (The same guard the local siblings carry, for the
    // same reason: it fired for real on CI at ratio 1.52.)
    let units = recorded_export_runs(&cfg, &[rig.export_name(), &sibling])
        .iter()
        .filter(|(n, ..)| n.contains('#'))
        .count();
    assert!(
        units >= 2,
        "FIXTURE INERT: `--split` produced {units} unit(s), so nothing was written by two \
         writers into one prefix and the union below proves nothing about the class"
    );

    if crash.is_some() {
        assert!(
            !run1.status.success(),
            "run 1 must FAIL (a unit errored mid-split) — a green run here means the crash \
             hook never fired and the resume below has nothing to reconstruct:\n{}",
            String::from_utf8_lossy(&run1.stderr)
        );
        let resumed = run_rivet_env(
            &[
                "apply",
                cfg.to_str().unwrap(),
                "--pool",
                "2",
                "--split",
                "--resume",
            ],
            &creds,
        );
        assert!(
            resumed.status.success(),
            "resume run must succeed:\n{}",
            String::from_utf8_lossy(&resumed.stderr)
        );
    } else {
        assert!(
            run1.status.success(),
            "split run failed:\n{}",
            String::from_utf8_lossy(&run1.stderr)
        );
    }

    // The GIANT's sub-prefix only. The class under test is several split UNITS
    // writing into ONE export's prefix; the sibling export has its own prefix and
    // its own `_SUCCESS`, so pulling both would collide on marker names and grade
    // a population the assertion does not describe.
    let pulled = tempfile::tempdir().unwrap();
    let giant_prefix = format!("{prefix}/{}", rig.export_name());
    let objects = minio_pull_prefix(bucket, &giant_prefix, pulled.path());
    assert!(
        objects > 0,
        "nothing was pulled from s3://{bucket}/{giant_prefix} — the run reported success, so an \
         empty prefix means the destination wiring, not the data"
    );
    // MEASURED, not assumed. This variant was written expecting the crashed run to
    // leave ORPHANS — parts written before the unit died, named by no manifest —
    // and the first run of the assertion disproved it: 9 parts pulled, all 9
    // DECLARED, zero unmanifested. The resume re-declares what attempt 1 had
    // already written rather than stranding it.
    //
    // So the check is inverted into the property that measurement found, because
    // it is worth keeping: a resumed split must not leave unmanifested objects in
    // a bucket. They cost storage forever, they are what `gc_orphans` then has to
    // reason about, and a prefix-wide reader counts them as delivered rows.
    if crash.is_some() {
        let declared: std::collections::BTreeSet<String> =
            files_with_extension(pulled.path(), "json")
                .iter()
                .filter(|p| {
                    p.file_name()
                        .map(|n| n.to_string_lossy().starts_with("manifest-"))
                        .unwrap_or(false)
                })
                .filter_map(|p| std::fs::read(p).ok())
                .filter_map(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
                .flat_map(|v| {
                    v.get("parts")
                        .and_then(serde_json::Value::as_array)
                        .cloned()
                        .unwrap_or_default()
                })
                .filter_map(|part| {
                    part.get("path")
                        .and_then(serde_json::Value::as_str)
                        .map(|p| p.rsplit('/').next().unwrap_or(p).to_string())
                })
                .collect();
        let parts = files_with_extension(pulled.path(), "parquet");
        let orphans: Vec<String> = parts
            .iter()
            .map(|p| {
                p.file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .to_string()
            })
            .filter(|n| !declared.contains(n))
            .collect();
        assert!(
            parts.len() >= 2 && !declared.is_empty(),
            "fixture inert: {} part(s) pulled, {} declared — nothing to check",
            parts.len(),
            declared.len()
        );
        assert!(
            orphans.is_empty(),
            "the resumed split left {} unmanifested part(s) in the bucket (e.g. {:?}) — a \
             crashed attempt's parts must be re-declared by the resume, not stranded: an \
             orphan is billed forever and reads as delivered to any prefix-wide counter",
            orphans.len(),
            orphans.iter().take(3).collect::<Vec<_>>()
        );
    }

    let ids = dir_manifest_copy_id_set(pulled.path());
    // Report the SHAPE of the gap, never the sets: a 300k-element set printed on
    // failure buries the one number a reader needs under screenfuls of ids.
    let expected = dense_ids(ROWS);
    let missing: Vec<i64> = expected.difference(&ids).take(5).copied().collect();
    let extra: Vec<i64> = ids.difference(&expected).take(5).copied().collect();
    assert!(
        ids == expected,
        "every source id must be DECLARED by a manifest copy in the cloud prefix: {} of \
         {ROWS} present, {objects} object(s) pulled. First missing: {missing:?}; unexpected: \
         {extra:?}. A gap here is the split units overwriting each other's parts or each \
         other's manifest sidecar — the shapes that survive every row count because the \
         surviving artifacts stay self-consistent. (RED-proven: a non-run-unique manifest \
         copy name leaves 150001 of 300000.)",
        ids.len()
    );

    // …and the same union through an INDEPENDENT codec — at the SAME scope.
    //
    // `dir_manifest_copy_id_set` above decodes with rivet's own arrow/parquet
    // crate, so a fault in that shared path cancels itself. DuckDB shares none
    // of it. The scope is the load-bearing half: a first cut counted the whole
    // BUCKET and read 600200 against 300000 — the prefix legitimately holds
    // ORPHAN parts (written, never manifested), which is precisely the property
    // the comment above says a prefix-wide count does not have. Declared scope,
    // different codec.
    let declared_by_duckdb = duckdb_declared_dir_scalar(pulled.path(), "count(DISTINCT id)");
    assert_eq!(
        declared_by_duckdb, ROWS,
        "every source id must be DECLARED, counted by DuckDB over the same \
         manifest-declared parts"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_pool_split_into_one_cloud_prefix_loses_nothing_postgres() {
    pool_split_cloud(None);
}

/// The same prefix, entered TWICE — once by a run that died mid-split.
///
/// The crash is what makes this different from its sibling above: run 1 leaves
/// ORPHAN parts in the bucket (written, never manifested), and the resume writes
/// its own parts and manifest copies beside them. `dir_manifest_copy_id_set` is
/// orphan-immune by construction — it reads only what a manifest DECLARES — which
/// is exactly the property a prefix-wide object count does not have, and exactly
/// why the cloud read-back once reported 2000 rows for a 1000-row table.
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_pool_split_cloud_crash_then_resume_declares_every_id_postgres() {
    pool_split_cloud(Some(("RIVET_TEST_ERROR_AT", "chunk_export:1")));
}

/// A `double precision` chunk_column under `query:` is refused by code before a byte is written: integer windows would skip the fractional keys.
#[test]
#[ignore = "live: requires docker compose postgres"]
fn a_float_chunk_column_under_query_is_refused_by_code_postgres() {
    let e = SqlEngine::Pg;
    e.alive();
    let (table, _guard) = e.create(
        "chunk_float",
        "k DOUBLE PRECISION PRIMARY KEY, id BIGINT NOT NULL, time_spent INT NULL",
    );
    e.exec(&format!(
        "INSERT INTO {table} SELECT g, g, 0 FROM generate_series(1, 40) g; \
         INSERT INTO {table} VALUES (10.5, 41, 0), (20.5, 42, 0), (30.5, 43, 0)"
    ));
    let out = tempfile::tempdir().unwrap();
    let rig = e
        .rig(&table)
        .query(&format!("SELECT k, id, time_spent FROM {table}"))
        .restage("chunked", &["chunk_column: k", "chunk_size: 10"])
        .dest_path(out.path().to_path_buf());
    let run = rig.run();
    assert_refused(
        &run,
        Refused::by_code("RIVET_CONFIG_CHUNK_COLUMN_NOT_INTEGER", 1),
    );
    assert_eq!(
        read_ids(out.path()),
        Vec::<i64>::new(),
        "the refused run wrote nothing"
    );
}

// ─── Oracle arm of the stand (docs/chunking, cli-flag, cross-config, fail-loud, pool-split matrices) ───

/// `mode: time_window` over rows dated today, 30 and 60 days ago: a 40-day window exports the first two dates and none of the third.
fn a_time_window_exports_only_the_rows_inside_it(kind: SourceType) {
    let e = sql(kind);
    e.alive();
    let columns = format!("id {} PRIMARY KEY, d DATE NOT NULL", e.range_int());
    let (table, _guard) = e.create("stand_window", &columns);
    e.insert_rows(&table, "id, d", 1..=90, |i| {
        let days = (i - 1) / 30 * 30;
        format!("({i}, {})", e.ago(days * 24 * 60))
    });
    let lines = ["time_column: d", "days_window: 40"];
    let rig = e.staged(e.rig(&table), "time_window", &lines);
    rig.run_ok();
    assert_eq!(
        read_ids(&rig.out_dir()),
        (1..=60).collect::<Vec<i64>>(),
        "a 40-day window over rows 0, 30 and 60 days old"
    );
}

/// `chunk_by_key` on a column with no unique index is refused as no usable keyset key.
fn keyset_key_with_no_unique_index_bails(kind: SourceType) {
    let e = sql(kind);
    e.alive();
    let int = e.range_int();
    let columns = format!("id {int} PRIMARY KEY, payload {int} NOT NULL");
    let (table, _guard) = e.create("stand_nonunique", &columns);
    e.insert_rows(&table, "id, payload", 1..=200, |i| format!("({i}, {i})"));
    let rig = e.staged(e.rig(&table), "chunked", &["chunk_by_key: payload"]);
    let out = rig.run_args_env(&[], &[("RUST_LOG", "warn")]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success(),
        "chunk_by_key on a non-unique column must BAIL; stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("not a usable keyset key"),
        "bail must be the keyset usable-key refusal; stderr:\n{stderr}"
    );
}

/// Range chunking over ids `1..=50` and `1001..=1050`: the empty middle windows lose no row and the run completes.
fn range_over_a_gappy_key_loses_no_row(kind: SourceType) {
    let e = sql(kind);
    let _duckdb = e.alive_with::<DuckDb>();
    let columns = format!("id {} PRIMARY KEY, payload INT NOT NULL", e.range_int());
    let (table, _guard) = e.create("stand_gappy", &columns);
    e.insert_rows(&table, "id, payload", 1..=100, |g| {
        let id = if g <= 50 { g } else { 950 + g };
        format!("({id}, {g})")
    });
    e.refresh_row_estimate(&table);
    let lines = ["chunk_column: id", "chunk_size: 100"];
    let rig = e.staged(e.rig(&table), "chunked", &lines);
    let out = rig.run_args_env(&[], &[("RUST_LOG", "warn")]);
    assert!(
        out.status.success(),
        "gappy-key range must complete (below the sparse floor); stderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        duckdb_total_parquet_rows(&rig.out_dir()),
        100,
        "all 100 rows must survive the empty middle windows"
    );
    assert_eq!(
        duckdb_dir_parquet_id_set(&rig.out_dir()),
        (1..=50).chain(1001..=1050).collect(),
        "both clusters arrive, each id as the source holds it"
    );
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_pool_split_resume_grows_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_split_over_a_grown_source_resumes_whole(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_pool_split_resume_grows_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_split_over_a_grown_source_resumes_whole(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_pool_split_resume_grows_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_split_over_a_grown_source_resumes_whole(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_pool_split_resume_grows_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_split_over_a_grown_source_resumes_whole(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_pool_split_gappy_key_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_split_over_a_gappy_key_resumes_whole(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_pool_split_gappy_key_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_split_over_a_gappy_key_resumes_whole(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_pool_split_gappy_key_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_split_over_a_gappy_key_resumes_whole(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_pool_split_gappy_key_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_split_over_a_gappy_key_resumes_whole(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_pool_split_keyset_recovers_a_crash_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_keyset_split_recovers_from_a_crash(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_pool_split_keyset_recovers_a_crash_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_keyset_split_recovers_from_a_crash(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_pool_split_keyset_recovers_a_crash_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_keyset_split_recovers_from_a_crash(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_pool_split_keyset_recovers_a_crash_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_keyset_split_recovers_from_a_crash(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn range_sparse_gappy_key_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    range_over_a_gappy_key_loses_no_row(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn range_sparse_gappy_key_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    range_over_a_gappy_key_loses_no_row(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn range_sparse_gappy_key_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    range_over_a_gappy_key_loses_no_row(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn range_sparse_gappy_key_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    range_over_a_gappy_key_loses_no_row(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_chunk_count_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    run_chunk_count(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_chunk_count_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    run_chunk_count(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_chunk_count_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    run_chunk_count(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_chunk_count_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    run_chunk_count(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_chunk_by_days_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    run_chunk_by_days(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_chunk_by_days_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    run_chunk_by_days(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_chunk_by_days_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    run_chunk_by_days(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_chunk_by_days_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    run_chunk_by_days(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_empty_table_under_chunk_by_days_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    run_empty_table_under_chunk_by_days(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_empty_table_under_chunk_by_days_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    run_empty_table_under_chunk_by_days(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_empty_table_under_chunk_by_days_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    run_empty_table_under_chunk_by_days(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_empty_table_under_chunk_by_days_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    run_empty_table_under_chunk_by_days(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_sparse_guard_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    run_sparse_guard(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_sparse_guard_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    run_sparse_guard(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_sparse_guard_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    run_sparse_guard(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_sparse_guard_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    run_sparse_guard(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_null_keyed_bail_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    run_null_keyed_bail(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_null_keyed_bail_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    run_null_keyed_bail(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_null_keyed_bail_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    run_null_keyed_bail(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_null_keyed_bail_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    run_null_keyed_bail(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn guard_keyset_non_usable_key_bail_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    keyset_key_with_no_unique_index_bails(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn guard_keyset_non_usable_key_bail_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    keyset_key_with_no_unique_index_bails(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn guard_keyset_non_usable_key_bail_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    keyset_key_with_no_unique_index_bails(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn guard_keyset_non_usable_key_bail_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    keyset_key_with_no_unique_index_bails(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_non_integer_chunk_column_bail_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    run_non_integer_chunk_column_bail(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_non_integer_chunk_column_bail_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    run_non_integer_chunk_column_bail(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_non_integer_chunk_column_bail_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    run_non_integer_chunk_column_bail(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_non_integer_chunk_column_bail_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    run_non_integer_chunk_column_bail(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_time_window_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_time_window_exports_only_the_rows_inside_it(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_time_window_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_time_window_exports_only_the_rows_inside_it(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_time_window_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_time_window_exports_only_the_rows_inside_it(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_time_window_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_time_window_exports_only_the_rows_inside_it(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_keyset_decimal_key_bails_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    run_keyset_decimal_key_bails(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_keyset_decimal_key_bails_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    run_keyset_decimal_key_bails(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_keyset_decimal_key_bails_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    run_keyset_decimal_key_bails(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn stand_keyset_decimal_key_bails_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    run_keyset_decimal_key_bails(SourceType::Oracle)
}

// @generated end
