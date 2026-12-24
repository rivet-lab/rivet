//! Every entry point runs the run set `rivet run` runs: `rivet apply <config>`, `--pool`,
//! `--parallel-export-processes` and a sealed plan must not deliver something else, exit 0.
//!
//! The delivered side is re-read from the destination (Parquet parts per directory, stdout
//! bytes) and compared with the fixture the test wrote into the source.
//!
//! `check` and `doctor` of a whole config describe that same set: a `cdc.backfill` recipe is the
//! read recipe of its stream, never an export of its own.
//!
//! `rivet apply` has no stdout cell: it prints its wave headers on stdout as well, so no reader
//! can take an export's bytes out of it.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use crate::common::need::*;
use crate::common::*;
use rivet::config::SourceType;

/// Rows in the partition fixture.
const ROWS: i64 = 60;
/// Days the fixture spreads its rows over.
const DAYS: i64 = 5;
/// Every `NULL_EVERY`-th id has no partition value.
const NULL_EVERY: i64 = 13;

/// Ids per directory that holds Parquet parts, keyed by the directory's name.
type Tree = BTreeMap<String, BTreeSet<i64>>;

/// The fixture's partition value for `id`: a day of March 2026, or `None` for the NULL bucket.
fn fixture_day(id: i64) -> Option<String> {
    (id % NULL_EVERY != 0).then(|| format!("2026-03-{:02}", 1 + (id - 1) % DAYS))
}

/// The tree the fixture must land as: one `<col>=<day>` directory per day, plus the NULL bucket.
fn fixture_tree(col: &str) -> Tree {
    let mut tree = Tree::new();
    for id in 1..=ROWS {
        let value = fixture_day(id).unwrap_or_else(|| "__HIVE_DEFAULT_PARTITION__".to_string());
        tree.entry(format!("{col}={value}")).or_default().insert(id);
    }
    tree
}

/// `VALUES` rows of the fixture, with `stamp` rendering one day as the engine's timestamp literal.
fn fixture_values(stamp: &dyn Fn(&str) -> String) -> String {
    (1..=ROWS)
        .map(|id| match fixture_day(id) {
            Some(day) => format!("({id}, {})", stamp(&day)),
            None => format!("({id}, NULL)"),
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// The first column of every Parquet part in `dir`, as ids.
fn part_ids(dir: &Path) -> Vec<i64> {
    read_all_parts(dir)
        .iter()
        .flat_map(|batch| {
            let col = batch.column(0).clone();
            (0..batch.num_rows()).map(move |row| {
                let text = arrow::util::display::array_value_to_string(&col, row).unwrap();
                i64_trunc(
                    text.trim()
                        .parse::<f64>()
                        .unwrap_or_else(|_| panic!("id cell `{text}` is not a number")),
                )
            })
        })
        .collect()
}

/// What `root` holds: the ids in each immediate sub-directory's Parquet parts.
fn delivered_tree(root: &Path) -> Tree {
    let mut tree = Tree::new();
    for entry in std::fs::read_dir(root).expect("destination root").flatten() {
        let dir = entry.path();
        if !dir.is_dir() {
            continue;
        }
        let ids: BTreeSet<i64> = part_ids(&dir).into_iter().collect();
        if !ids.is_empty() {
            tree.insert(entry.file_name().to_string_lossy().into_owned(), ids);
        }
    }
    tree
}

/// A fresh rig over the partition fixture `table`, delivering under `root/{partition}`.
fn partitioned(rig: Rig, col: &str, root: &Path) -> Rig {
    rig.export_line(&format!("partition_by: {col}"))
        .export_line("partition_granularity: day")
        .dest_path(root.join("{partition}"))
}

/// `output`'s stdout and stderr as one text.
fn text_of(output: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// `rivet apply <config> <flags>` on a fresh destination delivers the tree the fixture defines.
fn assert_apply_partitions(rig_of: &dyn Fn() -> Rig, col: &str, flags: &[&str]) {
    let root = tempfile::tempdir().unwrap();
    let rig = partitioned(rig_of(), col, root.path());
    let cfg: PathBuf = rig.config_path();
    let out = rig.apply_env(&cfg, flags, &[]);
    assert!(
        out.status.success(),
        "apply {flags:?} failed:\n{}",
        text_of(&out)
    );
    assert_eq!(
        delivered_tree(root.path()),
        fixture_tree(col),
        "`rivet apply <config> {flags:?}` must deliver the partition tree `rivet run` delivers"
    );
}

/// The control: `rivet run` delivers the fixture tree, so a red apply arm is the entry point's.
fn assert_run_partitions(rig_of: &dyn Fn() -> Rig, col: &str) {
    let root = tempfile::tempdir().unwrap();
    let rig = partitioned(rig_of(), col, root.path());
    let out = rig.run_args(&[]);
    assert!(
        out.status.success(),
        "control run failed:\n{}",
        text_of(&out)
    );
    assert_eq!(
        delivered_tree(root.path()),
        fixture_tree(col),
        "control: `rivet run` must deliver one directory per day plus the NULL bucket"
    );
}

/// The partition fixture of the source `kind`: a maker of rigs over it, which holds the table, and its partition column.
fn partition_fixture(kind: SourceType) -> (Box<dyn Fn() -> Rig>, &'static str) {
    match sql(kind) {
        SqlEngine::Pg => {
            let table = pg_partition_fixture();
            (Box::new(move || Rig::pg_batch(table.name())), "created_at")
        }
        SqlEngine::Mysql => {
            let table = mysql_partition_fixture();
            (
                Box::new(move || Rig::mysql_batch(table.name())),
                "created_at",
            )
        }
        SqlEngine::Mssql => {
            let table = mssql_partition_fixture();
            (
                Box::new(move || Rig::mssql_batch(table.name())),
                "created_at",
            )
        }
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => {
            let table = oracle_partition_fixture();
            (Box::new(move || Rig::oracle_batch(table.name())), "D")
        }
    }
}

/// Every whole-config entry point delivers the partition tree of the `rivet run` control.
fn every_apply_form_partitions_like_run(kind: SourceType) {
    needs_source::<()>(kind);
    let (rig_of, col) = partition_fixture(kind);
    assert_run_partitions(&*rig_of, col);
    assert_apply_partitions(&*rig_of, col, &[]);
    assert_apply_partitions(&*rig_of, col, &["--pool", "2"]);
    assert_apply_partitions(&*rig_of, col, &["--parallel-export-processes"]);
    a_renamed_partitioned_export_is_refused_until_the_old_name_is_back(kind);
}

/// The PostgreSQL partition fixture.
fn pg_partition_fixture() -> PgTable {
    let table = unique_name("run_set_part");
    pg_connect()
        .batch_execute(&format!(
            "CREATE TABLE {table} (id BIGINT PRIMARY KEY, created_at TIMESTAMP);
             INSERT INTO {table} (id, created_at) VALUES {};",
            fixture_values(&|day| format!("'{day} 10:00:00'"))
        ))
        .expect("seed the partition fixture");
    PgTable::adopt(table)
}

/// Unchanged from before the shared run set: `rivet run --parallel-export-processes` over a
/// partitioned export runs in-process, says so in the same words, and delivers the tree.
#[test]
#[ignore = "live: requires docker compose stand"]
fn run_child_processes_flag_keeps_its_partition_fallback_postgres() {
    let _pg = needs::<Postgres>();
    let table = pg_partition_fixture();
    let root = tempfile::tempdir().unwrap();
    let rig = partitioned(Rig::pg_batch(table.name()), "created_at", root.path());
    let out = rig.run_args(&["--parallel-export-processes"]);
    assert!(out.status.success(), "run failed:\n{}", text_of(&out));
    assert!(
        text_of(&out).contains(
            "partition_by: --parallel-export-processes is disabled with partitioned exports \
             (child processes re-load the config and can't see synthesised partitions); \
             running in-process"
        ),
        "the fallback must keep its message:\n{}",
        text_of(&out)
    );
    assert_eq!(delivered_tree(root.path()), fixture_tree("created_at"));
}

/// The MySQL partition fixture.
fn mysql_partition_fixture() -> MysqlTable {
    use mysql::prelude::Queryable;
    let table = unique_name("run_set_part");
    let mut c = mysql_connect();
    c.query_drop(format!(
        "CREATE TABLE {table} (id BIGINT PRIMARY KEY, created_at DATETIME NULL) ENGINE=InnoDB"
    ))
    .expect("create the partition fixture");
    c.query_drop(format!(
        "INSERT INTO {table} (id, created_at) VALUES {}",
        fixture_values(&|day| format!("'{day} 10:00:00'"))
    ))
    .expect("seed the partition fixture");
    MysqlTable::adopt(table)
}

/// The SQL Server partition fixture.
fn mssql_partition_fixture() -> MssqlTable {
    let table = unique_name("run_set_part");
    mssql_exec(&format!(
        "CREATE TABLE {table} (id BIGINT PRIMARY KEY, created_at DATETIME2 NULL)"
    ));
    let table = MssqlTable::adopt(table);
    mssql_exec(&format!(
        "INSERT INTO {} (id, created_at) VALUES {}",
        table.name(),
        fixture_values(&|day| format!("'{day}T10:00:00'"))
    ));
    table
}

/// The Oracle partition fixture.
#[cfg(feature = "oracle")]
fn oracle_partition_fixture() -> OracleTable {
    let table = OracleTable::create("run_set_part", "id NUMBER(10) PRIMARY KEY, d DATE");
    ora_exec(&format!(
        "INSERT INTO {} SELECT LEVEL, CASE WHEN MOD(LEVEL, {NULL_EVERY}) = 0 THEN NULL \
         ELSE DATE '2026-03-01' + MOD(LEVEL - 1, {DAYS}) END FROM dual CONNECT BY LEVEL <= {ROWS}",
        table.name()
    ));
    table
}

/// A `partition_by` export that keeps a cursor per partition, renamed: every run is refused with RIVET_STATE_EXPORT_RENAMED before a part is written, and the old name put back delivers no row twice.
fn a_renamed_partitioned_export_is_refused_until_the_old_name_is_back(kind: SourceType) {
    let (rig_of, col) = partition_fixture(kind);
    let root = tempfile::tempdir().unwrap();
    let rig = partitioned(rig_of().mode("incremental"), col, root.path()).export_line(
        if kind == SourceType::Oracle {
            "cursor_column: ID"
        } else {
            "cursor_column: id"
        },
    );
    let delivered = || -> usize {
        let dirs = std::fs::read_dir(root.path()).expect("destination root");
        dirs.flatten().map(|d| part_ids(&d.path()).len()).sum()
    };
    let rows = usize::try_from(ROWS).unwrap();
    let old = rig.export_name().to_string();
    let first = rig.run_args(&[]);
    assert!(first.status.success(), "{}", text_of(&first));
    assert_eq!(delivered(), rows, "every row once");
    let rig = rig.export_named(&format!("{old}_v2"));
    for cycle in 1..=2 {
        let out = rig.run_args(&[]);
        assert!(!out.status.success(), "cycle {cycle}: {}", text_of(&out));
        let said = text_of(&out);
        assert!(
            said.contains("RIVET_STATE_EXPORT_RENAMED") && said.contains("put the old name"),
            "cycle {cycle}: {said}"
        );
        assert_eq!(delivered(), rows, "cycle {cycle}: nothing written");
    }
    let back = rig.export_named(&old).run_args(&[]);
    assert!(back.status.success(), "{}", text_of(&back));
    assert_eq!(delivered(), rows, "the old name goes on from its cursors");
    assert_eq!(delivered_tree(root.path()), fixture_tree(col));
}

/// `plan --output` of a `partition_by` export is refused and writes no artifact; the preview `plan` prints is refused by `apply`, and the remedy delivers the partition tree.
fn a_sealed_plan_of_a_partitioned_export_is_refused_and_its_remedy_works(kind: SourceType) {
    needs_source::<()>(kind);
    let (rig_of, col) = partition_fixture(kind);
    let root = tempfile::tempdir().unwrap();
    let rig = partitioned(rig_of().source_url_env("DATABASE_URL"), col, root.path());
    let env = [("DATABASE_URL", sql(kind).url())];
    let sealed = root.path().join("plan.json");

    let seal = rig.plan_json_env(&sealed, &[], &env);
    assert!(
        !seal.status.success() && !sealed.exists(),
        "`rivet plan --output` of a partition_by export must refuse and write no artifact:\n{}",
        text_of(&seal)
    );
    assert!(
        text_of(&seal).contains("RIVET_PLAN_PARTITION_TOKEN_UNEXPANDED")
            && text_of(&seal).contains("rivet apply <config.yaml>"),
        "the refusal must name its code and the remedy:\n{}",
        text_of(&seal)
    );

    let preview = rig.cli_env(
        &["plan", "--export", rig.export_name(), "--format", "json"],
        &env,
    );
    assert!(
        preview.status.success(),
        "`rivet plan` without --output is the preview and must still print it:\n{}",
        text_of(&preview)
    );
    assert!(
        text_of(&preview).contains(
            "is a `partition_by` export: its plan is a preview of the whole table, and `rivet \
             apply <plan-file>` refuses it"
        ),
        "plan must say the preview cannot be applied:\n{}",
        text_of(&preview)
    );
    let kept = root.path().join("preview.json");
    std::fs::write(&kept, &preview.stdout).unwrap();
    let applied = rig.apply_env(&kept, &[], &env);
    assert!(
        !applied.status.success(),
        "`rivet apply <plan-file>` of a partition_by export must not exit 0:\n{}",
        text_of(&applied)
    );
    assert!(
        text_of(&applied).contains(
            "still holds the `{partition}` token: a `partition_by` export is expanded into one \
             export per partition when the config runs, and this plan was built without that \
             expansion"
        ) && text_of(&applied).contains("rivet apply <config.yaml>"),
        "the refusal must name its cause and the remedy:\n{}",
        text_of(&applied)
    );
    assert_eq!(
        delivered_tree(root.path()),
        Tree::new(),
        "a refused plan must not have written a part"
    );

    let cfg = rig.config_path();
    let remedy = rig.apply_env(&cfg, &[], &env);
    assert!(
        remedy.status.success(),
        "the remedy must run from the refused state:\n{}",
        text_of(&remedy)
    );
    assert_eq!(delivered_tree(root.path()), fixture_tree(col));
}

/// The standalone MongoDB of the test stack.
const MONGO_PORT: u16 = 27017;

/// Rows in the table the stdout export reads, and in the table the local export beside it reads.
const STDOUT_ROWS: [i64; 2] = [50, 70];

/// The ids `stdout` carries, sorted: the first cell of every CSV data line, or of every row of the one Parquet file.
fn stdout_ids(format: &str, stdout: &[u8]) -> Vec<i64> {
    let mut ids: Vec<i64> = if format == "csv" {
        String::from_utf8_lossy(stdout)
            .lines()
            .filter_map(|line| line.split(',').next()?.trim().parse::<f64>().ok())
            .map(i64_trunc)
            .collect()
    } else if stdout.is_empty() {
        Vec::new()
    } else {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("stdout.parquet"), stdout).unwrap();
        part_ids(dir.path())
    };
    ids.sort_unstable();
    ids
}

/// A `destination: stdout` export beside a local one delivers the same stdout with and without child processes.
fn assert_stdout_survives_child_processes(rig_of: &dyn Fn(&'static str) -> Rig, first_id: i64) {
    let fixture: Vec<i64> = (first_id..first_id + STDOUT_ROWS[0]).collect();
    for format in ["csv", "parquet"] {
        let serial = rig_of(format).run_args(&[]);
        assert!(
            serial.status.success(),
            "{format}: serial control failed:\n{}",
            String::from_utf8_lossy(&serial.stderr)
        );
        assert_eq!(
            stdout_ids(format, &serial.stdout),
            fixture,
            "{format}: control: the serial stdout must carry every source row"
        );
        let children = rig_of(format).run_args(&["--parallel-export-processes"]);
        assert!(
            children.status.success(),
            "{format}: the child-process run failed:\n{}",
            String::from_utf8_lossy(&children.stderr)
        );
        assert_eq!(
            stdout_ids(format, &children.stdout),
            fixture,
            "{format}: --parallel-export-processes must deliver the rows the serial run delivers"
        );
        if format == "csv" {
            assert_eq!(
                children.stdout.len(),
                serial.stdout.len(),
                "csv: --parallel-export-processes must deliver the serial run's stdout bytes"
            );
            assert!(
                children.stdout == serial.stdout,
                "csv: same length, different bytes under --parallel-export-processes"
            );
        }
        assert!(
            String::from_utf8_lossy(&children.stderr).contains(
                "--parallel-export-processes is disabled when an export writes to stdout"
            ),
            "{format}: the in-process fallback must say why:\n{}",
            String::from_utf8_lossy(&children.stderr)
        );
    }
}

/// A rig whose own export prints `a` to stdout, with a second export landing `b` in a local directory.
fn stdout_rig(rig: Rig, a: &str, b: &str, cols: &str, format: &'static str) -> Rig {
    rig.query(&format!("SELECT {cols} FROM {a}"))
        .also_export(b, &format!("SELECT {cols} FROM {b}"))
        .with_format(format)
        .dest_stdout()
}

/// A `destination: stdout` export of the source `kind` beside a local one, run serially and with child processes.
fn stdout_survives_child_processes(kind: SourceType) {
    needs_source::<()>(kind);
    match LiveSource::of(kind) {
        LiveSource::Sql(e) => {
            let columns = format!("id {} PRIMARY KEY, name VARCHAR(20) NOT NULL", e.int64());
            let [(a, _a), (b, _b)] = STDOUT_ROWS.map(|rows| {
                let (table, guard) = e.create("run_set_stdout", &columns);
                e.insert_rows(&table, "id, name", 1..=rows, |i| format!("({i}, 'n{i}')"));
                (table, guard)
            });
            let rig_of = |format| stdout_rig(e.rig(&a), &a, &b, "id, name", format);
            assert_stdout_survives_child_processes(&rig_of, 1);
        }
        LiveSource::Mongo => {
            let db = unique_name("run_set_stdout");
            let _guard = MongoDbGuard {
                port: MONGO_PORT,
                db: db.clone(),
            };
            let mongo = MongoTest::connect(MONGO_PORT, &db);
            mongo.seed_int_id("a", STDOUT_ROWS[0]);
            mongo.seed_int_id("b", STDOUT_ROWS[1]);
            let rig_of = |format| {
                Rig::mongo_batch("a")
                    .source_url(&MongoTest::url(MONGO_PORT, &db))
                    .also_batch_export("b", "b", "full")
                    .with_format(format)
                    .dest_stdout()
            };
            assert_stdout_survives_child_processes(&rig_of, 1);
        }
    }
}

/// `rivet validate` of a delivered `partition_by` tree: the control exits 0, a deleted partition does not.
fn assert_validate_reads_every_partition(rig_of: &dyn Fn() -> Rig, col: &str) {
    let root = tempfile::tempdir().unwrap();
    let rig = partitioned(rig_of(), col, root.path());
    let run = rig.run_args(&[]);
    assert!(run.status.success(), "run failed:\n{}", text_of(&run));
    assert_eq!(delivered_tree(root.path()), fixture_tree(col));

    let intact = rig.cli(&["validate", "--format", "json"]);
    assert!(
        intact.status.success(),
        "control: validate of an intact partition tree must exit 0:\n{}",
        text_of(&intact)
    );
    let verdicts = validate_verdicts(&intact);
    assert_eq!(
        verdicts.len(),
        fixture_tree(col).len(),
        "validate must verify one prefix per partition: {verdicts:?}"
    );
    assert!(
        verdicts.values().all(|passed| *passed),
        "control: every partition of an intact tree passes: {verdicts:?}"
    );

    let day = "2026-03-02";
    let gone = format!("{col}={day}");
    std::fs::remove_dir_all(root.path().join(&gone)).expect("delete one partition");
    let broken = rig.cli(&["validate", "--format", "json"]);
    assert!(
        !broken.status.success(),
        "validate must not exit 0 with partition `{gone}` deleted:\n{}",
        text_of(&broken)
    );
    assert_eq!(
        broken.status.code(),
        Some(3),
        "a missing partition is verified-wrong, exit 3:\n{}",
        text_of(&broken)
    );
    assert!(
        text_of(&broken).contains("RIVET_VERIFY_PARTITION_NOT_DELIVERED"),
        "{}",
        text_of(&broken)
    );
    let verdicts = validate_verdicts(&broken);
    let failed: Vec<&String> = verdicts
        .iter()
        .filter(|(_, passed)| !**passed)
        .map(|(name, _)| name)
        .collect();
    assert_eq!(
        failed.len(),
        1,
        "exactly the deleted partition fails: {verdicts:?}"
    );
    assert!(
        failed[0].ends_with(&format!("__{day}")),
        "the failing verdict names the deleted partition: {failed:?}"
    );
}

/// `export_name -> passed` of a `validate --format json` run.
fn validate_verdicts(output: &std::process::Output) -> BTreeMap<String, bool> {
    let json: serde_json::Value = serde_json::from_slice(&output.stdout)
        .unwrap_or_else(|e| panic!("{e}: {}", text_of(output)));
    json["exports"]
        .as_array()
        .expect("exports array")
        .iter()
        .map(|e| {
            (
                e["export_name"].as_str().unwrap().to_string(),
                e["verification"]["passed"].as_bool().unwrap(),
            )
        })
        .collect()
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_reads_every_partition_postgres() {
    let _pg = needs::<Postgres>();
    let table = pg_partition_fixture();
    assert_validate_reads_every_partition(&|| Rig::pg_batch(table.name()), "created_at");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_reads_every_partition_mysql() {
    let _mysql = needs::<Mysql>();
    let table = mysql_partition_fixture();
    assert_validate_reads_every_partition(&|| Rig::mysql_batch(table.name()), "created_at");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_reads_every_partition_mssql() {
    let _mssql = needs::<Mssql>();
    let table = mssql_partition_fixture();
    assert_validate_reads_every_partition(&|| Rig::mssql_batch(table.name()), "created_at");
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_reads_every_partition_oracle() {
    let _oracle = needs::<Oracle>();
    let table = oracle_partition_fixture();
    assert_validate_reads_every_partition(&|| Rig::oracle_batch(table.name()), "D");
}

/// A day between the first and last row holds no rows, yet `run` delivers it a manifest, so `validate` passes it.
#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_passes_a_partition_day_without_rows_postgres() {
    let _pg = needs::<Postgres>();
    let table = unique_name("run_set_gap");
    pg_connect()
        .batch_execute(&format!(
            "CREATE TABLE {table} (id BIGINT PRIMARY KEY, created_at TIMESTAMP);
             INSERT INTO {table} VALUES (1, '2026-03-01 10:00:00'), (2, '2026-03-03 10:00:00');"
        ))
        .expect("seed the gap fixture");
    let table = PgTable::adopt(table);
    let root = tempfile::tempdir().unwrap();
    let rig = partitioned(Rig::pg_batch(table.name()), "created_at", root.path());
    let run = rig.run_args(&[]);
    assert!(run.status.success(), "run failed:\n{}", text_of(&run));
    let validate = rig.cli(&["validate", "--format", "json"]);
    assert!(
        validate.status.success(),
        "validate of a delivered tree with an empty day must exit 0:\n{}",
        text_of(&validate)
    );
    let verdicts = validate_verdicts(&validate);
    assert_eq!(verdicts.len(), 3, "one verdict per day: {verdicts:?}");
    assert!(verdicts.values().all(|passed| *passed), "{verdicts:?}");
}

/// An empty source has no partitions: `validate` exits 0 and says so, as `run` exits 0 with nothing delivered.
#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_of_a_partitioned_export_over_an_empty_table_exits_zero_postgres() {
    let _pg = needs::<Postgres>();
    let table = unique_name("run_set_empty");
    pg_connect()
        .batch_execute(&format!(
            "CREATE TABLE {table} (id BIGINT PRIMARY KEY, created_at TIMESTAMP);"
        ))
        .expect("create the empty fixture");
    let table = PgTable::adopt(table);
    let root = tempfile::tempdir().unwrap();
    let rig = partitioned(Rig::pg_batch(table.name()), "created_at", root.path());
    let run = rig.run_args(&[]);
    assert!(
        run.status.success(),
        "control: run failed:\n{}",
        text_of(&run)
    );
    let validate = rig.cli(&["validate"]);
    assert!(
        validate.status.success(),
        "validate over an empty source must exit 0:\n{}",
        text_of(&validate)
    );
    assert!(
        text_of(&validate)
            .contains("partition_by found no rows in the source: no partition to validate"),
        "validate says why it verified nothing:\n{}",
        text_of(&validate)
    );
}

/// `--prefix` pins one directory: the literal prefix is verified and the source is not asked for partitions.
#[test]
#[ignore = "live: requires docker compose stand"]
fn validate_prefix_of_a_partitioned_export_verifies_that_directory_postgres() {
    let _pg = needs::<Postgres>();
    let table = pg_partition_fixture();
    let root = tempfile::tempdir().unwrap();
    let rig = partitioned(Rig::pg_batch(table.name()), "created_at", root.path());
    let run = rig.run_args(&[]);
    assert!(run.status.success(), "run failed:\n{}", text_of(&run));
    let dir = root.path().join("created_at=2026-03-02");
    let pinned = rig.cli(&[
        "validate",
        "--prefix",
        dir.to_str().unwrap(),
        "--format",
        "json",
    ]);
    assert!(pinned.status.success(), "{}", text_of(&pinned));
    let verdicts = validate_verdicts(&pinned);
    assert_eq!(verdicts.len(), 1, "{verdicts:?}");
    assert!(verdicts.values().all(|passed| *passed), "{verdicts:?}");
    std::fs::remove_dir_all(&dir).unwrap();
    let gone = rig.cli(&["validate", "--prefix", dir.to_str().unwrap()]);
    assert!(
        !gone.status.success(),
        "a pinned prefix with no dataset must fail:\n{}",
        text_of(&gone)
    );
}

/// The `export` of every NDJSON object `check --json` printed.
fn checked_export_names(output: &std::process::Output) -> BTreeSet<String> {
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .map(|v| {
            v["export"]
                .as_str()
                .or_else(|| v["export_name"].as_str())
                .unwrap_or_default()
                .to_string()
        })
        .collect()
}

/// A whole-config `check` and `doctor` describe the stream, not its recipe; named with `-e`, the recipe is still described.
fn assert_check_and_doctor_describe_the_declared_exports(scn: &CdcScenario) {
    let stream = scn.table.as_str();
    let header = |t: &str, name: &str| t.lines().any(|l| l.starts_with(&format!("Export: {name}")));

    let whole = text_of(&scn.rig.cli(&["check"]));
    assert!(
        header(&whole, stream),
        "control: the stream is described:\n{whole}"
    );
    assert!(
        !header(&whole, "baseline"),
        "a whole-config check must not describe the backfill recipe as an export:\n{whole}"
    );

    let json = scn.rig.cli(&["check", "--json"]);
    assert_eq!(
        checked_export_names(&json),
        BTreeSet::from([stream.to_string()]),
        "check --json describes the stream only:\n{}",
        text_of(&json)
    );

    let named = text_of(&scn.rig.cli(&["check", "-e", "baseline"]));
    assert!(
        header(&named, "baseline"),
        "named with -e, the recipe is still described:\n{named}"
    );
    assert!(
        !header(&named, stream),
        "-e baseline describes the recipe alone:\n{named}"
    );

    let doctor = text_of(&scn.rig.cli(&["doctor"]));
    let probed = doctor.matches("Destination Local(").count();
    assert_eq!(
        probed, 1,
        "doctor probes the stream's destination, not the recipe's unused one:\n{doctor}"
    );
}

#[cfg(feature = "oracle")]
fn backfilled_oracle(rig: Rig, table: &str) -> Rig {
    rig.cdc("backfill: auto")
        .also_batch_export("baseline", &format!("RIVET.{table}"), "full")
}

fn backfilled(rig: Rig, table: &str) -> Rig {
    rig.cdc("backfill: auto")
        .also_batch_export("baseline", table, "full")
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_and_doctor_describe_the_declared_exports_postgres() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let scn = CdcScenario::pg_with("ck_decl", "id BIGINT PRIMARY KEY, v INT", backfilled);
    assert_check_and_doctor_describe_the_declared_exports(&scn);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_and_doctor_describe_the_declared_exports_mysql() {
    let _mysql_cdc = needs::<MysqlCdc>();
    let scn = CdcScenario::mysql_with("ck_decl", "id BIGINT PRIMARY KEY, v INT", backfilled);
    assert_check_and_doctor_describe_the_declared_exports(&scn);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_and_doctor_describe_the_declared_exports_mssql() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    let scn = CdcScenario::mssql_with("ck_decl", "id INT PRIMARY KEY, v INT", backfilled);
    assert_check_and_doctor_describe_the_declared_exports(&scn);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_and_doctor_describe_the_declared_exports_mongo() {
    let _mongo_rs = needs::<MongoRs>();
    let mut scn = CdcScenario::mongo_with("ck_decl", backfilled);
    scn.insert(1);
    assert_check_and_doctor_describe_the_declared_exports(&scn);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn check_and_doctor_describe_the_declared_exports_oracle() {
    let _oracle = needs::<Oracle>();
    let scn = CdcScenario::oracle_with("ck_decl", backfilled_oracle);
    assert_check_and_doctor_describe_the_declared_exports(&scn);
}

/// The `--target` note counts the columns of the tables the load creates: one table, one refused column, one count.
#[test]
#[ignore = "live: requires docker compose stand"]
fn check_target_note_counts_a_refused_column_once_per_loaded_table_postgres() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let scn = CdcScenario::pg_with(
        "ck_tally",
        "id BIGINT PRIMARY KEY, big NUMERIC(50,0)",
        backfilled,
    );
    let said = text_of(&scn.rig.cli(&["check", "--target", "bigquery"]));
    assert!(
        said.contains("Note: 1 column FAIL bigquery compatibility"),
        "the recipe's report must not count the same column a second time:\n{said}"
    );
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn apply_forms_partition_like_run_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    every_apply_form_partitions_like_run(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn apply_forms_partition_like_run_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    every_apply_form_partitions_like_run(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn apply_forms_partition_like_run_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    every_apply_form_partitions_like_run(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn apply_forms_partition_like_run_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    every_apply_form_partitions_like_run(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_sealed_plan_of_a_partitioned_export_is_refused_and_its_remedy_works_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    a_sealed_plan_of_a_partitioned_export_is_refused_and_its_remedy_works(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_sealed_plan_of_a_partitioned_export_is_refused_and_its_remedy_works_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    a_sealed_plan_of_a_partitioned_export_is_refused_and_its_remedy_works(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_sealed_plan_of_a_partitioned_export_is_refused_and_its_remedy_works_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    a_sealed_plan_of_a_partitioned_export_is_refused_and_its_remedy_works(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_sealed_plan_of_a_partitioned_export_is_refused_and_its_remedy_works_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    a_sealed_plan_of_a_partitioned_export_is_refused_and_its_remedy_works(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stdout_survives_child_processes_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    stdout_survives_child_processes(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stdout_survives_child_processes_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    stdout_survives_child_processes(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stdout_survives_child_processes_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    stdout_survives_child_processes(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn stdout_survives_child_processes_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    stdout_survives_child_processes(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn stdout_survives_child_processes_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    stdout_survives_child_processes(SourceType::Mongo)
}

// @generated end
