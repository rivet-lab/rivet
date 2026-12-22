//! Batch crash-point cells: one body per `UnitPhase` (crate `rivet-scenarios`), one `#[test]` per runner, unfolded from `UnitPhase::ALL` by `for_each_unit_phase!`.
//!
//! Module path `resilience_batch_crash::<hook>::<runner>`; the runner axis is `cells!`, one entry per `SourceType` (matched exhaustively) with the `Runner` rows it drives, every `BatchRunner` with crash cells among them.

use crate::common::need::{DuckDb, needs_source};
use crate::common::*;
use mysql::prelude::Queryable;
use rivet::config::capability::RunnerCapabilities as _;
use rivet::config::{ExportMode, SourceType};
use rivet::pipeline::BatchRunner;
use rivet_scenarios::leftover;
use rivet_scenarios::{Destination, Row, Stand, UnitPhase, grade, guarantees};

const PANIC_ENV: &str = "RIVET_TEST_PANIC_AT";
const INJECTED: &str = "rivet test-hook: injected";

/// One runner of the axis, read by value: the product runner and mode it drives and how its engine seeds, rigs, reads and grows a fixture.
pub struct Runner {
    engine: SourceType,
    name: &'static str,
    kind: BatchRunner,
    mode: ExportMode,
    id_column: &'static str,
    value_expr: &'static str,
    page: Option<i64>,
    seed: fn(i64) -> SeededTable,
    rig: fn(&str, &str) -> Rig,
    source_rows: fn(&str) -> i64,
    source_values: fn(&str) -> Vec<Row>,
    insert_late: fn(&str, i64),
    parts: fn(i64) -> usize,
}

/// One part for the whole export.
fn one_part(_rows: i64) -> usize {
    1
}

/// One part per `CHUNK` rows.
fn chunk_parts(rows: i64) -> usize {
    usize::try_from((rows + CHUNK - 1) / CHUNK).expect("a positive chunk count")
}

/// Rows per chunk of a chunked cell.
const CHUNK: i64 = 3;
/// Workers of a parallel chunked cell.
const WORKERS: usize = 2;

/// `rig` as a chunked export on `column`: chunks of `chunk` rows, `workers` at once where more than one.
fn chunked(rig: Rig, column: &str, chunk: i64, workers: usize) -> Rig {
    let rig = rig
        .export_line(&format!("chunk_column: {column}"))
        .export_line(&format!("chunk_size: {chunk}"));
    if workers > 1 {
        rig.export_line(&format!("parallel: {workers}"))
    } else {
        rig
    }
}

/// Fixture handle: its name plus a guard that removes the fixture on scope exit.
pub struct SeededTable {
    name: String,
    _guard: Box<dyn std::any::Any>,
}

/// Drops a named fixture through its engine's drop fn.
struct Drops(String, fn(&str));

impl Drop for Drops {
    /// Drop the fixture.
    fn drop(&mut self) {
        (self.1)(&self.0);
    }
}

pub struct Postgres;
pub struct Mysql;
pub struct Mssql;
#[cfg(feature = "oracle")]
pub struct Oracle;
pub struct MongoKeyset;

impl Postgres {
    /// Seed `(id BIGINT PK, v TEXT, updated_at TIMESTAMPTZ)`.
    fn seed(rows: i64) -> SeededTable {
        let name = unique_name("qa11");
        pg_connect()
            .batch_execute(&format!(
                "CREATE TABLE {name} (id BIGINT PRIMARY KEY, v TEXT NOT NULL, updated_at TIMESTAMPTZ NOT NULL);
                 INSERT INTO {name} (id, v, updated_at)
                 SELECT g, 'row' || g, now() - (interval '1 minute') * ({rows} - g)
                 FROM generate_series(1, {rows}) g;"
            ))
            .unwrap();
        let guard = Drops(name.clone(), |t| {
            if let Ok(mut c) = postgres::Client::connect(POSTGRES_URL, postgres::NoTls) {
                let _ = c.execute(&format!("DROP TABLE IF EXISTS {t}"), &[]);
            }
        });
        SeededTable {
            name,
            _guard: Box::new(guard),
        }
    }

    /// Incremental Postgres rig on `updated_at`.
    fn rig(table: &str, export: &str) -> Rig {
        Rig::pg_batch(export)
            .query(&format!("SELECT id, v, updated_at FROM {table}"))
            .export_line("cursor_column: updated_at")
    }

    /// Count the table's rows.
    fn source_rows(table: &str) -> i64 {
        pg_connect()
            .query_one(&format!("SELECT count(*) FROM {table}"), &[])
            .unwrap()
            .get(0)
    }

    /// Every `(id, v)` row of the table.
    fn source_values(table: &str) -> Vec<Row> {
        pg_connect()
            .query(&format!("SELECT id, v FROM {table}"), &[])
            .unwrap()
            .iter()
            .map(|r| (r.get(0), r.get(1)))
            .collect()
    }

    /// Append the next three ids one hour ahead.
    fn insert_late(table: &str, after: i64) {
        pg_connect()
            .batch_execute(&format!(
                "INSERT INTO {table} (id, v, updated_at)
                 SELECT g, 'row' || g, now() + (interval '1 hour') * g FROM generate_series({}, {}) g;",
                after + 1,
                after + 3
            ))
            .unwrap();
    }
}

impl Mysql {
    /// Seed `(id BIGINT PK, v VARCHAR, updated_at DATETIME)`.
    fn seed(rows: i64) -> SeededTable {
        let name = unique_name("qa11_mysql");
        let mut c = mysql_connect();
        c.query_drop(format!(
            "CREATE TABLE {name} (id BIGINT PRIMARY KEY, v VARCHAR(32) NOT NULL, updated_at DATETIME NOT NULL) ENGINE=InnoDB;"
        ))
        .expect("create mysql qa11 table");
        if rows > 0 {
            let vals: Vec<String> = (1..=rows)
                .map(|i| {
                    format!(
                        "({i}, 'row{i}', DATE_SUB(NOW(), INTERVAL {} SECOND))",
                        rows - i
                    )
                })
                .collect();
            c.query_drop(format!(
                "INSERT INTO {name} (id, v, updated_at) VALUES {}",
                vals.join(", ")
            ))
            .expect("seed mysql qa11 rows");
        }
        let guard = Drops(name.clone(), |t| {
            if let Ok(pool) = mysql::Pool::new(MYSQL_URL)
                && let Ok(mut c) = pool.get_conn()
            {
                let _ = c.query_drop(format!("DROP TABLE IF EXISTS {t}"));
            }
        });
        SeededTable {
            name,
            _guard: Box::new(guard),
        }
    }

    /// Incremental MySQL rig on `updated_at`.
    fn rig(table: &str, export: &str) -> Rig {
        Rig::mysql_batch(export)
            .query(&format!("SELECT id, v, updated_at FROM {table}"))
            .export_line("cursor_column: updated_at")
    }

    /// Count the table's rows.
    fn source_rows(table: &str) -> i64 {
        mysql_connect()
            .query_first(format!("SELECT COUNT(*) FROM {table}"))
            .expect("count mysql qa11 rows")
            .expect("COUNT returns a row")
    }

    /// Every `(id, v)` row of the table.
    fn source_values(table: &str) -> Vec<Row> {
        mysql_connect()
            .query(format!("SELECT id, v FROM {table}"))
            .expect("read mysql qa11 rows")
    }

    /// Append the next three ids one to three hours ahead.
    fn insert_late(table: &str, after: i64) {
        mysql_connect()
            .query_drop(format!(
                "INSERT INTO {table} (id, v, updated_at) VALUES \
                 ({a}, 'row{a}', DATE_ADD(NOW(), INTERVAL 1 HOUR)), \
                 ({b}, 'row{b}', DATE_ADD(NOW(), INTERVAL 2 HOUR)), \
                 ({c}, 'row{c}', DATE_ADD(NOW(), INTERVAL 3 HOUR))",
                a = after + 1,
                b = after + 2,
                c = after + 3
            ))
            .expect("insert mysql late rows");
    }
}

impl Mssql {
    /// Seed `(id BIGINT PK, v VARCHAR, updated_at DATETIME2(6))`, matching rivet's microsecond mapping.
    fn seed(rows: i64) -> SeededTable {
        let name = unique_name("qa11_mssql");
        mssql_drop_table(&name);
        mssql_exec(&format!(
            "CREATE TABLE {name} (id BIGINT PRIMARY KEY, v VARCHAR(32) NOT NULL, updated_at DATETIME2(6) NOT NULL);"
        ));
        if rows > 0 {
            let vals: Vec<String> = (1..=rows)
                .map(|i| {
                    format!(
                        "({i}, 'row{i}', DATEADD(SECOND, -{}, SYSUTCDATETIME()))",
                        rows - i
                    )
                })
                .collect();
            mssql_exec(&format!(
                "INSERT INTO {name} (id, v, updated_at) VALUES {}",
                vals.join(", ")
            ));
        }
        SeededTable {
            name: name.clone(),
            _guard: Box::new(Drops(name, mssql_drop_table)),
        }
    }

    /// Incremental MSSQL rig on `updated_at`.
    fn rig(table: &str, export: &str) -> Rig {
        Rig::mssql_batch(export)
            .query(&format!("SELECT id, v, updated_at FROM {table}"))
            .export_line("cursor_column: updated_at")
    }

    /// Count the table's rows.
    fn source_rows(table: &str) -> i64 {
        mssql_query_i64(&format!("SELECT COUNT(*) FROM {table}"))
    }

    /// Every `(id, v)` row of the table.
    fn source_values(table: &str) -> Vec<Row> {
        mssql_query_strings(&format!(
            "SELECT CAST(id AS VARCHAR(20)) + '|' + v FROM {table}"
        ))
        .iter()
        .map(|r| pair_of(r))
        .collect()
    }

    /// Append the next three ids one to three hours ahead.
    fn insert_late(table: &str, after: i64) {
        mssql_exec(&format!(
            "INSERT INTO {table} (id, v, updated_at) VALUES \
             ({a}, 'row{a}', DATEADD(HOUR, 1, SYSUTCDATETIME())), \
             ({b}, 'row{b}', DATEADD(HOUR, 2, SYSUTCDATETIME())), \
             ({c}, 'row{c}', DATEADD(HOUR, 3, SYSUTCDATETIME()))",
            a = after + 1,
            b = after + 2,
            c = after + 3
        ));
    }
}

#[cfg(feature = "oracle")]
impl Oracle {
    /// Seed `(ID NUMBER PK, V VARCHAR2, UPDATED_AT TIMESTAMP)` with one row per id.
    fn seed(rows: i64) -> SeededTable {
        let t = OracleTable::create(
            "ora_qa11",
            "id NUMBER(10) PRIMARY KEY, v VARCHAR2(32) NOT NULL, updated_at TIMESTAMP(6) NOT NULL",
        );
        ora_exec(&format!(
            "INSERT INTO {} SELECT LEVEL, 'row' || LEVEL, TIMESTAMP '2024-01-01 00:00:00' + NUMTODSINTERVAL(LEVEL, 'SECOND') \
             FROM dual CONNECT BY LEVEL <= {rows}",
            t.name()
        ));
        SeededTable {
            name: t.name().to_string(),
            _guard: Box::new(t),
        }
    }

    /// Incremental Oracle rig on `UPDATED_AT`; the source table is named by the seed.
    fn rig(table: &str, export: &str) -> Rig {
        Rig::oracle_batch(table)
            .export_named(export)
            .export_line("cursor_column: UPDATED_AT")
    }

    /// Count the table's rows.
    fn source_rows(table: &str) -> i64 {
        ora_text_rows(&format!("SELECT TO_CHAR(COUNT(*)) FROM {table}"))
            .first()
            .and_then(|r| r.first().cloned().flatten())
            .and_then(|n| n.parse().ok())
            .expect("COUNT returns a number")
    }

    /// Every `(id, v)` row of the table.
    fn source_values(table: &str) -> Vec<Row> {
        ora_text_rows(&format!("SELECT TO_CHAR(id), v FROM {table}"))
            .iter()
            .map(|r| {
                let cell = |i: usize| r[i].clone().expect("a seeded cell is not null");
                (cell(0).parse().expect("an integer id"), cell(1))
            })
            .collect()
    }

    /// Append the next three ids one to three seconds past the seeded cursor.
    fn insert_late(table: &str, after: i64) {
        ora_exec(&format!(
            "INSERT INTO {table} SELECT LEVEL + {after}, 'row' || (LEVEL + {after}), TIMESTAMP '2024-01-01 00:00:00' + NUMTODSINTERVAL(LEVEL + {after}, 'SECOND') \
             FROM dual CONNECT BY LEVEL <= 3"
        ));
    }
}

impl Postgres {
    /// Key-range chunked Postgres rig on `id`.
    fn chunked_rig(table: &str, export: &str, chunk: i64, workers: usize) -> Rig {
        chunked(
            Rig::pg_batch(export).query(&format!("SELECT id, v, updated_at FROM {table}")),
            "id",
            chunk,
            workers,
        )
    }
}

impl Mysql {
    /// Key-range chunked MySQL rig on `id`.
    fn chunked_rig(table: &str, export: &str, chunk: i64, workers: usize) -> Rig {
        chunked(
            Rig::mysql_batch(export).query(&format!("SELECT id, v, updated_at FROM {table}")),
            "id",
            chunk,
            workers,
        )
    }
}

impl Mssql {
    /// Key-range chunked MSSQL rig on `id`.
    fn chunked_rig(table: &str, export: &str, chunk: i64, workers: usize) -> Rig {
        chunked(
            Rig::mssql_batch(export).query(&format!("SELECT id, v, updated_at FROM {table}")),
            "id",
            chunk,
            workers,
        )
    }
}

#[cfg(feature = "oracle")]
impl Oracle {
    /// Key-range chunked Oracle rig on `ID`; the source table is named by the seed.
    fn chunked_rig(table: &str, export: &str, chunk: i64, workers: usize) -> Rig {
        chunked(
            Rig::oracle_batch(table).export_named(export),
            "ID",
            chunk,
            workers,
        )
    }
}

impl MongoKeyset {
    /// The chunked config Mongo refuses: it has no key-range chunked path.
    fn chunked_rig(table: &str, export: &str, chunk: i64, workers: usize) -> Rig {
        chunked(
            Rig::mongo_batch("t")
                .export_named(export)
                .source_url(&MongoTest::url(MONGO_PORT, table)),
            "id",
            chunk,
            workers,
        )
    }
}

/// The chunked runners of an engine: its sequential and parallel rows, over the engine's own seed, reads and chunked rig.
macro_rules! chunked_runners {
    ($($(#[cfg($($gate:tt)*)])? $base:ident: $base_row:ident => $seq:ident $seq_name:literal, $par:ident $par_name:literal;)+) => {
        $(
            $(#[cfg($($gate)*)])?
            chunked_runners!(@row $base, $base_row, $seq, $seq_name, ChunkedSequential, 1);
            $(#[cfg($($gate)*)])?
            chunked_runners!(@row $base, $base_row, $par, $par_name, ChunkedParallel, WORKERS);
        )+
    };
    (@row $base:ident, $base_row:ident, $row:ident, $name:literal, $kind:ident, $workers:expr) => {
        const $row: Runner = Runner {
            name: $name,
            kind: BatchRunner::$kind,
            mode: ExportMode::Chunked,
            page: Some(CHUNK),
            rig: |table, export| $base::chunked_rig(table, export, CHUNK, $workers),
            parts: chunk_parts,
            ..$base_row
        };
    };
}

chunked_runners! {
    Postgres: POSTGRES => POSTGRES_CHUNKED_SEQUENTIAL "postgres_chunked_sequential", POSTGRES_CHUNKED_PARALLEL "postgres_chunked_parallel";
    Mysql: MYSQL => MYSQL_CHUNKED_SEQUENTIAL "mysql_chunked_sequential", MYSQL_CHUNKED_PARALLEL "mysql_chunked_parallel";
    Mssql: MSSQL => MSSQL_CHUNKED_SEQUENTIAL "mssql_chunked_sequential", MSSQL_CHUNKED_PARALLEL "mssql_chunked_parallel";
    #[cfg(feature = "oracle")]
    Oracle: ORACLE => ORACLE_CHUNKED_SEQUENTIAL "oracle_chunked_sequential", ORACLE_CHUNKED_PARALLEL "oracle_chunked_parallel";
    MongoKeyset: MONGO => MONGO_CHUNKED_SEQUENTIAL "mongo_chunked_sequential", MONGO_CHUNKED_PARALLEL "mongo_chunked_parallel";
}

/// The rig both Mongo runners share: full export of `t` in the database `table`, read back through DuckDB.
fn mongo_rig(table: &str, export: &str) -> Rig {
    Rig::mongo_batch("t")
        .export_named(export)
        .source_url(&MongoTest::url(MONGO_PORT, table))
        .duckdb_oracle()
}

impl MongoKeyset {
    /// Seed collection `t` of a fresh database with `{_id, v: "row<id>"}`; the database is the table name.
    fn seed(rows: i64) -> SeededTable {
        let db = unique_name("crash");
        MongoTest::connect(MONGO_PORT, &db).seed_int_id("t", rows);
        let guard = Drops(db.clone(), |d| {
            MongoTest::connect(MONGO_PORT, d).drop_database();
        });
        SeededTable {
            name: db,
            _guard: Box::new(guard),
        }
    }

    /// Keyset full export of `t` in the database `table`, `MONGO_PAGE` rows per page.
    fn rig(table: &str, export: &str) -> Rig {
        mongo_rig(table, export).mongo(&format!("page_size: {MONGO_PAGE}"))
    }

    /// Count the documents of `t`.
    fn source_rows(table: &str) -> i64 {
        i64::try_from(MongoTest::connect(MONGO_PORT, table).count("t")).expect("a small count")
    }

    /// Every `(_id, v)` pair of `t`.
    fn source_values(table: &str) -> Vec<Row> {
        MongoTest::connect(MONGO_PORT, table)
            .current_state_i64("t", "v")
            .into_iter()
            .collect()
    }

    /// Append the next three ids into `t`.
    fn insert_late(table: &str, after: i64) {
        MongoTest::connect(MONGO_PORT, table).append_int_id("t", after + 1, 3);
    }

    /// One part per page.
    fn parts(rows: i64) -> usize {
        usize::try_from((rows + MONGO_PAGE - 1) / MONGO_PAGE).expect("a positive page count")
    }
}

/// The incremental runner of a SQL engine: one unit on `updated_at`, one part.
macro_rules! sql_runner {
    ($row:ident, $engine:ident, $name:literal) => {
        const $row: Runner = Runner {
            engine: SourceType::$engine,
            name: $name,
            kind: leftover::column_runner(SourceType::$engine),
            mode: ExportMode::Incremental,
            id_column: "id",
            value_expr: "v",
            page: None,
            seed: $engine::seed,
            rig: $engine::rig,
            source_rows: $engine::source_rows,
            source_values: $engine::source_values,
            insert_late: $engine::insert_late,
            parts: one_part,
        };
    };
}

sql_runner!(POSTGRES, Postgres, "postgres");
sql_runner!(MYSQL, Mysql, "mysql");
sql_runner!(MSSQL, Mssql, "mssql");
#[cfg(feature = "oracle")]
sql_runner!(ORACLE, Oracle, "oracle");

/// The Mongo keyset runner: `MONGO_PAGE` documents per page, one part per page.
const MONGO: Runner = Runner {
    engine: SourceType::Mongo,
    name: "mongo",
    kind: leftover::column_runner(SourceType::Mongo),
    mode: ExportMode::Full,
    id_column: "_id",
    value_expr: "json_extract_string(document, '$.v')",
    page: Some(MONGO_PAGE),
    seed: MongoKeyset::seed,
    rig: MongoKeyset::rig,
    source_rows: MongoKeyset::source_rows,
    source_values: MongoKeyset::source_values,
    insert_late: MongoKeyset::insert_late,
    parts: MongoKeyset::parts,
};

/// The Mongo single runner: a full export of `t` with no `page_size`, one snapshot part.
const MONGO_SINGLE: Runner = Runner {
    name: "mongo_single",
    kind: BatchRunner::Single,
    page: None,
    rig: mongo_rig,
    parts: one_part,
    ..MONGO
};

const MONGO_PORT: u16 = 27017;
const MONGO_PAGE: i64 = 3;

/// The `(id, v)` pair of an `id|v` text row.
fn pair_of(text: &str) -> Row {
    let (id, v) = text.split_once('|').expect("an `id|v` row");
    (id.trim().parse().expect("an integer id"), v.to_string())
}

/// One runner's live cell: its seeded table, the rig that exports it and the export's name.
struct LiveStand {
    runner: &'static Runner,
    table: Option<SeededTable>,
    rig: Option<Rig>,
    export: String,
}

impl LiveStand {
    /// A cell of `runner` on its live engine with nothing seeded yet.
    fn new(runner: &'static Runner) -> Self {
        needs_source::<DuckDb>(runner.engine);
        Self {
            runner,
            table: None,
            rig: None,
            export: unique_name("qa11"),
        }
    }

    /// The rig, which exists once the body has seeded.
    fn rig(&self) -> &Rig {
        self.rig.as_ref().expect("the body seeds before it runs")
    }

    /// The seeded table's name.
    fn table(&self) -> &str {
        &self
            .table
            .as_ref()
            .expect("the body seeds before it reads the source")
            .name
    }
}

impl Stand for LiveStand {
    type Dest = DiskDestination;

    /// Whether the runner's mode reads a stored cursor.
    fn tracks_cursor(&self) -> bool {
        self.runner.mode == ExportMode::Incremental
    }

    /// The engine's page size, or the chunk where the runner chunks.
    fn page_size(&self) -> Option<i64> {
        self.runner.page
    }

    /// One unit in flight, or every unit under the parallel runner: its workers finish before the run's own phases.
    fn in_flight(&self) -> usize {
        match self.runner.kind {
            BatchRunner::Single
            | BatchRunner::ChunkedSequential
            | BatchRunner::KeysetSequential => 1,
            BatchRunner::ChunkedParallel => self.parts_for(self.source_rows()),
            BatchRunner::ChunkedSequentialCheckpoint
            | BatchRunner::ChunkedParallelCheckpoint
            | BatchRunner::KeysetParallel
            | BatchRunner::MongoParallel => {
                unreachable!("a runner without crash cells: its recovery cells grade it")
            }
        }
    }

    /// The failed-run manifest files of the runner under test.
    fn failed_run_manifest_files(&self) -> usize {
        leftover::failed_run_manifest_files(self.runner.kind).unwrap_or_else(|| {
            unreachable!("a runner without crash cells: its recovery cells grade it")
        })
    }

    /// Seed the table and build the rig in the runner's mode.
    fn seed(&mut self, rows: i64) {
        let table = (self.runner.seed)(rows);
        self.rig =
            Some((self.runner.rig)(&table.name, &self.export).mode(self.runner.mode.as_str()));
        self.table = Some(table);
    }

    /// Count at the source.
    fn source_rows(&self) -> i64 {
        (self.runner.source_rows)(self.table())
    }

    /// Read every row at the source.
    fn source_values(&self) -> Vec<Row> {
        (self.runner.source_values)(self.table())
    }

    /// Grow the source past the stored cursor.
    fn insert_late(&self, after: i64) {
        (self.runner.insert_late)(self.table(), after);
    }

    /// Run with the hook injected; it must die there.
    fn crash_at(&self, phase: UnitPhase) {
        let out = self
            .rig()
            .run_args_env(&["--export", &self.export], &[(PANIC_ENV, phase.hook())]);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success(),
            "rivet run with {PANIC_ENV}={} must exit non-zero; stderr:\n{stderr}",
            phase.hook()
        );
        assert!(
            stderr.contains(INJECTED),
            "the run must die at the hook, not elsewhere; stderr:\n{stderr}"
        );
    }

    /// A run with no hook must succeed.
    fn recover(&self) {
        let rec = self.rig().run_args(&["--export", &self.export]);
        assert!(
            rec.status.success(),
            "recovery run must succeed; stderr:\n{}",
            String::from_utf8_lossy(&rec.stderr)
        );
    }

    /// Parts a full export of `rows` rows writes.
    fn parts_for(&self, rows: i64) -> usize {
        (self.runner.parts)(rows)
    }

    /// File-log rows of the export.
    fn manifest_rows(&self) -> i64 {
        file_log_rows(&self.rig().config_path(), &self.export)
    }

    /// Run statuses of the export.
    fn run_statuses(&self) -> Vec<String> {
        run_statuses_and_cursor(&self.rig().config_path(), &self.export).0
    }

    /// Stored cursor of the export.
    fn cursor(&self) -> Option<String> {
        run_statuses_and_cursor(&self.rig().config_path(), &self.export).1
    }

    /// The rig's out dir.
    fn destination(&self) -> DiskDestination {
        DiskDestination::of(
            self.rig().out_dir(),
            self.runner.id_column,
            self.runner.value_expr,
        )
    }
}

/// A runner the product says never reaches a phase: the hook must not fire, and the run succeeds.
fn hook_stays_silent(runner: &'static Runner, phase: UnitPhase) {
    let mut stand = LiveStand::new(runner);
    stand.seed(3);
    let out = stand
        .rig()
        .run_args_env(&["--export", &stand.export], &[(PANIC_ENV, phase.hook())]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success() && !stderr.contains(INJECTED),
        "RunnerCapabilities::reaches says {:?} in {:?} never reaches {}: the run of {} must succeed without the injection; stderr:\n{stderr}",
        runner.kind,
        runner.mode,
        phase.hook(),
        runner.name
    );
}

/// A runner the engine lacks: the config is refused before the hook can fire, and the refused run writes no part.
fn runner_is_refused(runner: &'static Runner, phase: UnitPhase, kind: SourceType) {
    let mut stand = LiveStand::new(runner);
    stand.seed(3);
    let out = stand
        .rig()
        .run_args_env(&["--export", &stand.export], &[(PANIC_ENV, phase.hook())]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.code() == Some(1)
            && stderr.contains("[RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED]")
            && !stderr.contains(INJECTED),
        "RunnerCapabilities::runs_on says {kind:?} lacks {:?}: the run of {} must be refused by RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED before {}; stderr:\n{stderr}",
        runner.kind,
        runner.name,
        phase.hook()
    );
    assert_eq!(
        stand.destination().parts(),
        0,
        "a refused run writes no part"
    );
}

/// One live cell: the refusal where the engine lacks the runner, the silent check where the runner never reaches the phase, else the phase's body.
fn cell(runner: &'static Runner, phase: UnitPhase, kind: SourceType) {
    println!("guarantees at stake in this cell: {:?}", guarantees(phase));
    if !runner.kind.runs_on(kind) {
        runner_is_refused(runner, phase, kind);
    } else if runner.kind.reaches(phase, runner.mode) {
        grade(phase, &mut LiveStand::new(runner));
    } else {
        hook_stays_silent(runner, phase);
    }
}

cells! {
    body: cell;
    Postgres => "live: requires docker compose stand" [postgres: POSTGRES, postgres_chunked_sequential: POSTGRES_CHUNKED_SEQUENTIAL, postgres_chunked_parallel: POSTGRES_CHUNKED_PARALLEL];
    Mysql => "live: requires docker compose stand" [mysql: MYSQL, mysql_chunked_sequential: MYSQL_CHUNKED_SEQUENTIAL, mysql_chunked_parallel: MYSQL_CHUNKED_PARALLEL];
    Mssql => "live: requires docker compose stand" [mssql: MSSQL, mssql_chunked_sequential: MSSQL_CHUNKED_SEQUENTIAL, mssql_chunked_parallel: MSSQL_CHUNKED_PARALLEL];
    #[cfg(feature = "oracle")]
    Oracle => "live: requires docker compose oracle" [oracle: ORACLE, oracle_chunked_sequential: ORACLE_CHUNKED_SEQUENTIAL, oracle_chunked_parallel: ORACLE_CHUNKED_PARALLEL];
    Mongo => "live: requires docker compose up -d mongo" [mongo: MONGO, mongo_single: MONGO_SINGLE, mongo_chunked_sequential: MONGO_CHUNKED_SEQUENTIAL, mongo_chunked_parallel: MONGO_CHUNKED_PARALLEL];
}

/// The cells the unfolding generated are every phase by every built runner.
#[test]
fn the_generated_cells_are_every_phase_by_every_built_runner() {
    let cells = all_cells();
    let axis: Vec<&str> = KINDS
        .iter()
        .filter(|k| is_built(**k))
        .flat_map(|k| runners_of(*k).iter().copied())
        .collect();
    let mut expected = vec![
        "postgres",
        "postgres_chunked_sequential",
        "postgres_chunked_parallel",
        "mysql",
        "mysql_chunked_sequential",
        "mysql_chunked_parallel",
        "mssql",
        "mssql_chunked_sequential",
        "mssql_chunked_parallel",
        "mongo",
        "mongo_single",
        "mongo_chunked_sequential",
        "mongo_chunked_parallel",
    ];
    if cfg!(feature = "oracle") {
        expected.extend([
            "oracle",
            "oracle_chunked_sequential",
            "oracle_chunked_parallel",
        ]);
    }
    let mut sorted = axis.clone();
    sorted.sort_unstable();
    expected.sort_unstable();
    assert_eq!(
        sorted, expected,
        "the runner axis is exactly these runners; a runner dropped from or added to cells! is a decision"
    );
    let built: Vec<SourceType> = KINDS.iter().copied().filter(|k| is_built(*k)).collect();
    for kind in &built {
        assert!(
            kinds_of(*kind).contains(&leftover::column_runner(*kind)),
            "{kind:?} has no adapter for its column runner"
        );
    }
    for runner in BatchRunner::ALL.iter().filter(|r| r.has_crash_cells()) {
        assert!(
            built.iter().any(|k| kinds_of(*k).contains(runner)),
            "no engine has an adapter for the product runner {runner:?}"
        );
    }
    assert_eq!(
        cells.len(),
        UnitPhase::ALL.len() * axis.len(),
        "a cell for every phase of UnitPhase::ALL and every built runner"
    );
    for &phase in UnitPhase::ALL {
        for runner in &axis {
            assert!(
                cells.contains(&(phase, *runner)),
                "no cell for {} on {runner}",
                phase.hook()
            );
        }
    }
}
