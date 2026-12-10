//! Batch crash-point cells: one shared body per boundary (crate `rivet-scenarios`), one `#[test]` per `UnitPhase` x `BatchRunner` x engine.
//!
//! Module path `resilience_batch_crash::<phase hook>::<runner>::<engine>`; the phase and runner axes unfold from the product's own tables, the engine axis is `SourceType`, matched exhaustively in `engine_cells!`.

use crate::common::*;
use mysql::prelude::Queryable;
use rivet::config::SourceType;
use rivet::pipeline::{BatchRunner, UnitPhase};
use rivet_scenarios::{Boundary, Destination, Stand};
use std::marker::PhantomData;

const PANIC_ENV: &str = "RIVET_TEST_PANIC_AT";
const INJECTED: &str = "rivet test-hook: injected";
const LEDGER: &str = include_str!("../../docs/resilience-matrix.yaml");

/// Engine adapter: how to seed a fixture, build its batch rig, read the destination and grow the source.
pub trait BatchEngine {
    const SERVICE: LiveService;
    /// Whether an incremental run stores a cursor the cells can assert on.
    const TRACKS_CURSOR: bool;
    /// Name of the integer id column in the delivered parquet.
    const ID_COLUMN: &'static str;
    /// Rows per page where the engine exports by pages.
    const PAGE: Option<i64> = None;
    /// Seed `rows` rows with ids 1..=rows and an updated_at column ascending in id.
    fn seed(rows: i64) -> SeededTable;
    /// Rig that exports `table` as `export`.
    fn rig(table: &str, export: &str) -> Rig;
    /// Rows the source table holds, counted at the source.
    fn source_rows(table: &str) -> i64;
    /// Insert ids `after + 1..=after + 3` with updated_at past the seeded cursor.
    fn insert_late(table: &str, after: i64);
    /// Parts one full export of `rows` rows writes.
    fn parts(_rows: i64) -> usize {
        1
    }
    /// Rig that exports `table` as `export` in key-range chunks of `chunk` rows over `workers` workers.
    fn chunked_rig(table: &str, export: &str, chunk: i64, workers: usize) -> Rig;
}

/// `rig` as a chunked export on `column`: chunks of `chunk` rows, `workers` at once where more than one.
fn chunked(rig: Rig, column: &str, chunk: i64, workers: usize) -> Rig {
    let rig = rig
        .mode("chunked")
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
pub struct Mongo;

impl BatchEngine for Postgres {
    const SERVICE: LiveService = LiveService::Postgres;
    const TRACKS_CURSOR: bool = true;
    const ID_COLUMN: &'static str = "id";

    /// Seed `(id BIGINT PK, updated_at TIMESTAMPTZ)`.
    fn seed(rows: i64) -> SeededTable {
        let name = unique_name("qa11");
        pg_connect()
            .batch_execute(&format!(
                "CREATE TABLE {name} (id BIGINT PRIMARY KEY, updated_at TIMESTAMPTZ NOT NULL);
                 INSERT INTO {name} (id, updated_at)
                 SELECT g, now() - (interval '1 minute') * ({rows} - g)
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
            .query(&format!("SELECT id, updated_at FROM {table}"))
            .mode("incremental")
            .export_line("cursor_column: updated_at")
    }

    /// Key-range chunked Postgres rig on `id`.
    fn chunked_rig(table: &str, export: &str, chunk: i64, workers: usize) -> Rig {
        chunked(
            Rig::pg_batch(export).query(&format!("SELECT id, updated_at FROM {table}")),
            "id",
            chunk,
            workers,
        )
    }

    /// Count the table's rows.
    fn source_rows(table: &str) -> i64 {
        pg_connect()
            .query_one(&format!("SELECT count(*) FROM {table}"), &[])
            .unwrap()
            .get(0)
    }

    /// Append the next three ids one hour ahead.
    fn insert_late(table: &str, after: i64) {
        pg_connect()
            .batch_execute(&format!(
                "INSERT INTO {table} (id, updated_at)
                 SELECT g, now() + (interval '1 hour') * g FROM generate_series({}, {}) g;",
                after + 1,
                after + 3
            ))
            .unwrap();
    }
}

impl BatchEngine for Mysql {
    const SERVICE: LiveService = LiveService::Mysql;
    const TRACKS_CURSOR: bool = true;
    const ID_COLUMN: &'static str = "id";

    /// Seed `(id BIGINT PK, updated_at DATETIME)`.
    fn seed(rows: i64) -> SeededTable {
        let name = unique_name("qa11_mysql");
        let mut c = mysql_connect();
        c.query_drop(format!(
            "CREATE TABLE {name} (id BIGINT PRIMARY KEY, updated_at DATETIME NOT NULL) ENGINE=InnoDB;"
        ))
        .expect("create mysql qa11 table");
        if rows > 0 {
            let vals: Vec<String> = (1..=rows)
                .map(|i| format!("({i}, DATE_SUB(NOW(), INTERVAL {} SECOND))", rows - i))
                .collect();
            c.query_drop(format!(
                "INSERT INTO {name} (id, updated_at) VALUES {}",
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
            .query(&format!("SELECT id, updated_at FROM {table}"))
            .mode("incremental")
            .export_line("cursor_column: updated_at")
    }

    /// Key-range chunked MySQL rig on `id`.
    fn chunked_rig(table: &str, export: &str, chunk: i64, workers: usize) -> Rig {
        chunked(
            Rig::mysql_batch(export).query(&format!("SELECT id, updated_at FROM {table}")),
            "id",
            chunk,
            workers,
        )
    }

    /// Count the table's rows.
    fn source_rows(table: &str) -> i64 {
        mysql_connect()
            .query_first(format!("SELECT COUNT(*) FROM {table}"))
            .expect("count mysql qa11 rows")
            .expect("COUNT returns a row")
    }

    /// Append the next three ids one to three hours ahead.
    fn insert_late(table: &str, after: i64) {
        mysql_connect()
            .query_drop(format!(
                "INSERT INTO {table} (id, updated_at) VALUES \
                 ({}, DATE_ADD(NOW(), INTERVAL 1 HOUR)), \
                 ({}, DATE_ADD(NOW(), INTERVAL 2 HOUR)), \
                 ({}, DATE_ADD(NOW(), INTERVAL 3 HOUR))",
                after + 1,
                after + 2,
                after + 3
            ))
            .expect("insert mysql late rows");
    }
}

impl BatchEngine for Mssql {
    const SERVICE: LiveService = LiveService::Mssql;
    const TRACKS_CURSOR: bool = true;
    const ID_COLUMN: &'static str = "id";

    /// Seed `(id BIGINT PK, updated_at DATETIME2(6))`, matching rivet's microsecond mapping.
    fn seed(rows: i64) -> SeededTable {
        let name = unique_name("qa11_mssql");
        mssql_drop_table(&name);
        mssql_exec(&format!(
            "CREATE TABLE {name} (id BIGINT PRIMARY KEY, updated_at DATETIME2(6) NOT NULL);"
        ));
        if rows > 0 {
            let vals: Vec<String> = (1..=rows)
                .map(|i| format!("({i}, DATEADD(SECOND, -{}, SYSUTCDATETIME()))", rows - i))
                .collect();
            mssql_exec(&format!(
                "INSERT INTO {name} (id, updated_at) VALUES {}",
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
            .query(&format!("SELECT id, updated_at FROM {table}"))
            .mode("incremental")
            .export_line("cursor_column: updated_at")
    }

    /// Key-range chunked MSSQL rig on `id`.
    fn chunked_rig(table: &str, export: &str, chunk: i64, workers: usize) -> Rig {
        chunked(
            Rig::mssql_batch(export).query(&format!("SELECT id, updated_at FROM {table}")),
            "id",
            chunk,
            workers,
        )
    }

    /// Count the table's rows.
    fn source_rows(table: &str) -> i64 {
        mssql_query_i64(&format!("SELECT COUNT(*) FROM {table}"))
    }

    /// Append the next three ids one to three hours ahead.
    fn insert_late(table: &str, after: i64) {
        mssql_exec(&format!(
            "INSERT INTO {table} (id, updated_at) VALUES \
             ({}, DATEADD(HOUR, 1, SYSUTCDATETIME())), \
             ({}, DATEADD(HOUR, 2, SYSUTCDATETIME())), \
             ({}, DATEADD(HOUR, 3, SYSUTCDATETIME()))",
            after + 1,
            after + 2,
            after + 3
        ));
    }
}

#[cfg(feature = "oracle")]
impl BatchEngine for Oracle {
    const SERVICE: LiveService = LiveService::Oracle;
    const TRACKS_CURSOR: bool = true;
    const ID_COLUMN: &'static str = "id";

    /// Seed `(ID NUMBER PK, UPDATED_AT TIMESTAMP)` with one row per id.
    fn seed(rows: i64) -> SeededTable {
        let t = OracleTable::create(
            "ora_qa11",
            "id NUMBER(10) PRIMARY KEY, updated_at TIMESTAMP(6) NOT NULL",
        );
        ora_exec(&format!(
            "INSERT INTO {} SELECT LEVEL, TIMESTAMP '2024-01-01 00:00:00' + NUMTODSINTERVAL(LEVEL, 'SECOND') \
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
            .mode("incremental")
            .export_line("cursor_column: UPDATED_AT")
    }

    /// Key-range chunked Oracle rig on `ID`; the source table is named by the seed.
    fn chunked_rig(table: &str, export: &str, chunk: i64, workers: usize) -> Rig {
        chunked(
            Rig::oracle_batch(table).export_named(export),
            "ID",
            chunk,
            workers,
        )
    }

    /// Count the table's rows.
    fn source_rows(table: &str) -> i64 {
        ora_text_rows(&format!("SELECT TO_CHAR(COUNT(*)) FROM {table}"))
            .first()
            .and_then(|r| r.first().cloned().flatten())
            .and_then(|n| n.parse().ok())
            .expect("COUNT returns a number")
    }

    /// Append the next three ids one to three seconds past the seeded cursor.
    fn insert_late(table: &str, after: i64) {
        ora_exec(&format!(
            "INSERT INTO {table} SELECT LEVEL + {after}, TIMESTAMP '2024-01-01 00:00:00' + NUMTODSINTERVAL(LEVEL + {after}, 'SECOND') \
             FROM dual CONNECT BY LEVEL <= 3"
        ));
    }
}

impl BatchEngine for Mongo {
    const SERVICE: LiveService = LiveService::Mongo;
    const TRACKS_CURSOR: bool = false;
    const ID_COLUMN: &'static str = "_id";
    const PAGE: Option<i64> = Some(MONGO_PAGE);

    /// Seed collection `t` of a fresh database with ids 1..=rows; the database is the table name.
    fn seed(rows: i64) -> SeededTable {
        require_alive(LiveService::DuckDb);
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
        Rig::mongo_batch("t")
            .export_named(export)
            .source_url(&MongoTest::url(MONGO_PORT, table))
            .mongo(&format!("page_size: {MONGO_PAGE}"))
            .duckdb_oracle()
    }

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

    /// Count the documents of `t`.
    fn source_rows(table: &str) -> i64 {
        i64::try_from(MongoTest::connect(MONGO_PORT, table).count("t")).expect("a small count")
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

const MONGO_PORT: u16 = 27017;
const MONGO_PAGE: i64 = 3;

/// The ledger's `na:` reason for an engine's cell at a boundary and runner: the hook cannot fire there, or the runner does not exist for the engine.
fn ledger_na(kind: SourceType, runner: BatchRunner, b: Boundary) -> Option<String> {
    let doc: serde_yaml_ng::Value =
        serde_yaml_ng::from_str(LEDGER).expect("docs/resilience-matrix.yaml parses");
    let id = format!("batch_crash_{}", b.hook());
    let row = doc["scenarios"]
        .as_sequence()
        .and_then(|rows| rows.iter().find(|r| r["id"].as_str() == Some(&id)))
        .unwrap_or_else(|| panic!("docs/resilience-matrix.yaml has no row `{id}`"));
    let cell = match runner {
        BatchRunner::Single => &row[kind.label()],
        BatchRunner::ChunkedSequential | BatchRunner::ChunkedParallel => {
            &row["runners"][runner.label()][kind.label()]
        }
    };
    cell["na"].as_str().map(str::to_string)
}

/// Whether two strings are byte-equal, usable in a const assertion.
const fn same(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

/// Rows per chunk of a chunked cell.
const CHUNK: i64 = 3;
/// Workers of a parallel chunked cell.
const WORKERS: usize = 2;

/// One engine's live cell: its seeded table, the rig that exports it under one runner and the export's name.
struct LiveStand<E: BatchEngine> {
    runner: BatchRunner,
    table: Option<SeededTable>,
    rig: Option<Rig>,
    export: String,
    engine: PhantomData<E>,
}

impl<E: BatchEngine> LiveStand<E> {
    /// A cell on a live `E` under `runner` with nothing seeded yet.
    fn new(runner: BatchRunner) -> Self {
        require_alive(E::SERVICE);
        Self {
            runner,
            table: None,
            rig: None,
            export: unique_name("qa11"),
            engine: PhantomData,
        }
    }

    /// Whether this cell exports in key-range chunks.
    fn chunked(&self) -> bool {
        match self.runner {
            BatchRunner::Single => false,
            BatchRunner::ChunkedSequential | BatchRunner::ChunkedParallel => true,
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

impl<E: BatchEngine> Stand for LiveStand<E> {
    type Dest = DiskDestination;

    /// Whether this engine keeps a cursor under this runner: a chunked run keeps none.
    fn tracks_cursor(&self) -> bool {
        E::TRACKS_CURSOR && !self.chunked()
    }

    /// The engine's page size, or the chunk where the runner chunks.
    fn page_size(&self) -> Option<i64> {
        if self.chunked() { Some(CHUNK) } else { E::PAGE }
    }

    /// One unit in flight, or every unit under the parallel runner: its workers finish before the run's own boundaries.
    fn in_flight(&self) -> usize {
        match self.runner {
            BatchRunner::Single | BatchRunner::ChunkedSequential => 1,
            BatchRunner::ChunkedParallel => self.parts_for(self.source_rows()),
        }
    }

    /// The parallel runner reports its failed workers in a failed-run manifest, stamped and as `manifest.json`.
    fn failed_run_manifest_files(&self) -> usize {
        match self.runner {
            BatchRunner::Single | BatchRunner::ChunkedSequential => 0,
            BatchRunner::ChunkedParallel => 2,
        }
    }

    /// Seed the table and build the rig.
    fn seed(&mut self, rows: i64) {
        let table = E::seed(rows);
        self.rig = Some(match self.runner {
            BatchRunner::Single => E::rig(&table.name, &self.export),
            BatchRunner::ChunkedSequential => E::chunked_rig(&table.name, &self.export, CHUNK, 1),
            BatchRunner::ChunkedParallel => {
                E::chunked_rig(&table.name, &self.export, CHUNK, WORKERS)
            }
        });
        self.table = Some(table);
    }

    /// Count at the source.
    fn source_rows(&self) -> i64 {
        E::source_rows(self.table())
    }

    /// Grow the source past the stored cursor.
    fn insert_late(&self, after: i64) {
        E::insert_late(self.table(), after);
    }

    /// Run with the hook injected; it must die there.
    fn crash_at(&self, b: Boundary) {
        let out = self
            .rig()
            .run_args_env(&["--export", &self.export], &[(PANIC_ENV, b.hook())]);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success(),
            "rivet run with {PANIC_ENV}={} must exit non-zero; stderr:\n{stderr}",
            b.hook()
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

    /// Parts a full export of `rows` rows writes: one per chunk where the runner chunks.
    fn parts_for(&self, rows: i64) -> usize {
        if self.chunked() {
            usize::try_from((rows + CHUNK - 1) / CHUNK).expect("a positive chunk count")
        } else {
            E::parts(rows)
        }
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
        DiskDestination::of(self.rig().out_dir(), E::ID_COLUMN)
    }
}

/// A non-applicable cell of a runner the engine has: the hook must not fire, and the run succeeds.
fn hook_stays_silent<E: BatchEngine>(runner: BatchRunner, b: Boundary, why: &str) {
    let mut stand = LiveStand::<E>::new(runner);
    stand.seed(3);
    let out = stand
        .rig()
        .run_args_env(&["--export", &stand.export], &[(PANIC_ENV, b.hook())]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success() && !stderr.contains(INJECTED),
        "the ledger's na for {} says the hook cannot fire ({why}): the run must succeed without the injection; stderr:\n{stderr}",
        b.hook()
    );
}

/// Whether the engine has the runner: every SQL engine has all three, a document store only the single export.
fn engine_has_runner(kind: SourceType, runner: BatchRunner) -> bool {
    match (kind, runner) {
        (_, BatchRunner::Single) => true,
        (
            SourceType::Postgres | SourceType::Mysql | SourceType::Mssql | SourceType::Oracle,
            BatchRunner::ChunkedSequential | BatchRunner::ChunkedParallel,
        ) => true,
        (SourceType::Mongo, BatchRunner::ChunkedSequential | BatchRunner::ChunkedParallel) => false,
    }
}

/// A non-applicable chunked cell: the engine has no such runner, so the config is refused before the hook can fire.
fn runner_is_refused<E: BatchEngine>(runner: BatchRunner, b: Boundary, why: &str) {
    let mut stand = LiveStand::<E>::new(runner);
    let table = E::seed(3);
    let workers = if runner == BatchRunner::ChunkedParallel {
        WORKERS
    } else {
        1
    };
    stand.rig = Some(E::chunked_rig(&table.name, &stand.export, CHUNK, workers));
    let out = stand
        .rig()
        .run_args_env(&["--export", &stand.export], &[(PANIC_ENV, b.hook())]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success() && !stderr.contains(INJECTED),
        "the ledger's na for {} under {} says the engine has no such runner ({why}): the run must be refused before the hook; stderr:\n{stderr}",
        b.hook(),
        runner.label()
    );
    assert_eq!(
        stand.destination().parts(),
        0,
        "a refused run writes no part"
    );
}

/// The boundary a phase is graded at: one arm per `UnitPhase`, so a phase without a boundary does not compile.
fn boundary_of(phase: UnitPhase) -> Boundary {
    match phase {
        UnitPhase::SourceRead => Boundary::SourceRead,
        UnitPhase::FileWrite => Boundary::FileWrite,
        UnitPhase::ManifestUpdate => Boundary::ManifestUpdate,
        UnitPhase::CursorCommit => Boundary::CursorCommit,
    }
}

/// One live cell: the refusal or silent check where the ledger marks it `na:`, else the phase's body.
fn run_cell<E: BatchEngine>(phase: UnitPhase, runner: BatchRunner, kind: SourceType) {
    let boundary = boundary_of(phase);
    println!(
        "guarantees at stake in this cell: {:?}",
        boundary.guarantees()
    );
    match ledger_na(kind, runner, boundary) {
        Some(why) if engine_has_runner(kind, runner) => {
            hook_stays_silent::<E>(runner, boundary, &why);
        }
        Some(why) => runner_is_refused::<E>(runner, boundary, &why),
        None => boundary.grade(&mut LiveStand::<E>::new(runner)),
    }
}

/// A cell of the generated matrix: its phase, runner and engine.
pub type Cell = (UnitPhase, BatchRunner, SourceType);

/// The phase axis: one module per `UnitPhase` row of the product's table, each unfolding the runner axis.
macro_rules! cells_of_phase {
    ([] $($(#[$doc:meta])* $variant:ident => $phase:ident, parks: $parks:literal;)+) => {
        $(
            pub mod $phase {
                use super::*;

                rivet::for_each_batch_runner!(cells_of_runner, $variant);

                /// Every cell of this phase.
                pub fn cells() -> Vec<Cell> {
                    let mut out = Vec::new();
                    rivet::for_each_batch_runner!(runner_cells_into, out);
                    out
                }
            }
        )+

        /// Every generated cell.
        pub fn all_cells() -> Vec<Cell> {
            let mut out = Vec::new();
            $(out.extend($phase::cells());)+
            out
        }
    };
}

/// The runner axis: one module per `BatchRunner` row of the product's table, each unfolding the engine axis.
macro_rules! cells_of_runner {
    ([$variant:ident] $($(#[$doc:meta])* $runner_variant:ident => $runner:ident;)+) => {
        $(
            pub mod $runner {
                use super::*;

                engine_cells!(
                    UnitPhase::$variant, BatchRunner::$runner_variant;
                    postgres: Postgres, "live: requires docker compose stand";
                    mysql: Mysql, "live: requires docker compose stand";
                    mssql: Mssql, "live: requires docker compose stand";
                    #[cfg(feature = "oracle")]
                    oracle: Oracle, "live: requires docker compose oracle";
                    mongo: Mongo, "live: requires docker compose up -d mongo";
                );
            }
        )+
    };
}

/// Push every runner module's cells of a phase module into `$out`.
macro_rules! runner_cells_into {
    ([$out:ident] $($(#[$doc:meta])* $runner_variant:ident => $runner:ident;)+) => {
        $($out.extend($runner::cells());)+
    };
}

/// The engine axis: one `#[test]` per `SourceType` for a phase and runner; the list below feeds both the exhaustive match and the tests, and becomes `SourceType::ALL` when that list lands.
macro_rules! engine_cells {
    ($phase:expr, $runner:expr; $($(#[cfg($($gate:tt)*)])? $test:ident: $kind:ident, $why:literal;)+) => {
        fn cell(kind: SourceType) {
            match kind {
                $(
                    $(#[cfg($($gate)*)])?
                    SourceType::$kind => run_cell::<$kind>($phase, $runner, kind),
                    $(#[cfg(not($($gate)*))] SourceType::$kind => engine_not_built(),)?
                )+
            }
        }

        /// Every cell of this phase and runner.
        pub fn cells() -> Vec<Cell> {
            vec![$(
                $(#[cfg($($gate)*)])?
                ($phase, $runner, SourceType::$kind),
            )+]
        }

        $(
            $(#[cfg($($gate)*)])?
            const _: () = assert!(
                same(stringify!($test), SourceType::$kind.label()),
                "a cell's test name is its engine's label"
            );

            $(#[cfg($($gate)*)])?
            #[test]
            #[ignore = $why]
            fn $test() {
                cell(SourceType::$kind)
            }
        )+
    };
}

/// The cell of an engine this build leaves out; no `#[test]` reaches it, and it is unused when every engine is built.
#[allow(dead_code)]
fn engine_not_built() {
    panic!("this engine's feature is not compiled into the test build");
}

rivet::for_each_unit_phase!(cells_of_phase);

/// The engines the cells unfold over, as the generated cells carry them.
fn engines() -> Vec<SourceType> {
    let mut out: Vec<SourceType> = Vec::new();
    for (_, _, kind) in all_cells() {
        if !out.contains(&kind) {
            out.push(kind);
        }
    }
    out
}

/// Every phase, runner and engine has exactly one generated cell, and the graded ones are those the ledger does not mark `na:`.
#[test]
fn the_generated_cells_are_the_phase_runner_engine_product() {
    let cells = all_cells();
    let engines = engines();
    assert_eq!(
        cells.len(),
        UnitPhase::ALL.len() * BatchRunner::ALL.len() * engines.len(),
        "|UnitPhase| x |BatchRunner| x |engines| cells are generated: {cells:?}"
    );
    for &phase in UnitPhase::ALL {
        for &runner in BatchRunner::ALL {
            for &kind in &engines {
                let hits = cells
                    .iter()
                    .filter(|c| **c == (phase, runner, kind))
                    .count();
                assert_eq!(hits, 1, "cell {phase:?} x {runner:?} x {kind:?}");
            }
        }
    }
}

/// The cells that run a body are the product minus the ledger's `na:` cells; every `na:` names a real cell.
#[test]
fn the_graded_cells_are_the_product_minus_the_ledger_na() {
    let cells = all_cells();
    let na = cells
        .iter()
        .filter(|(phase, runner, kind)| ledger_na(*kind, *runner, boundary_of(*phase)).is_some())
        .count();
    let graded = cells.len() - na;
    assert!(graded > 0, "at least one cell grades a body");
    assert_eq!(
        graded + na,
        UnitPhase::ALL.len() * BatchRunner::ALL.len() * engines().len(),
        "graded + na is the product"
    );
}
