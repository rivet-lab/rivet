//! Batch crash-point cells: one body per `UnitPhase` (crate `rivet-scenarios`), one `#[test]` per runner, unfolded from `UnitPhase::ALL` by `for_each_unit_phase!`.
//!
//! Module path `resilience_batch_crash::<hook>::<runner>`; the runner axis is `runner_cells!`, one entry per `SourceType` (matched exhaustively) with the runners it drives, every `BatchRunner` of the product among them.

use crate::common::*;
use mysql::prelude::Queryable;
use rivet::config::SourceType;
use rivet::for_each_unit_phase;
use rivet::pipeline::BatchRunner;
use rivet_scenarios::leftover;
use rivet_scenarios::{Destination, Row, Stand, UnitPhase, grade, guarantees};
use std::marker::PhantomData;

const PANIC_ENV: &str = "RIVET_TEST_PANIC_AT";
const INJECTED: &str = "rivet test-hook: injected";
const LEDGER: &str = include_str!("../../docs/resilience-matrix.yaml");

/// Engine adapter: how to seed a fixture, build its batch rig, read the destination and grow the source.
pub trait BatchEngine {
    const SERVICE: LiveService;
    /// The ledger key and test name of this runner.
    const RUNNER: &'static str;
    /// The product runner this adapter drives.
    const KIND: BatchRunner = BatchRunner::Single;
    /// Whether an incremental run stores a cursor the cells can assert on.
    const TRACKS_CURSOR: bool;
    /// Name of the integer id column in the delivered parquet.
    const ID_COLUMN: &'static str;
    /// DuckDB expression over the delivered parquet that reads the `v` value of a row.
    const VALUE_EXPR: &'static str = "v";
    /// Rows per page where the engine exports by pages.
    const PAGE: Option<i64> = None;
    /// Seed `rows` rows with ids 1..=rows, the value `row<id>` and an updated_at column ascending in id.
    fn seed(rows: i64) -> SeededTable;
    /// Rig that exports `table` as `export`.
    fn rig(table: &str, export: &str) -> Rig;
    /// Rows the source table holds, counted at the source.
    fn source_rows(table: &str) -> i64;
    /// Every `(id, v)` row the source table holds, read through the engine's client.
    fn source_values(table: &str) -> Vec<Row>;
    /// Insert ids `after + 1..=after + 3` with updated_at past the seeded cursor.
    fn insert_late(table: &str, after: i64);
    /// Parts one full export of `rows` rows writes.
    fn parts(_rows: i64) -> usize {
        1
    }
}

/// An engine that exports in key-range chunks, or the config its refusal is graded on.
pub trait ChunkedSource: BatchEngine {
    /// Rig that exports `table` as `export` in key-range chunks of `chunk` rows over `workers` workers.
    fn chunked_rig(table: &str, export: &str, chunk: i64, workers: usize) -> Rig;
}

/// Rows per chunk of a chunked cell.
const CHUNK: i64 = 3;
/// Workers of a parallel chunked cell.
const WORKERS: usize = 2;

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
pub struct MongoKeyset;
pub struct MongoSingle;

impl BatchEngine for Postgres {
    const SERVICE: LiveService = LiveService::Postgres;
    const RUNNER: &'static str = "postgres";
    const TRACKS_CURSOR: bool = true;
    const ID_COLUMN: &'static str = "id";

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
            .mode("incremental")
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

impl BatchEngine for Mysql {
    const SERVICE: LiveService = LiveService::Mysql;
    const RUNNER: &'static str = "mysql";
    const TRACKS_CURSOR: bool = true;
    const ID_COLUMN: &'static str = "id";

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
            .mode("incremental")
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

impl BatchEngine for Mssql {
    const SERVICE: LiveService = LiveService::Mssql;
    const RUNNER: &'static str = "mssql";
    const TRACKS_CURSOR: bool = true;
    const ID_COLUMN: &'static str = "id";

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
            .mode("incremental")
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
impl BatchEngine for Oracle {
    const SERVICE: LiveService = LiveService::Oracle;
    const RUNNER: &'static str = "oracle";
    const TRACKS_CURSOR: bool = true;
    const ID_COLUMN: &'static str = "id";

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
            .mode("incremental")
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

impl ChunkedSource for Postgres {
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

impl ChunkedSource for Mysql {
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

impl ChunkedSource for Mssql {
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
impl ChunkedSource for Oracle {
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

impl ChunkedSource for MongoKeyset {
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

/// The chunked adapters of an engine: its sequential and parallel runners, over the engine's own seed, reads and chunked rig.
macro_rules! chunked_adapters {
    ($($(#[cfg($($gate:tt)*)])? $base:ident => $seq:ident $seq_name:literal, $par:ident $par_name:literal;)+) => {
        $(
            $(#[cfg($($gate)*)])?
            chunked_adapters!(@adapter $base, $seq, $seq_name, ChunkedSequential, 1);
            $(#[cfg($($gate)*)])?
            chunked_adapters!(@adapter $base, $par, $par_name, ChunkedParallel, WORKERS);
        )+
    };
    (@adapter $base:ident, $adapter:ident, $name:literal, $kind:ident, $workers:expr) => {
        pub struct $adapter;

        impl BatchEngine for $adapter {
            const SERVICE: LiveService = <$base as BatchEngine>::SERVICE;
            const RUNNER: &'static str = $name;
            const KIND: BatchRunner = BatchRunner::$kind;
            const TRACKS_CURSOR: bool = false;
            const ID_COLUMN: &'static str = <$base as BatchEngine>::ID_COLUMN;
            const VALUE_EXPR: &'static str = <$base as BatchEngine>::VALUE_EXPR;
            const PAGE: Option<i64> = Some(CHUNK);

            /// The base engine's fixture.
            fn seed(rows: i64) -> SeededTable {
                <$base as BatchEngine>::seed(rows)
            }

            /// The base engine's chunked rig.
            fn rig(table: &str, export: &str) -> Rig {
                <$base as ChunkedSource>::chunked_rig(table, export, CHUNK, $workers)
            }

            /// Count at the base engine's source.
            fn source_rows(table: &str) -> i64 {
                <$base as BatchEngine>::source_rows(table)
            }

            /// Read the base engine's source.
            fn source_values(table: &str) -> Vec<Row> {
                <$base as BatchEngine>::source_values(table)
            }

            /// Grow the base engine's source.
            fn insert_late(table: &str, after: i64) {
                <$base as BatchEngine>::insert_late(table, after);
            }

            /// One part per chunk.
            fn parts(rows: i64) -> usize {
                usize::try_from((rows + CHUNK - 1) / CHUNK).expect("a positive chunk count")
            }
        }
    };
}

chunked_adapters! {
    Postgres => PostgresChunkedSequential "postgres_chunked_sequential", PostgresChunkedParallel "postgres_chunked_parallel";
    Mysql => MysqlChunkedSequential "mysql_chunked_sequential", MysqlChunkedParallel "mysql_chunked_parallel";
    Mssql => MssqlChunkedSequential "mssql_chunked_sequential", MssqlChunkedParallel "mssql_chunked_parallel";
    #[cfg(feature = "oracle")]
    Oracle => OracleChunkedSequential "oracle_chunked_sequential", OracleChunkedParallel "oracle_chunked_parallel";
    MongoKeyset => MongoChunkedSequential "mongo_chunked_sequential", MongoChunkedParallel "mongo_chunked_parallel";
}

/// The rig both Mongo runners share: full export of `t` in the database `table`, read back through DuckDB.
fn mongo_rig(table: &str, export: &str) -> Rig {
    Rig::mongo_batch("t")
        .export_named(export)
        .source_url(&MongoTest::url(MONGO_PORT, table))
        .duckdb_oracle()
}

impl BatchEngine for MongoKeyset {
    const SERVICE: LiveService = LiveService::Mongo;
    const RUNNER: &'static str = "mongo";
    const TRACKS_CURSOR: bool = false;
    const ID_COLUMN: &'static str = "_id";
    const VALUE_EXPR: &'static str = "json_extract_string(document, '$.v')";
    const PAGE: Option<i64> = Some(MONGO_PAGE);

    /// Seed collection `t` of a fresh database with `{_id, v: "row<id>"}`; the database is the table name.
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

impl BatchEngine for MongoSingle {
    const SERVICE: LiveService = LiveService::Mongo;
    const RUNNER: &'static str = "mongo_single";
    const TRACKS_CURSOR: bool = false;
    const ID_COLUMN: &'static str = "_id";
    const VALUE_EXPR: &'static str = MongoKeyset::VALUE_EXPR;

    /// The collection the keyset runner seeds.
    fn seed(rows: i64) -> SeededTable {
        MongoKeyset::seed(rows)
    }

    /// Full export of `t` with no `page_size`: the single-runner snapshot, one part.
    fn rig(table: &str, export: &str) -> Rig {
        mongo_rig(table, export)
    }

    /// Count the documents of `t`.
    fn source_rows(table: &str) -> i64 {
        MongoKeyset::source_rows(table)
    }

    /// Every `(_id, v)` pair of `t`.
    fn source_values(table: &str) -> Vec<Row> {
        MongoKeyset::source_values(table)
    }

    /// Append the next three ids into `t`.
    fn insert_late(table: &str, after: i64) {
        MongoKeyset::insert_late(table, after);
    }
}

const MONGO_PORT: u16 = 27017;
const MONGO_PAGE: i64 = 3;

/// The `(id, v)` pair of an `id|v` text row.
fn pair_of(text: &str) -> Row {
    let (id, v) = text.split_once('|').expect("an `id|v` row");
    (id.trim().parse().expect("an integer id"), v.to_string())
}

/// The ledger row of a phase, `batch_crash_<hook>`.
fn ledger_row(phase: UnitPhase) -> serde_yaml_ng::Value {
    let doc: serde_yaml_ng::Value =
        serde_yaml_ng::from_str(LEDGER).expect("docs/resilience-matrix.yaml parses");
    let id = format!("batch_crash_{}", phase.hook());
    doc["scenarios"]
        .as_sequence()
        .and_then(|rows| rows.iter().find(|r| r["id"].as_str() == Some(&id)))
        .cloned()
        .unwrap_or_else(|| panic!("docs/resilience-matrix.yaml has no row `{id}`"))
}

/// A runner's cell at a phase in the ledger.
enum LedgerCell {
    /// A body grades the phase.
    Graded,
    /// The runner never reaches the hook, for this reason.
    Na(String),
    /// Absent: the capability seam refuses the runner on its engine, so the cell is derived.
    Derived,
}

/// The ledger's cell for a runner at a phase.
fn ledger_cell(runner: &str, phase: UnitPhase) -> LedgerCell {
    let row = ledger_row(phase);
    let cell = if row[runner].is_null() {
        &row["runners"][runner]
    } else {
        &row[runner]
    };
    if cell.is_null() {
        return LedgerCell::Derived;
    }
    cell["na"]
        .as_str()
        .map_or(LedgerCell::Graded, |why| LedgerCell::Na(why.to_string()))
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

/// One runner's live cell: its seeded table, the rig that exports it and the export's name.
struct LiveStand<E: BatchEngine> {
    table: Option<SeededTable>,
    rig: Option<Rig>,
    export: String,
    engine: PhantomData<E>,
}

impl<E: BatchEngine> LiveStand<E> {
    /// A cell on a live `E` with nothing seeded yet.
    fn new() -> Self {
        require_alive(E::SERVICE);
        Self {
            table: None,
            rig: None,
            export: unique_name("qa11"),
            engine: PhantomData,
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

    /// Whether this engine keeps a cursor.
    fn tracks_cursor(&self) -> bool {
        E::TRACKS_CURSOR
    }

    /// The engine's page size, or the chunk where the runner chunks.
    fn page_size(&self) -> Option<i64> {
        E::PAGE
    }

    /// One unit in flight, or every unit under the parallel runner: its workers finish before the run's own phases.
    fn in_flight(&self) -> usize {
        match E::KIND {
            BatchRunner::Single | BatchRunner::ChunkedSequential => 1,
            BatchRunner::ChunkedParallel => self.parts_for(self.source_rows()),
            BatchRunner::ChunkedSequentialCheckpoint
            | BatchRunner::ChunkedParallelCheckpoint
            | BatchRunner::KeysetSequential
            | BatchRunner::KeysetParallel
            | BatchRunner::MongoParallel => {
                unreachable!("a runner without crash cells: its recovery cells grade it")
            }
        }
    }

    /// The failed-run manifest files of the runner under test.
    fn failed_run_manifest_files(&self) -> usize {
        leftover::failed_run_manifest_files(E::KIND).unwrap_or_else(|| {
            unreachable!("a runner without crash cells: its recovery cells grade it")
        })
    }

    /// Seed the table and build the rig.
    fn seed(&mut self, rows: i64) {
        let table = E::seed(rows);
        self.rig = Some(E::rig(&table.name, &self.export));
        self.table = Some(table);
    }

    /// Count at the source.
    fn source_rows(&self) -> i64 {
        E::source_rows(self.table())
    }

    /// Read every row at the source.
    fn source_values(&self) -> Vec<Row> {
        E::source_values(self.table())
    }

    /// Grow the source past the stored cursor.
    fn insert_late(&self, after: i64) {
        E::insert_late(self.table(), after);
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
        E::parts(rows)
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
        DiskDestination::of(self.rig().out_dir(), E::ID_COLUMN, E::VALUE_EXPR)
    }
}

/// A runner that never reaches a phase: the hook must not fire, and the run succeeds.
fn hook_stays_silent<E: BatchEngine>(phase: UnitPhase, why: &str) {
    let mut stand = LiveStand::<E>::new();
    stand.seed(3);
    let out = stand
        .rig()
        .run_args_env(&["--export", &stand.export], &[(PANIC_ENV, phase.hook())]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success() && !stderr.contains(INJECTED),
        "the ledger's na for {} on {} says the hook cannot fire ({why}): the run must succeed without the injection; stderr:\n{stderr}",
        phase.hook(),
        E::RUNNER
    );
}

/// A runner the engine lacks: the config is refused before the hook can fire, and the refused run writes no part.
fn runner_is_refused<E: BatchEngine>(phase: UnitPhase) {
    let mut stand = LiveStand::<E>::new();
    stand.seed(3);
    let out = stand
        .rig()
        .run_args_env(&["--export", &stand.export], &[(PANIC_ENV, phase.hook())]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.code() == Some(1)
            && stderr.contains("[RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED]")
            && !stderr.contains(INJECTED),
        "the capability seam refuses the runner for {} on {}: the run must be refused by RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED before the hook; stderr:\n{stderr}",
        phase.hook(),
        E::RUNNER
    );
    assert_eq!(
        stand.destination().parts(),
        0,
        "a refused run writes no part"
    );
}

/// One live cell: the refusal where the seam refuses the runner, the silent check where the ledger marks it `na:` at the phase, else the phase's body.
fn cell<E: BatchEngine>(phase: UnitPhase, kind: SourceType) {
    println!("guarantees at stake in this cell: {:?}", guarantees(phase));
    match (ledger_cell(E::RUNNER, phase), E::KIND.runs_on(kind)) {
        (LedgerCell::Na(why), true) => hook_stays_silent::<E>(phase, &why),
        (LedgerCell::Graded, true) => grade(phase, &mut LiveStand::<E>::new()),
        (LedgerCell::Derived, true) => panic!(
            "docs/resilience-matrix.yaml row `batch_crash_{}` has no cell for the runner `{}`, which the engine has",
            phase.hook(),
            E::RUNNER
        ),
        (LedgerCell::Graded | LedgerCell::Na(_) | LedgerCell::Derived, false) => {
            runner_is_refused::<E>(phase)
        }
    }
}

/// The phase callback of `for_each_unit_phase!`: one module per phase, with a `#[test]` per runner of `runner_cells!` and the phase's `cells()`.
macro_rules! phase_cells {
    ([$runners:tt] $($(#[doc = $doc:literal])* $variant:ident => $hook:ident, parks: $parks:literal;)+) => {
        $(
            pub mod $hook {
                use super::*;
                phase_cells!(@runners $variant, $runners);
            }
        )+

        /// Every `(phase, runner)` cell the unfolding generated.
        fn all_cells() -> Vec<(UnitPhase, &'static str)> {
            let mut out = Vec::new();
            $( out.extend($hook::cells().into_iter().map(|r| (UnitPhase::$variant, r))); )+
            out
        }
    };
    (@runners $variant:ident, {$($(#[cfg($($gate:tt)*)])? $kind:ident => $why:literal [$($test:ident: $adapter:ident),+ $(,)?];)+}) => {
        /// The runners of this phase's built cells.
        pub fn cells() -> Vec<&'static str> {
            let mut out = Vec::new();
            $(
                $(#[cfg($($gate)*)])?
                out.extend([$(stringify!($test)),+]);
            )+
            out
        }

        $(
            $(#[cfg($($gate)*)])?
            phase_cells!(@tests $variant, $kind, $why [$($test: $adapter),+]);
        )+
    };
    (@tests $variant:ident, $kind:ident, $why:literal [$($test:ident: $adapter:ident),+]) => {
        $(
            const _: () = assert!(
                same(stringify!($test), <$adapter as BatchEngine>::RUNNER),
                "a cell's test name is its runner's ledger key"
            );

            #[test]
            #[ignore = $why]
            fn $test() {
                cell::<$adapter>(UnitPhase::$variant, SourceType::$kind)
            }
        )+
    };
}

/// The runner axis: every `SourceType` once, with the runners it drives; the exhaustive matches refuse a new engine that has no entry.
macro_rules! runner_cells {
    ($($(#[cfg($($gate:tt)*)])? $kind:ident => $why:literal [$($test:ident: $adapter:ident),+ $(,)?];)+) => {
        /// The engines of the runner axis.
        const KINDS: &[SourceType] = &[$(SourceType::$kind),+];

        /// The runners that drive `kind`.
        fn runners_of(kind: SourceType) -> &'static [&'static str] {
            match kind {
                $(SourceType::$kind => &[$(stringify!($test)),+],)+
            }
        }

        /// The product runners the engine's adapters drive.
        fn kinds_of(kind: SourceType) -> Vec<BatchRunner> {
            match kind {
                $(SourceType::$kind => {
                    #[allow(unused_mut)]
                    let mut out = Vec::new();
                    $(#[cfg($($gate)*)])?
                    out.extend([$(<$adapter as BatchEngine>::KIND),+]);
                    out
                })+
            }
        }

        /// Whether this build compiles the engine's runners.
        fn is_built(kind: SourceType) -> bool {
            match kind {
                $(SourceType::$kind => $(cfg!($($gate)*) &&)? true,)+
            }
        }

        for_each_unit_phase!(phase_cells, {
            $($(#[cfg($($gate)*)])? $kind => $why [$($test: $adapter),+];)+
        });
    };
}

runner_cells! {
    Postgres => "live: requires docker compose stand" [postgres: Postgres, postgres_chunked_sequential: PostgresChunkedSequential, postgres_chunked_parallel: PostgresChunkedParallel];
    Mysql => "live: requires docker compose stand" [mysql: Mysql, mysql_chunked_sequential: MysqlChunkedSequential, mysql_chunked_parallel: MysqlChunkedParallel];
    Mssql => "live: requires docker compose stand" [mssql: Mssql, mssql_chunked_sequential: MssqlChunkedSequential, mssql_chunked_parallel: MssqlChunkedParallel];
    #[cfg(feature = "oracle")]
    Oracle => "live: requires docker compose oracle" [oracle: Oracle, oracle_chunked_sequential: OracleChunkedSequential, oracle_chunked_parallel: OracleChunkedParallel];
    Mongo => "live: requires docker compose up -d mongo" [mongo: MongoKeyset, mongo_single: MongoSingle, mongo_chunked_sequential: MongoChunkedSequential, mongo_chunked_parallel: MongoChunkedParallel];
}

/// The cells the unfolding generated are every phase by every built runner, and the ledger's `na:` cells are the ones no body grades.
#[test]
fn the_generated_cells_are_every_phase_by_every_runner_minus_the_ledger_na() {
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
        "the runner axis is exactly these runners; a runner dropped from or added to runner_cells! is a decision"
    );
    for kind in KINDS.iter().filter(|k| is_built(**k)) {
        for runner in BatchRunner::ALL.iter().filter(|r| r.has_crash_cells()) {
            assert!(
                kinds_of(*kind).contains(runner),
                "{kind:?} has no adapter for the product runner {runner:?}"
            );
        }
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
