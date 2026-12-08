//! Batch crash-point cells: one shared body per boundary (crate `rivet-scenarios`), one `#[test]` per SourceType.
//!
//! Each body declares the guarantees it holds on its own `Scenario` impl; the ledgers cite those ids.
//!
//! Module path `resilience_batch_crash::<boundary>::<engine>`. The engine axis is `SourceType`, matched
//! exhaustively in `boundary_cells!`; a new engine is one adapter plus one row in its engine list.

use crate::common::*;
use mysql::prelude::Queryable;
use rivet::config::SourceType;
use rivet_scenarios::{
    AfterCursorCommit, AfterFileWrite, AfterManifestUpdate, AfterSourceRead, Boundary, Guarantee,
    Scenario, Stand,
};
use std::marker::PhantomData;

const PANIC_ENV: &str = "RIVET_TEST_PANIC_AT";
const INJECTED: &str = "rivet test-hook: injected";

/// A (engine, boundary) cell that cannot fire its hook, with the reason it is accepted.
pub struct Exception {
    pub engine: SourceType,
    pub boundary: Boundary,
    pub reason: &'static str,
    pub date: &'static str,
    pub closing_issue: &'static str,
}

/// Every non-applicable cell of the boundary matrix; the cell asserts the hook stays silent.
pub const EXCEPTIONS: &[Exception] = &[Exception {
    engine: SourceType::Mongo,
    boundary: Boundary::SourceRead,
    reason: "keyset full export has no source-read hook point",
    date: "2026-12-08",
    closing_issue: "none filed (owner to file)",
}];

/// Engine adapter: how to seed a fixture, build its batch rig, read the destination and grow the source.
pub trait BatchEngine {
    const KIND: SourceType;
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
    /// Rows the first part holds, which a crash right after its write leaves orphaned.
    fn first_part_rows(rows: i64) -> i64 {
        rows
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
    const KIND: SourceType = SourceType::Postgres;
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
    const KIND: SourceType = SourceType::Mysql;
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
    const KIND: SourceType = SourceType::Mssql;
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
    const KIND: SourceType = SourceType::Oracle;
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
    const KIND: SourceType = SourceType::Mongo;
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

    /// One page.
    fn first_part_rows(rows: i64) -> i64 {
        rows.min(MONGO_PAGE)
    }
}

const MONGO_PORT: u16 = 27017;
const MONGO_PAGE: i64 = 3;

/// The exception naming this cell, if the cell is non-applicable.
fn exception_for<E: BatchEngine>(b: Boundary) -> Option<&'static Exception> {
    EXCEPTIONS
        .iter()
        .find(|x| x.engine == E::KIND && x.boundary == b)
}

/// One engine's live cell: its seeded table, the rig that exports it and the export's name.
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

    /// The engine's page size, where it pages.
    fn page_size(&self) -> Option<i64> {
        E::PAGE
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

    /// Parts a full export of `rows` rows writes.
    fn parts_for(&self, rows: i64) -> usize {
        E::parts(rows)
    }

    /// Rows of the first part.
    fn first_part_rows(&self, rows: i64) -> i64 {
        E::first_part_rows(rows)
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

/// A non-applicable cell: the hook must not fire, and the run succeeds.
fn hook_stays_silent<E: BatchEngine>(b: Boundary) {
    let ex = exception_for::<E>(b).expect("a silent cell has an exception");
    let mut stand = LiveStand::<E>::new();
    stand.seed(3);
    let out = stand
        .rig()
        .run_args_env(&["--export", &stand.export], &[(PANIC_ENV, b.hook())]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success() && !stderr.contains(INJECTED),
        "{:?} is excepted from {} ({}, {}, {}): the run must succeed without the injection; stderr:\n{stderr}",
        ex.engine,
        b.hook(),
        ex.reason,
        ex.date,
        ex.closing_issue
    );
}

/// One live cell: the exception's silent check where the cell is excepted, else the scenario's body.
fn run_cell<E: BatchEngine, S: Scenario>() {
    if exception_for::<E>(S::BOUNDARY).is_some() {
        return hook_stays_silent::<E>(S::BOUNDARY);
    }
    S::check(&mut LiveStand::<E>::new());
}

/// One `#[test]` per SourceType for a boundary body, which declares the guarantees it holds; the engine list below feeds both the exhaustive match and the tests.
macro_rules! boundary_cells {
    ($scenario:ident, $body:ident) => {
        pub mod $scenario {
            use super::*;

            /// Guarantees this boundary's body holds, declared on the body itself.
            pub const HOLDS: &[Guarantee] = <$body as Scenario>::GUARANTEES;

            boundary_cells!(@engines $body;
                postgres: Postgres, "live: requires docker compose stand";
                mysql: Mysql, "live: requires docker compose stand";
                mssql: Mssql, "live: requires docker compose stand";
                #[cfg(feature = "oracle")]
                oracle: Oracle, "live: requires docker compose oracle";
                mongo: Mongo, "live: requires docker compose up -d mongo";
            );
        }
    };
    (@engines $body:ident; $($(#[cfg($($gate:tt)*)])? $test:ident: $kind:ident, $why:literal;)+) => {
        fn cell(kind: SourceType) -> fn() {
            println!("guarantees at stake in this cell: {HOLDS:?}");
            match kind {
                $(
                    $(#[cfg($($gate)*)])?
                    SourceType::$kind => run_cell::<$kind, $body>,
                    $(#[cfg(not($($gate)*))] SourceType::$kind => engine_not_built,)?
                )+
            }
        }

        $(
            $(#[cfg($($gate)*)])?
            #[test]
            #[ignore = $why]
            fn $test() {
                cell(SourceType::$kind)()
            }
        )+
    };
}

/// The cell of an engine this build leaves out; no `#[test]` reaches it, and it is unused when every engine is built.
#[allow(dead_code)]
fn engine_not_built() {
    panic!("this engine's feature is not compiled into the test build");
}

boundary_cells!(after_source_read, AfterSourceRead);
boundary_cells!(after_file_write, AfterFileWrite);
boundary_cells!(after_manifest_update, AfterManifestUpdate);
boundary_cells!(after_cursor_commit, AfterCursorCommit);
