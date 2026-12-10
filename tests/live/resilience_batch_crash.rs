//! Batch crash-point cells: one shared body per boundary (crate `rivet-scenarios`), one `#[test]` per SourceType and state backend.
//!
//! Module path `resilience_batch_crash::<boundary>::<backend>::<engine>`; the engine axis is `SourceType` and the backend axis `StateBackend`, both matched exhaustively in `boundary_cells!` (tests/common/cells.rs).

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

impl SeededTable {
    /// The fixture's name: the table, or the database of a collection.
    pub fn name(&self) -> &str {
        &self.name
    }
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
        let vals: Vec<String> = (1..=rows)
            .map(|i| format!("({i}, DATEADD(SECOND, -{}, SYSUTCDATETIME()))", rows - i))
            .collect();
        for batch in vals.chunks(MSSQL_ROWS_PER_INSERT) {
            mssql_exec(&format!(
                "INSERT INTO {name} (id, updated_at) VALUES {}",
                batch.join(", ")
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
    const SERVICE: LiveService = LiveService::Oracle;
    const TRACKS_CURSOR: bool = true;
    const ID_COLUMN: &'static str = "ID";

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
const MSSQL_ROWS_PER_INSERT: usize = 1000;
const MONGO_PAGE: i64 = 3;

/// The ledger's `na:` reason for an engine's cell at a boundary: the hook cannot fire there.
fn ledger_na(kind: SourceType, b: Boundary) -> Option<String> {
    let doc: serde_yaml_ng::Value =
        serde_yaml_ng::from_str(LEDGER).expect("docs/resilience-matrix.yaml parses");
    let id = format!("batch_crash_{}", b.hook());
    let row = doc["scenarios"]
        .as_sequence()
        .and_then(|rows| rows.iter().find(|r| r["id"].as_str() == Some(&id)))
        .unwrap_or_else(|| panic!("docs/resilience-matrix.yaml has no row `{id}`"));
    row[kind.label()]["na"].as_str().map(str::to_string)
}

/// One engine's live cell: its seeded table, the rig that exports it and the export's name.
struct LiveStand<E: BatchEngine> {
    table: Option<SeededTable>,
    rig: Option<Rig>,
    export: String,
    state: StateCell,
    engine: PhantomData<E>,
}

impl<E: BatchEngine> LiveStand<E> {
    /// A cell on a live `E`, on the state `state` owns, with nothing seeded yet.
    fn new(state: StateCell) -> Self {
        require_alive(E::SERVICE);
        Self {
            table: None,
            rig: None,
            export: unique_name("qa11"),
            state,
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
        self.rig = Some(self.state.rig(E::rig(&table.name, &self.export)));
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
        self.state
            .db(&self.rig().config_path())
            .manifest_count(&self.export)
    }

    /// Run statuses of the export.
    fn run_statuses(&self) -> Vec<String> {
        self.state
            .db(&self.rig().config_path())
            .run_statuses(&self.export)
    }

    /// Stored cursor of the export.
    fn cursor(&self) -> Option<String> {
        self.state
            .db(&self.rig().config_path())
            .cursor_value(&self.export)
    }

    /// The rig's out dir.
    fn destination(&self) -> DiskDestination {
        DiskDestination::of(self.rig().out_dir(), E::ID_COLUMN)
    }
}

/// A non-applicable cell: the hook must not fire, and the run succeeds.
fn hook_stays_silent<E: BatchEngine>(b: Boundary, why: &str, state: StateCell) {
    let mut stand = LiveStand::<E>::new(state);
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

/// One live cell: the silent check where the ledger marks it `na:`, else the scenario's body.
fn run_cell<E: BatchEngine, S: Scenario>(kind: SourceType, state: StateCell) {
    match ledger_na(kind, S::BOUNDARY) {
        Some(why) => hook_stays_silent::<E>(S::BOUNDARY, &why, state),
        None => S::check(&mut LiveStand::<E>::new(state)),
    }
}

boundary_cells!(after_source_read, AfterSourceRead);
boundary_cells!(after_file_write, AfterFileWrite);
boundary_cells!(after_manifest_update, AfterManifestUpdate);
boundary_cells!(after_cursor_commit, AfterCursorCommit);
