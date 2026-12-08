//! Batch crash-point cells: one shared body per boundary, one `#[test]` per SourceType.
//!
//! Guarantees held at the four boundaries: no row silently skipped; no incomplete file at the destination;
//! at-least-once at the destination; cursor and manifest stay behind a crash after the write.
//!
//! Module path `resilience::<boundary>::<engine>`. The engine axis is `SourceType`, matched
//! exhaustively in `boundary_cells!`; a new engine is one adapter plus one arm there.

use crate::common::*;
use mysql::prelude::Queryable;
use rivet::config::SourceType;
use std::collections::BTreeSet;
use std::path::Path;

const PANIC_ENV: &str = "RIVET_TEST_PANIC_AT";
const INJECTED: &str = "rivet test-hook: injected";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Boundary {
    SourceRead,
    FileWrite,
    ManifestUpdate,
    CursorCommit,
}

impl Boundary {
    /// The `RIVET_TEST_PANIC_AT` value that fires this boundary.
    fn hook(self) -> &'static str {
        match self {
            Boundary::SourceRead => "after_source_read",
            Boundary::FileWrite => "after_file_write",
            Boundary::ManifestUpdate => "after_manifest_update",
            Boundary::CursorCommit => "after_cursor_commit",
        }
    }
}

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
    /// Seed `rows` rows with ids 1..=rows and an updated_at column ascending in id.
    fn seed(rows: i64) -> SeededTable;
    /// Rig that exports `table` as `export`.
    fn rig(table: &str, export: &str) -> Rig;
    /// Insert ids 7..=9 with updated_at past the seeded cursor.
    fn insert_late(table: &str);
    /// Distinct ids and physical rows the destination's success manifests declare.
    fn read_back(rig: &Rig) -> (BTreeSet<i64>, usize) {
        ids_and_rows(&rig.read_declared_parts())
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
pub struct Oracle;
pub struct Mongo;

impl BatchEngine for Postgres {
    const KIND: SourceType = SourceType::Postgres;
    const SERVICE: LiveService = LiveService::Postgres;
    const TRACKS_CURSOR: bool = true;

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

    /// Append ids 7..=9 one hour ahead.
    fn insert_late(table: &str) {
        pg_connect()
            .batch_execute(&format!(
                "INSERT INTO {table} (id, updated_at)
                 SELECT g, now() + (interval '1 hour') * g FROM generate_series(7, 9) g;"
            ))
            .unwrap();
    }
}

impl BatchEngine for Mysql {
    const KIND: SourceType = SourceType::Mysql;
    const SERVICE: LiveService = LiveService::Mysql;
    const TRACKS_CURSOR: bool = true;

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

    /// Append ids 7..=9 one to three hours ahead.
    fn insert_late(table: &str) {
        mysql_connect()
            .query_drop(format!(
                "INSERT INTO {table} (id, updated_at) VALUES \
                 (7, DATE_ADD(NOW(), INTERVAL 1 HOUR)), \
                 (8, DATE_ADD(NOW(), INTERVAL 2 HOUR)), \
                 (9, DATE_ADD(NOW(), INTERVAL 3 HOUR))"
            ))
            .expect("insert mysql late rows");
    }
}

impl BatchEngine for Mssql {
    const KIND: SourceType = SourceType::Mssql;
    const SERVICE: LiveService = LiveService::Mssql;
    const TRACKS_CURSOR: bool = true;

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

    /// Append ids 7..=9 one to three hours ahead.
    fn insert_late(table: &str) {
        mssql_exec(&format!(
            "INSERT INTO {table} (id, updated_at) VALUES \
             (7, DATEADD(HOUR, 1, SYSUTCDATETIME())), \
             (8, DATEADD(HOUR, 2, SYSUTCDATETIME())), \
             (9, DATEADD(HOUR, 3, SYSUTCDATETIME()))"
        ));
    }
}

impl BatchEngine for Oracle {
    const KIND: SourceType = SourceType::Oracle;
    const SERVICE: LiveService = LiveService::Oracle;
    const TRACKS_CURSOR: bool = true;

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

    /// Append ids 7..=9 one to three seconds past the seeded cursor.
    fn insert_late(table: &str) {
        ora_exec(&format!(
            "INSERT INTO {table} SELECT LEVEL + 6, TIMESTAMP '2024-01-01 00:00:00' + NUMTODSINTERVAL(LEVEL + 6, 'SECOND') \
             FROM dual CONNECT BY LEVEL <= 3"
        ));
    }
}

impl BatchEngine for Mongo {
    const KIND: SourceType = SourceType::Mongo;
    const SERVICE: LiveService = LiveService::Mongo;
    const TRACKS_CURSOR: bool = false;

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

    /// Keyset full export of `t` in the database `table`, 1000 per page, read back by DuckDB.
    fn rig(table: &str, export: &str) -> Rig {
        Rig::mongo_batch("t")
            .export_named(export)
            .source_url(&MongoTest::url(MONGO_PORT, table))
            .mongo("page_size: 1000")
            .duckdb_oracle()
    }

    /// Append ids 7..=9 into `t`.
    fn insert_late(table: &str) {
        MongoTest::connect(MONGO_PORT, table).seed_int_id_from("t", 7, 3);
    }

    /// Distinct `_id` values and rows DuckDB finds in the out dir.
    fn read_back(rig: &Rig) -> (BTreeSet<i64>, usize) {
        let v = duckdb_dir_parquet_i64(&rig.out_dir(), "_id");
        (v.iter().copied().collect(), v.len())
    }
}

const MONGO_PORT: u16 = 27017;

/// The exception naming this cell, if the cell is non-applicable.
fn exception_for<E: BatchEngine>(b: Boundary) -> Option<&'static Exception> {
    EXCEPTIONS
        .iter()
        .find(|x| x.engine == E::KIND && x.boundary == b)
}

/// Seed, build the rig and pick the export name for one cell.
fn setup<E: BatchEngine>(rows: i64, tag: &str) -> (SeededTable, Rig, String) {
    require_alive(E::SERVICE);
    let table = E::seed(rows);
    let export = unique_name(tag);
    let rig = E::rig(&table.name, &export);
    (table, rig, export)
}

/// Run rivet with the boundary's hook injected and assert it dies there.
fn crash_at(rig: &Rig, export: &str, b: Boundary) {
    let out = rig.run_args_env(&["--export", export], &[(PANIC_ENV, b.hook())]);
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

/// A recovery run with no injected hook must succeed.
fn recover(rig: &Rig, export: &str) {
    let rec = rig.run_args(&["--export", export]);
    assert!(
        rec.status.success(),
        "recovery run must succeed; stderr:\n{}",
        String::from_utf8_lossy(&rec.stderr)
    );
}

/// A non-applicable cell: the hook must not fire, and the run succeeds.
fn hook_stays_silent<E: BatchEngine>(b: Boundary) {
    let ex = exception_for::<E>(b).expect("a silent cell has an exception");
    let (_table, rig, export) = setup::<E>(3, "qa11_silent");
    let out = rig.run_args_env(&["--export", &export], &[(PANIC_ENV, b.hook())]);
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

/// Manifest rows the state db holds for the export.
fn manifest_rows(cfg: &Path, export: &str) -> i64 {
    rusqlite::Connection::open(cfg.parent().expect("config dir").join(".rivet_state.db"))
        .expect("open state db")
        .query_row(
            "SELECT COUNT(*) FROM file_log WHERE export_name = ?1",
            [export],
            |r| r.get(0),
        )
        .expect("count file_log rows")
}

/// Cursor value recorded for the export, asserted only where the engine tracks one.
fn assert_cursor_set<E: BatchEngine>(cfg: &Path, export: &str) -> Option<String> {
    let (_, cursor) = run_statuses_and_cursor(cfg, export);
    if E::TRACKS_CURSOR {
        assert!(cursor.is_some(), "the cursor must be stored");
    }
    cursor
}

/// Source drained, writer not finalised: no part, no manifest, no cursor, no success; recovery exports every row.
pub fn check_after_source_read<E: BatchEngine>() {
    if exception_for::<E>(Boundary::SourceRead).is_some() {
        return hook_stays_silent::<E>(Boundary::SourceRead);
    }
    let (_table, rig, export) = setup::<E>(10, "qa11_src");
    let cfg = rig.config_path();
    crash_at(&rig, &export, Boundary::SourceRead);
    assert!(
        files_with_extension(&rig.out_dir(), "parquet").is_empty(),
        "no part before the first write"
    );
    assert!(
        files_with_extension(&rig.out_dir(), "json").is_empty(),
        "no manifest before the first write"
    );
    let (runs, cursor) = run_statuses_and_cursor(&cfg, &export);
    assert_eq!(cursor, None, "the cursor must not advance");
    assert!(
        !runs.iter().any(|s| s == "success"),
        "no run may be recorded successful: {runs:?}"
    );
    recover(&rig, &export);
    assert_eq!(files_with_extension(&rig.out_dir(), "parquet").len(), 1);
    assert_cursor_set::<E>(&cfg, &export);
    let (ids, physical) = E::read_back(&rig);
    assert_eq!(ids, (1..=10).collect::<BTreeSet<i64>>());
    assert_eq!(physical, 10);
}

/// Part on disk, manifest and cursor absent, no success run; recovery re-exports at least once with no row lost and the manifest declares every id.
pub fn check_after_file_write<E: BatchEngine>() {
    if exception_for::<E>(Boundary::FileWrite).is_some() {
        return hook_stays_silent::<E>(Boundary::FileWrite);
    }
    let (_table, rig, export) = setup::<E>(8, "qa11_file");
    let cfg = rig.config_path();
    crash_at(&rig, &export, Boundary::FileWrite);
    assert_eq!(
        files_with_extension(&rig.out_dir(), "parquet").len(),
        1,
        "exactly one part on disk"
    );
    assert!(
        files_with_extension(&rig.out_dir(), "json").is_empty(),
        "after_file_write must leave manifest empty"
    );
    let (runs, cursor) = run_statuses_and_cursor(&cfg, &export);
    assert_eq!(cursor, None, "the cursor must not advance");
    assert!(
        !runs.iter().any(|s| s == "success"),
        "no run may be recorded successful: {runs:?}"
    );
    recover(&rig, &export);
    assert_eq!(manifest_rows(&cfg, &export), 1);
    assert_cursor_set::<E>(&cfg, &export);
    assert!(files_with_extension(&rig.out_dir(), "parquet").len() >= 2);
    let (ids, physical) = E::read_back(&rig);
    assert_eq!(
        ids,
        (1..=8).collect::<BTreeSet<i64>>(),
        "recovery must leave every source id (1..=8) at the destination"
    );
    assert!(
        physical >= 8,
        "at-least-once: physical destination rows ({physical}) must be >= source (8)"
    );
}

/// Part and manifest written, cursor not advanced; recovery re-exports the full source.
pub fn check_after_manifest_update<E: BatchEngine>() {
    if exception_for::<E>(Boundary::ManifestUpdate).is_some() {
        return hook_stays_silent::<E>(Boundary::ManifestUpdate);
    }
    let (_table, rig, export) = setup::<E>(7, "qa11_mani");
    let cfg = rig.config_path();
    crash_at(&rig, &export, Boundary::ManifestUpdate);
    assert_eq!(files_with_extension(&rig.out_dir(), "parquet").len(), 1);
    assert_eq!(manifest_rows(&cfg, &export), 1);
    assert_eq!(
        run_statuses_and_cursor(&cfg, &export).1,
        None,
        "the cursor must not advance"
    );
    recover(&rig, &export);
    assert_eq!(manifest_rows(&cfg, &export), 2);
    assert_cursor_set::<E>(&cfg, &export);
    let (ids, physical) = E::read_back(&rig);
    assert_eq!(ids, (1..=7).collect::<BTreeSet<i64>>());
    assert!(
        physical >= 7,
        "at-least-once: physical rows ({physical}) >= 7"
    );
}

/// Cursor advanced after the manifest: recovery exports nothing new and keeps the cursor; rows added past it are then reachable through the success manifests.
pub fn check_after_cursor_commit<E: BatchEngine>() {
    if exception_for::<E>(Boundary::CursorCommit).is_some() {
        return hook_stays_silent::<E>(Boundary::CursorCommit);
    }
    let (table, rig, export) = setup::<E>(6, "qa11_curs");
    let cfg = rig.config_path();
    crash_at(&rig, &export, Boundary::CursorCommit);
    assert_eq!(files_with_extension(&rig.out_dir(), "parquet").len(), 1);
    assert_eq!(manifest_rows(&cfg, &export), 1);
    let after_crash = assert_cursor_set::<E>(&cfg, &export);
    recover(&rig, &export);
    let parts = files_with_extension(&rig.out_dir(), "parquet").len();
    if E::TRACKS_CURSOR {
        assert_eq!(
            parts, 1,
            "a cursor past the write: recovery exports nothing new"
        );
    } else {
        assert!(
            parts >= 2,
            "no cursor kept: recovery re-exports the full source ({parts} parts)"
        );
    }
    assert_eq!(assert_cursor_set::<E>(&cfg, &export), after_crash);
    E::insert_late(&table.name);
    recover(&rig, &export);
    let (ids, _) = E::read_back(&rig);
    assert_eq!(
        ids,
        (1..=9).collect::<BTreeSet<i64>>(),
        "every row must be reachable via a Success manifest"
    );
}

/// One `#[test]` per SourceType for a boundary body; the match has no `_` arm, so a new engine must name its cell.
macro_rules! boundary_cells {
    ($scenario:ident, $body:ident) => {
        pub mod $scenario {
            use super::*;

            fn cell(kind: SourceType) -> fn() {
                match kind {
                    SourceType::Postgres => $body::<Postgres>,
                    SourceType::Mysql => $body::<Mysql>,
                    SourceType::Mssql => $body::<Mssql>,
                    SourceType::Oracle => $body::<Oracle>,
                    SourceType::Mongo => $body::<Mongo>,
                }
            }

            #[test]
            #[ignore = "live: requires docker compose stand"]
            fn postgres() {
                cell(SourceType::Postgres)()
            }

            #[test]
            #[ignore = "live: requires docker compose stand"]
            fn mysql() {
                cell(SourceType::Mysql)()
            }

            #[test]
            #[ignore = "live: requires docker compose stand"]
            fn mssql() {
                cell(SourceType::Mssql)()
            }

            #[test]
            #[ignore = "live: requires docker compose oracle"]
            fn oracle() {
                cell(SourceType::Oracle)()
            }

            #[test]
            #[ignore = "live: requires docker compose up -d mongo"]
            fn mongo() {
                cell(SourceType::Mongo)()
            }
        }
    };
}

boundary_cells!(after_source_read, check_after_source_read);
boundary_cells!(after_file_write, check_after_file_write);
boundary_cells!(after_manifest_update, check_after_manifest_update);
boundary_cells!(after_cursor_commit, check_after_cursor_commit);
