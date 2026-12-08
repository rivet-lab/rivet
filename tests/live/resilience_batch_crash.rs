//! Batch crash-point cells: one shared body per boundary, one `#[test]` per engine.
//!
//! Module path `resilience::<scenario>::<engine>`. The engine list lives only in
//! `scenario!` below; a new scenario or engine is one line here.

use crate::common::*;
use mysql::prelude::Queryable;
use std::collections::BTreeSet;
use std::path::Path;

/// Engine adapter: how to seed a cursor table and build the batch rig for it.
pub trait BatchEngine {
    const SERVICE: LiveService;
    fn seed(rows: i64) -> SeededTable;
    fn rig(table: &str, export: &str) -> Rig;
}

/// Cursor table that drops itself on scope exit through its engine's drop fn.
pub struct SeededTable {
    name: String,
    drop_table: fn(&str),
}

impl SeededTable {
    /// Table name as created on the source.
    fn name(&self) -> &str {
        &self.name
    }
}

impl Drop for SeededTable {
    /// Drop the fixture table.
    fn drop(&mut self) {
        (self.drop_table)(&self.name);
    }
}

pub struct Postgres;
pub struct Mysql;
pub struct Mssql;

impl BatchEngine for Postgres {
    const SERVICE: LiveService = LiveService::Postgres;

    /// Seed `(id BIGINT PK, updated_at TIMESTAMPTZ)` with one row per id.
    fn seed(rows: i64) -> SeededTable {
        let name = unique_name("qa11");
        let mut c = pg_connect();
        c.batch_execute(&format!(
            "CREATE TABLE {name} (
                id BIGINT PRIMARY KEY,
                updated_at TIMESTAMPTZ NOT NULL
            );
            INSERT INTO {name} (id, updated_at)
            SELECT g, now() - (interval '1 minute') * ({rows} - g)
            FROM generate_series(1, {rows}) g;"
        ))
        .unwrap();
        SeededTable {
            name,
            drop_table: |t| {
                if let Ok(mut c) = postgres::Client::connect(POSTGRES_URL, postgres::NoTls) {
                    let _ = c.execute(&format!("DROP TABLE IF EXISTS {t}"), &[]);
                }
            },
        }
    }

    /// Incremental Postgres rig on `updated_at`.
    fn rig(table: &str, export: &str) -> Rig {
        Rig::pg_batch(export)
            .query(&format!("SELECT id, updated_at FROM {table}"))
            .mode("incremental")
            .export_line("cursor_column: updated_at")
    }
}

impl BatchEngine for Mysql {
    const SERVICE: LiveService = LiveService::Mysql;

    /// Seed `(id BIGINT PK, updated_at DATETIME)` with one row per id.
    fn seed(rows: i64) -> SeededTable {
        let name = unique_name("qa11_mysql");
        let mut c = mysql_connect();
        c.query_drop(format!(
            "CREATE TABLE {name} (
                id BIGINT PRIMARY KEY,
                updated_at DATETIME NOT NULL
            ) ENGINE=InnoDB;"
        ))
        .expect("create mysql qa11 table");
        if rows > 0 {
            let mut sql = format!("INSERT INTO {name} (id, updated_at) VALUES ");
            for i in 1..=rows {
                if i > 1 {
                    sql.push_str(", ");
                }
                sql.push_str(&format!(
                    "({i}, DATE_SUB(NOW(), INTERVAL {} SECOND))",
                    rows - i
                ));
            }
            c.query_drop(sql).expect("seed mysql qa11 rows");
        }
        SeededTable {
            name,
            drop_table: |t| {
                if let Ok(pool) = mysql::Pool::new(MYSQL_URL)
                    && let Ok(mut c) = pool.get_conn()
                {
                    let _ = c.query_drop(format!("DROP TABLE IF EXISTS {t}"));
                }
            },
        }
    }

    /// Incremental MySQL rig on `updated_at`.
    fn rig(table: &str, export: &str) -> Rig {
        Rig::mysql_batch(export)
            .query(&format!("SELECT id, updated_at FROM {table}"))
            .mode("incremental")
            .export_line("cursor_column: updated_at")
    }
}

impl BatchEngine for Mssql {
    const SERVICE: LiveService = LiveService::Mssql;

    /// Seed `(id BIGINT PK, updated_at DATETIME2(6))`; DATETIME2(6) matches rivet's microsecond mapping.
    fn seed(rows: i64) -> SeededTable {
        let name = unique_name("qa11_mssql");
        mssql_drop_table(&name);
        mssql_exec(&format!(
            "CREATE TABLE {name} (
                id BIGINT PRIMARY KEY,
                updated_at DATETIME2(6) NOT NULL
            );"
        ));
        if rows > 0 {
            let mut sql = format!("INSERT INTO {name} (id, updated_at) VALUES ");
            for i in 1..=rows {
                if i > 1 {
                    sql.push_str(", ");
                }
                sql.push_str(&format!(
                    "({i}, DATEADD(SECOND, -{}, SYSUTCDATETIME()))",
                    rows - i
                ));
            }
            mssql_exec(&sql);
        }
        SeededTable {
            name,
            drop_table: mssql_drop_table,
        }
    }

    /// Incremental MSSQL rig on `updated_at`.
    fn rig(table: &str, export: &str) -> Rig {
        Rig::mssql_batch(export)
            .query(&format!("SELECT id, updated_at FROM {table}"))
            .mode("incremental")
            .export_line("cursor_column: updated_at")
    }
}

pub struct Probe;

impl BatchEngine for Probe {
    const SERVICE: LiveService = LiveService::Postgres;

    fn seed(rows: i64) -> SeededTable {
        <Postgres as BatchEngine>::seed(rows)
    }

    fn rig(table: &str, export: &str) -> Rig {
        <Postgres as BatchEngine>::rig(table, export)
    }
}

/// Open the SQLite state DB rivet wrote next to the config file.
fn open_state_db(cfg: &Path) -> rusqlite::Connection {
    assert!(
        state_url_under_test().is_none(),
        "recovery test reads the SQLite .rivet_state.db, but RIVET_GATE_STATE_URL \
         points at Postgres; unset it for the crash/chunked-recovery suite."
    );
    let db = cfg.parent().unwrap().join(".rivet_state.db");
    rusqlite::Connection::open(db).expect("open state db")
}

/// Manifest rows recorded for the export.
fn manifest_count(cfg: &Path, export: &str) -> i64 {
    open_state_db(cfg)
        .query_row(
            "SELECT COUNT(*) FROM file_log WHERE export_name = ?1",
            [export],
            |r| r.get(0),
        )
        .unwrap_or(0)
}

/// Cursor value recorded for the export, if any.
fn cursor_value(cfg: &Path, export: &str) -> Option<String> {
    open_state_db(cfg)
        .query_row(
            "SELECT last_cursor_value FROM export_state WHERE export_name = ?1",
            [export],
            |r| r.get::<_, Option<String>>(0),
        )
        .unwrap_or(None)
}

/// Distinct ids and physical row count across the destination parts, re-read from the files.
fn parquet_ids_and_rows(dir: &Path) -> (BTreeSet<i64>, i64) {
    (
        duckdb_dir_parquet_id_set(dir),
        duckdb_total_parquet_rows(dir) as i64,
    )
}

/// Run rivet with the crash point injected and assert it exits non-zero.
fn run_crash(rig: &Rig, export: &str, crash_at: &str) {
    let out = rig.run_args_env(&["--export", export], &[("RIVET_TEST_PANIC_AT", crash_at)]);
    assert!(
        !out.status.success(),
        "rivet run with RIVET_TEST_PANIC_AT={crash_at} must exit non-zero; stderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// Source drained, writer not finalised: no file, no manifest, no cursor; recovery exports every row.
pub fn check_after_source_read<E: BatchEngine>() {
    require_alive(E::SERVICE);
    let table = E::seed(10);
    let export = unique_name("qa11_src");
    let rig = E::rig(table.name(), &export);
    let cfg = rig.config_path();
    run_crash(&rig, &export, "after_source_read");
    assert!(files_with_extension(&rig.out_dir(), "parquet").is_empty());
    assert_eq!(manifest_count(&cfg, &export), 0);
    assert_eq!(cursor_value(&cfg, &export), None);
    let rec = rig.run_args(&["--export", &export]);
    assert!(rec.status.success(), "recovery run must succeed");
    assert_eq!(files_with_extension(&rig.out_dir(), "parquet").len(), 1);
    assert!(cursor_value(&cfg, &export).is_some());
    let (ids, physical) = parquet_ids_and_rows(&rig.out_dir());
    assert_eq!(ids, (1..=10).collect::<BTreeSet<i64>>());
    assert_eq!(physical, 10);
}

/// File on disk, manifest and cursor absent; recovery re-exports at least once with no row lost.
pub fn check_after_file_write<E: BatchEngine>() {
    require_alive(E::SERVICE);
    let table = E::seed(8);
    let export = unique_name("qa11_file");
    let rig = E::rig(table.name(), &export);
    let cfg = rig.config_path();
    run_crash(&rig, &export, "after_file_write");
    assert_eq!(files_with_extension(&rig.out_dir(), "parquet").len(), 1);
    assert_eq!(
        manifest_count(&cfg, &export),
        0,
        "after_file_write must leave manifest empty"
    );
    assert_eq!(cursor_value(&cfg, &export), None);
    let rec = rig.run_args(&["--export", &export]);
    assert!(rec.status.success());
    assert_eq!(manifest_count(&cfg, &export), 1);
    assert!(cursor_value(&cfg, &export).is_some());
    assert!(files_with_extension(&rig.out_dir(), "parquet").len() >= 2);
    let (ids, physical) = parquet_ids_and_rows(&rig.out_dir());
    assert_eq!(
        ids,
        (1..=8).collect::<BTreeSet<i64>>(),
        "recovery must leave every source id (1..=8) at the destination — a missing id is row LOSS"
    );
    assert!(
        physical >= 8,
        "at-least-once: physical destination rows ({physical}) must be >= source (8)"
    );
}

/// File and manifest written, cursor not advanced; recovery re-exports the full source.
pub fn check_after_manifest_update<E: BatchEngine>() {
    require_alive(E::SERVICE);
    let table = E::seed(7);
    let export = unique_name("qa11_mani");
    let rig = E::rig(table.name(), &export);
    let cfg = rig.config_path();
    run_crash(&rig, &export, "after_manifest_update");
    assert_eq!(files_with_extension(&rig.out_dir(), "parquet").len(), 1);
    assert_eq!(manifest_count(&cfg, &export), 1);
    assert_eq!(cursor_value(&cfg, &export), None);
    let rec = rig.run_args(&["--export", &export]);
    assert!(rec.status.success());
    assert_eq!(manifest_count(&cfg, &export), 2);
    assert!(cursor_value(&cfg, &export).is_some());
    let (ids, physical) = parquet_ids_and_rows(&rig.out_dir());
    assert_eq!(ids, (1..=7).collect::<BTreeSet<i64>>());
    assert!(
        physical >= 7,
        "at-least-once: physical rows ({physical}) >= 7"
    );
}

/// Cursor advanced after the manifest; recovery exports nothing new and keeps the cursor.
pub fn check_after_cursor_commit<E: BatchEngine>() {
    require_alive(E::SERVICE);
    let table = E::seed(6);
    let export = unique_name("qa11_curs");
    let rig = E::rig(table.name(), &export);
    let cfg = rig.config_path();
    run_crash(&rig, &export, "after_cursor_commit");
    assert_eq!(files_with_extension(&rig.out_dir(), "parquet").len(), 1);
    assert_eq!(manifest_count(&cfg, &export), 1);
    let cursor_after_crash = cursor_value(&cfg, &export);
    assert!(cursor_after_crash.is_some());
    let rec = rig.run_args(&["--export", &export]);
    assert!(rec.status.success());
    assert_eq!(files_with_extension(&rig.out_dir(), "parquet").len(), 1);
    assert_eq!(cursor_value(&cfg, &export), cursor_after_crash);
}

/// One `#[test]` per engine for a boundary body; the engine list is the one place it is named.
macro_rules! engine_cells {
    ($scenario:ident, $body:ident) => {
        pub mod $scenario {
            use super::*;

            #[test]
            #[ignore = "live: requires docker compose stand"]
            fn postgres() {
                $body::<Postgres>()
            }

            #[test]
            #[ignore = "live: requires docker compose stand"]
            fn mysql() {
                $body::<Mysql>()
            }

            #[test]
            #[ignore = "live: requires docker compose stand"]
            fn mssql() {
                $body::<Mssql>()
            }

            #[test]
            #[ignore = "live: requires docker compose stand"]
            fn probe() {
                $body::<Probe>()
            }
        }
    };
}

engine_cells!(after_source_read, check_after_source_read);
engine_cells!(after_file_write, check_after_file_write);
engine_cells!(after_manifest_update, check_after_manifest_update);
engine_cells!(after_cursor_commit, check_after_cursor_commit);
engine_cells!(after_probe, check_after_source_read);
