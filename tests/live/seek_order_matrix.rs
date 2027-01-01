//! Live matrix: page order and seek predicate agree, for every engine and text key type, in every seeking mode.

use crate::common::*;
use std::panic::{AssertUnwindSafe, catch_unwind};

const HOSTILE_KEYS: [&str; 10] = ["a", "é'z", "é-a", "é-z", "é a", "éa", "Éb", "éc", "z", "Z1"];
const CURSOR_KEY: &str = "é'z";

/// A way a run seeks: the cell's fourth axis.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mode {
    Sequential,
    Parallel,
    Composite,
    Incremental,
    KeysetIncremental,
}

pub(crate) const MODES: [Mode; 5] = [
    Mode::Sequential,
    Mode::Parallel,
    Mode::Composite,
    Mode::Incremental,
    Mode::KeysetIncremental,
];

/// The text key column types of `engine` the matrix grades, as `(name, column type)`.
pub(crate) fn key_types(engine: SqlEngine) -> &'static [(&'static str, &'static str)] {
    match engine {
        SqlEngine::Pg => &[
            ("text", "TEXT"),
            ("varchar", "VARCHAR(20)"),
            ("text_c", "TEXT COLLATE \"C\""),
        ],
        SqlEngine::Mysql => &[
            ("utf8mb4", "VARCHAR(20) CHARACTER SET utf8mb4"),
            ("latin1", "VARCHAR(20) CHARACTER SET latin1"),
            (
                "utf8mb4_bin",
                "VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",
            ),
        ],
        SqlEngine::Mssql => &[
            (
                "varchar_sql_latin1",
                "VARCHAR(20) COLLATE SQL_Latin1_General_CP1_CI_AS",
            ),
            (
                "varchar_windows_latin1",
                "VARCHAR(20) COLLATE Latin1_General_100_CI_AS",
            ),
            ("varchar_bin2", "VARCHAR(20) COLLATE Latin1_General_BIN2"),
            ("nvarchar", "NVARCHAR(20)"),
        ],
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => &[
            ("varchar2", "VARCHAR2(20 CHAR)"),
            ("nvarchar2", "NVARCHAR2(20)"),
        ],
    }
}

/// Instants a tick of 1/300 s apart, the coarsest step a fraction column of any engine keeps.
const TICKS: [&str; 7] = ["000", "003", "007", "010", "013", "017", "020"];

/// The modes of a key with a time zone, which a composite key refuses by design.
const ZONED: [Mode; 4] = [
    Mode::Sequential,
    Mode::Parallel,
    Mode::Incremental,
    Mode::KeysetIncremental,
];

/// The key column types of `engine` that hold a fraction of a second, each with the modes it seeks in.
fn instant_types(engine: SqlEngine) -> &'static [(&'static str, &'static [Mode])] {
    match engine {
        SqlEngine::Pg => &[("TIMESTAMP", &MODES), ("TIMESTAMPTZ(3)", &ZONED)],
        SqlEngine::Mysql => &[("DATETIME(6)", &MODES), ("TIMESTAMP(3)", &ZONED)],
        SqlEngine::Mssql => &[
            ("DATETIME", &MODES),
            ("DATETIME2(3)", &MODES),
            ("DATETIME2(6)", &MODES),
            ("VARCHAR(40)", &MODES),
        ],
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => &[("TIMESTAMP(3)", &MODES), ("TIMESTAMP(6)", &MODES)],
    }
}

/// The `INSERT` of the key literals `keys` (ids from `first_id`) into `table`.
fn insert_keys(engine: SqlEngine, table: &str, keys: &[String], first_id: usize) {
    let rows = keys
        .iter()
        .enumerate()
        .map(|(i, k)| format!("({k}, {})", first_id + i))
        .collect::<Vec<_>>()
        .join(", ");
    engine.exec(&format!("INSERT INTO {table} (k, id) VALUES {rows}"));
}

/// [`insert_keys`] of the texts `keys`.
fn insert(engine: SqlEngine, table: &str, keys: &[&str], first_id: usize) {
    let literals: Vec<String> = keys.iter().map(|k| engine.text_literal(Some(*k))).collect();
    insert_keys(engine, table, &literals, first_id);
}

/// The keys of `table` in the order the server sorts them, the order a page is cut by.
fn server_order(engine: SqlEngine, table: &str) -> Vec<String> {
    let sql = format!("SELECT k FROM {table} ORDER BY k");
    match engine {
        SqlEngine::Pg => pg_connect()
            .query(&sql, &[])
            .expect("pg read")
            .iter()
            .map(|r| r.get(0))
            .collect(),
        SqlEngine::Mysql => {
            ::mysql::prelude::Queryable::query(&mut mysql_connect(), sql).expect("mysql read")
        }
        SqlEngine::Mssql => mssql_query_strings(&sql),
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => ora_text_rows(&sql)
            .into_iter()
            .map(|r| r[0].clone().expect("key"))
            .collect(),
    }
}

/// The keys the server sorts at or below [`CURSOR_KEY`], and those above it.
fn split_at_cursor(engine: SqlEngine, table: &str) -> (Vec<String>, Vec<String>) {
    let ordered = server_order(engine, table);
    let at = ordered
        .iter()
        .position(|k| k == CURSOR_KEY)
        .expect("the cursor key is seeded");
    assert!(at + 1 < ordered.len(), "no key sorts above the cursor key");
    (ordered[..=at].to_vec(), ordered[at + 1..].to_vec())
}

/// One cell: seed the hostile keys, run `mode`, and let the rig oracle grade the delivered keys against the source.
fn cell(engine: SqlEngine, column_type: &str, mode: Mode) {
    let (table, rig, _guard) = seeking(engine, column_type, ("PRIMARY KEY", "NOT NULL"), mode);
    match mode {
        Mode::Sequential | Mode::Parallel | Mode::Composite => {
            insert(engine, &table, &HOSTILE_KEYS, 0);
            rig.run_ok();
        }
        Mode::Incremental | Mode::KeysetIncremental => {
            insert(engine, &table, &HOSTILE_KEYS, 0);
            let (first, later) = split_at_cursor(engine, &table);
            let later_sql = later
                .iter()
                .map(|k| engine.text_literal(Some(k)))
                .collect::<Vec<_>>()
                .join(", ");
            engine.exec(&format!("DELETE FROM {table} WHERE k IN ({later_sql})"));
            rig.run_ok();
            let later: Vec<&str> = later.iter().map(String::as_str).collect();
            insert(engine, &table, &later, first.len());
            rig.run_ok();
        }
    }
}

/// One cell over [`TICKS`]: a one-pass mode reads them all, a continued one meets each as its newest row, runs again over an unchanged source, and every row is delivered once.
fn instant_cell(engine: SqlEngine, column_type: &str, mode: Mode) {
    let one_key = ("NOT NULL UNIQUE", "PRIMARY KEY");
    let (table, rig, _guard) = seeking(engine, column_type, one_key, mode);
    let rows_of_a_tick = if mode == Mode::Composite { 2 } else { 1 };
    for (i, tick) in TICKS.iter().enumerate() {
        let at = engine.timestamp_literal(&format!("2026-01-01 00:00:01.{tick}"));
        insert_keys(
            engine,
            &table,
            &vec![at; rows_of_a_tick],
            i * rows_of_a_tick,
        );
        if matches!(mode, Mode::Incremental | Mode::KeysetIncremental) {
            rig.run_ok();
            rig.run_ok();
        }
    }
    if matches!(mode, Mode::Sequential | Mode::Parallel | Mode::Composite) {
        rig.run_ok();
    }
    let (ids, rows) = ids_and_rows(&read_all_parts(&rig.out_dir()));
    let all = TICKS.len() * rows_of_a_tick;
    assert_eq!((ids.len(), rows), (all, all), "{ids:?}");
}

/// An empty table with a key `k` and an `id` constrained as `(k, id)` says, or keyed by both in [`Mode::Composite`]; the rig that exports it in `mode`, and the table's guard.
fn seeking(
    engine: SqlEngine,
    column_type: &str,
    (k, id): (&str, &str),
    mode: Mode,
) -> (String, Rig, Box<dyn std::any::Any>) {
    let int = engine.int32();
    let columns = match mode {
        Mode::Composite => {
            format!("k {column_type} NOT NULL, id {int} NOT NULL, PRIMARY KEY (k, id)")
        }
        Mode::Sequential | Mode::Parallel | Mode::Incremental | Mode::KeysetIncremental => {
            format!("k {column_type} {k}, id {int} {id}")
        }
    };
    let (table, guard) = engine.create("oes", &columns);
    let export = if let SqlEngine::Pg = engine {
        format!("public.{table}")
    } else {
        table.clone()
    };
    let seek = match mode {
        Mode::Sequential => vec!["chunk_by_key: k", "chunk_size: 2"],
        Mode::Parallel => vec!["chunk_by_key: k", "chunk_size: 2", "parallel: 2"],
        Mode::Composite => vec!["chunk_by_key: [k, id]", "chunk_size: 3"],
        Mode::Incremental => vec!["cursor_column: k"],
        Mode::KeysetIncremental => vec![
            "chunk_by_key: k",
            "chunk_size: 2",
            "chunk_checkpoint: true",
            "keyset_incremental: true",
        ],
    };
    let kind = if mode == Mode::Incremental {
        "incremental"
    } else {
        "chunked"
    };
    let rig = engine.staged(engine.rig(&export), kind, &seek);
    (table, rig, guard)
}

/// The body of a cell: the engine, its key column type, the mode.
type Cell = fn(SqlEngine, &str, Mode);

/// Every key type of `engine` in every mode; one verdict line per cell, then fail on any red.
fn grade(engine: SqlEngine) {
    engine.alive();
    let mut red = Vec::new();
    let (text, instants): (Cell, Cell) = (cell, instant_cell);
    let text = key_types(engine)
        .iter()
        .map(|(n, t)| (*n, *t, &MODES[..], text));
    let instants = instant_types(engine)
        .iter()
        .map(|(t, modes)| (*t, *t, *modes, instants));
    for (name, column_type, modes, body) in text.chain(instants) {
        for &mode in modes {
            let verdict = catch_unwind(AssertUnwindSafe(|| body(engine, column_type, mode)));
            let word = if verdict.is_ok() { "PASS" } else { "FAIL" };
            println!("ORDER-EQUALS-SEEK {word} {engine:?}/{name}/{mode:?}");
            if verdict.is_err() {
                red.push(format!("{engine:?}/{name}/{mode:?}"));
            }
        }
    }
    assert!(red.is_empty(), "page order and seek disagree in: {red:?}");
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn order_equals_seek_postgres() {
    grade(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn order_equals_seek_mysql() {
    grade(SqlEngine::Mysql);
}

/// Every SQL Server key type in every seeking mode. Fix cell of #2199.
#[test]
#[ignore = "live: requires docker compose mssql"]
fn order_equals_seek_mssql() {
    grade(SqlEngine::Mssql);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn order_equals_seek_oracle() {
    grade(SqlEngine::Oracle);
}

/// A composite-key run over a `DATETIME` that the previous release (`RIVET_PREV_RELEASE_BIN`) left unfinished, read one page after another or by ranges: this build delivers every row once.
#[test]
#[ignore = "live: requires docker compose stand + RIVET_PREV_RELEASE_BIN"]
fn a_run_an_older_seek_left_unfinished_delivers_every_row_once() {
    let engine = SqlEngine::Mssql;
    engine.alive_with::<need::DuckDb>();
    for (workers, stop) in [
        (1, "after_keyset_page:2"),
        (2, "keyset_parallel_range_committed:0"),
    ] {
        let (table, mut rig, _guard) = seeking(
            engine,
            "DATETIME",
            ("NOT NULL", "NOT NULL"),
            Mode::Composite,
        );
        rig.amend_export_lines(&["chunk_checkpoint: true", &format!("parallel: {workers}")]);
        for (i, tick) in TICKS.iter().enumerate() {
            let at = engine.timestamp_literal(&format!("2026-01-01 00:00:01.{tick}"));
            insert_keys(engine, &table, &[at.clone(), at], 2 * i);
        }
        let Some(old) = rig.as_previous_release() else {
            return;
        };
        let stopped = old.run_args_env(&[], &[("RIVET_TEST_PANIC_AT", stop)]);
        assert!(!stopped.status.success(), "the old run was not interrupted");
        rig.run_ok();
        let once = "CASE WHEN count(*) = count(DISTINCT (k, id)) THEN count(*) ELSE -1 END";
        assert_eq!(
            duckdb_declared_dir_scalar(&rig.out_dir(), once),
            i64::try_from(2 * TICKS.len()).unwrap(),
            "{workers} worker(s): every row once"
        );
    }
}
