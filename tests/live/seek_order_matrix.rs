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

/// What a run over a key type meets: every row once, or the coded refusal of the seek and the select expression that is the way on, or the refusal of the type `columns:` declares it and the conversion that is the way on (`None`: the refusal spells it), or uuid text declared `uuid`: every row once, until the literal the server sorts last and not as the uuid stops the run.
#[derive(Clone, Copy)]
enum Meets {
    Delivery,
    Refusal(&'static str),
    Declared(&'static str, Option<&'static str>),
    UuidText(&'static str),
}

/// A uuid's sixteen bytes as the hexadecimal digits of each key, in the order every server sorts them.
#[cfg(feature = "oracle")]
const UUID_BYTES: [&str; 2] = [
    "'01000000000000000000000000000001'",
    "'A0000000000000000000000000000001'",
];

/// Dated texts in two written forms, in the order every server sorts them, which is not their order in time.
const DATED: &[&str] = &[
    "'2026-01-01 00:00:05'",
    "'2026-01-01T00:00:01'",
    "'2026-01-01T00:00:03.5'",
];

/// A key column type, its literals in the server's order, and what it meets.
type OddKey = (&'static str, &'static [&'static str], Meets);

/// Uuid texts in lower case, in the order every server sorts them.
const UUIDS_IN_LOWER_CASE: [&str; 2] = [
    "'00000000-0000-0000-0000-00000000000a'",
    "'10000000-0000-0000-0000-00000000000b'",
];

/// A uuid in upper case, which a case-sensitive column sorts after [`UUIDS_IN_LOWER_CASE`] and apart from its lower case.
const UPPER_UUID: &str = "'20000000-0000-0000-0000-00000000000C'";

/// Uuid texts of either case, in the order a server that compares them in any case sorts them.
const UUIDS_IN_ANY_CASE: [&str; 4] = [
    "'00000000-0000-0000-0000-000000000001'",
    "'a0000000-0000-0000-0000-00000000000B'",
    "'B0000000-0000-0000-0000-000000000001'",
    "'c0000000-0000-0000-0000-000000000001'",
];

/// A uuid without its hyphens, which a server sorts after [`UUIDS_IN_ANY_CASE`].
const BARE_UUID: &str = "'D0000000000000000000000000000001'";

/// The key column types of `engine` whose printed form tells another order, or another type, than the server's.
fn odd_types(engine: SqlEngine) -> &'static [OddKey] {
    use Meets::{Declared, Delivery, Refusal, UuidText};
    match engine {
        SqlEngine::Pg => &[
            ("VARCHAR(40)", DATED, Delivery),
            ("TIMESTAMP", &["'2026-01-01'", "'12026-01-01'"], Delivery),
        ],
        SqlEngine::Mysql => &[
            ("VARCHAR(40)", DATED, Delivery),
            (
                "ENUM('b','a','c')",
                &["'b'", "'a'", "'c'"],
                Refusal("COALESCE(k, '')"),
            ),
            (
                "SET('b','a','c')",
                &["'b'", "'a'", "'c'"],
                Refusal("COALESCE(k, '')"),
            ),
            (
                "BIT(8)",
                &["49", "50", "200"],
                Refusal("CAST(k AS UNSIGNED)"),
            ),
            (
                "JSON",
                &["'9'", "'10'", "'95'"],
                Refusal("COALESCE(CAST(k->>'$' AS SIGNED), 0)"),
            ),
            ("YEAR", &["0", "1901", "2000"], Delivery),
            (
                "VARCHAR(40)",
                DATED,
                Declared(
                    "timestamp",
                    Some("COALESCE(CAST(k AS DATETIME(6)), TIMESTAMP'1000-01-01 00:00:00')"),
                ),
            ),
            (
                "VARCHAR(40)",
                &["'9'", "'10'"],
                Declared("int64", Some("COALESCE(CAST(k AS SIGNED), 0)")),
            ),
            (
                "VARBINARY(16)",
                &[
                    "X'01000000000000000000000000000001'",
                    "X'A0000000000000000000000000000001'",
                ],
                Declared("uuid", None),
            ),
            (
                "VARCHAR(40) COLLATE utf8mb4_bin",
                &UUIDS_IN_LOWER_CASE,
                UuidText(UPPER_UUID),
            ),
            ("VARCHAR(40)", &UUIDS_IN_ANY_CASE, UuidText(BARE_UUID)),
        ],
        SqlEngine::Mssql => &[
            ("VARCHAR(40)", DATED, Delivery),
            ("NVARCHAR(40)", DATED, Delivery),
            (
                "SQL_VARIANT",
                &["9", "10", "95"],
                Refusal("CAST(k AS BIGINT)"),
            ),
            (
                "VARCHAR(40) COLLATE Latin1_General_BIN2",
                &UUIDS_IN_LOWER_CASE,
                UuidText(UPPER_UUID),
            ),
            ("VARCHAR(40)", &UUIDS_IN_ANY_CASE, UuidText(BARE_UUID)),
        ],
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => &[
            ("VARCHAR2(40)", DATED, Delivery),
            ("RAW(16)", &UUID_BYTES, Declared("uuid", None)),
        ],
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

/// Whether an [`OddKey`] of this column type keys a page: MySQL indexes no JSON.
fn is_indexed(column_type: &str) -> bool {
    column_type != "JSON"
}

/// One cell over an [`OddKey`]: a one-pass mode reads the rows at once, a continued one each as its newest and then an unchanged source; each arrives once, or the seek is refused and its way on, where there is one, delivers them.
fn odd_cell(engine: SqlEngine, (column_type, keys, meets): OddKey, mode: Mode) {
    let unique = if is_indexed(column_type) {
        "NOT NULL UNIQUE"
    } else {
        "NOT NULL"
    };
    let (table, mut rig, _guard) = seeking(engine, column_type, (unique, "PRIMARY KEY"), mode);
    let continued = matches!(mode, Mode::Incremental | Mode::KeysetIncremental);
    let k = if engine.folds_upper() { "K" } else { "k" };
    let pages_no_uuid_text = matches!(engine, SqlEngine::Mysql) && mode != Mode::Incremental;
    let as_type = match meets {
        Meets::Declared(as_type, _) => Some(as_type),
        Meets::UuidText(_) => Some("uuid"),
        Meets::Delivery | Meets::Refusal(_) => None,
    };
    if let Some(as_type) = as_type {
        rig = rig.export_line(&format!("columns: {{ {k}: {as_type} }}"));
    }
    let mut meets = meets;
    if let (Meets::UuidText(_), true) = (meets, pages_no_uuid_text) {
        meets = Meets::Declared("uuid", None);
    }
    if let Meets::Refusal(_) | Meets::Declared(..) = meets {
        insert_keys(engine, &table, &[keys[0].to_string()], keys.len());
        let want = if mode == Mode::Incremental {
            Refused::by_code("RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED", 5)
        } else if let (SqlEngine::Mysql, Meets::Declared("uuid", None)) = (engine, meets) {
            Refused::by_code("RIVET_CONFIG_KEYSET_KEY_UUID_OVERRIDE", 1)
        } else {
            Refused::by_code("RIVET_PLAN_CHUNK_KEY_UNUSABLE", 1)
        };
        let refused = rig.run();
        assert_refused(&refused, want);
        engine.exec(&format!("DELETE FROM {table}"));
        if let (Meets::Declared(_, cast), Mode::Incremental) = (meets, mode) {
            let text = String::from_utf8_lossy(&refused.stderr).replace('\n', " ");
            let spelled = || {
                let (_, rest) = text.split_once("as `").expect("the way on spells a column");
                rest.split('`').next().expect("a closed span").to_string()
            };
            let second = cast.map_or_else(spelled, |cast| format!("{cast} AS k_value"));
            let (_, named) = second.rsplit_once(" AS ").expect("a second name");
            let cursor = format!("cursor_column: {named}");
            rig = rig
                .query(&format!("SELECT id, {k}, {second} FROM {table}"))
                .restage("incremental", &[cursor.as_str()]);
        }
    }
    match meets {
        Meets::Delivery | Meets::UuidText(_) => {}
        Meets::Declared(..) if mode == Mode::Incremental => {}
        Meets::Refusal(read_as) if mode == Mode::Incremental => {
            let read = format!("SELECT id, {read_as} AS k_read FROM {table}");
            rig = rig
                .query(&read)
                .restage("incremental", &["cursor_column: k_read"]);
        }
        Meets::Refusal(_) | Meets::Declared(..) => return,
    }
    let mut ordered: Vec<(usize, &str)> = keys.iter().copied().enumerate().collect();
    if let Meets::Refusal(_) | Meets::Declared(..) = meets {
        ordered.sort_by_key(|(_, k)| {
            let text = k.trim_matches('\'').replace('T', " ");
            let number = text.parse::<i64>().unwrap_or(0);
            (number, text)
        });
    }
    for (id, key) in &ordered {
        insert_keys(engine, &table, &[key.to_string()], *id);
        if continued {
            rig.run_ok();
            rig.run_ok();
        }
    }
    if !continued {
        rig.run_ok();
    }
    let (ids, rows) = ids_and_rows(&read_all_parts(&rig.out_dir()));
    assert_eq!((ids.len(), rows), (keys.len(), keys.len()), "{ids:?}");
    if let (Meets::UuidText(stops), Mode::Incremental) = (meets, mode) {
        insert_keys(engine, &table, &[stops.to_string()], keys.len());
        let want = Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
        assert_refused(&rig.run(), want);
    }
}

/// A way a run compares a column with calendar days.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Days {
    Window,
    Chunks,
    Partitions,
}

/// Every [`Days`].
const ALL_DAYS: &[Days] = &[Days::Window, Days::Chunks, Days::Partitions];

/// The code and exit of a mode whose column cannot be compared with a day.
const NO_DAYS: (&str, i32) = ("RIVET_CONFIG_MODE_SETTING_INVALID", 1);

/// A column compared with days: literals of which the first `before` lie before the window, the type `columns:` declares it, empty for none, why the second reader cannot read it, empty when it can, the code and exit a split by it is refused by, the ways a run delivers it in and the ways it is refused in.
struct DayColumn {
    column_type: &'static str,
    keys: Vec<String>,
    before: usize,
    declared: &'static str,
    unread: &'static str,
    unsplit: (&'static str, i32),
    delivered: &'static [Days],
    refused: &'static [Days],
}

/// A [`DayColumn`] of one row before the window, delivered in `delivered` and refused in the other ways of `refused`.
fn day_column(
    column_type: &'static str,
    keys: &[String],
    delivered: &'static [Days],
    refused: &'static [Days],
) -> DayColumn {
    DayColumn {
        column_type,
        keys: keys.to_vec(),
        before: 1,
        declared: "",
        unread: "",
        unsplit: ("RIVET_SOURCE_PROBE_UNREADABLE", 5),
        delivered,
        refused,
    }
}

/// The columns of `engine` a run compares with days, with literals around the day `first`.
fn day_columns(engine: SqlEngine, first: chrono::NaiveDate) -> Vec<DayColumn> {
    let day = |n: i64| first + chrono::Duration::days(n);
    let (eve, later) = (day(-1), day(2));
    let text: Vec<String> = [
        format!("{eve} 23:59:59"),
        format!("{first}"),
        format!("{first} 00:00:05"),
        format!("{first}T00:00:01"),
        format!("{first}T10:00"),
        format!("{later}T10:00:00"),
    ]
    .map(|t| format!("'{t}'"))
    .into();
    let texts = |values: &[&str]| -> Vec<String> {
        let later = later.to_string();
        let all = values.iter().copied().chain([later.as_str()]);
        all.map(|t| format!("'{t}'")).collect()
    };
    let other = texts(&["01/12/2999"]);
    let hidden = || {
        let keys = texts(&["0001-01-01", "19/12/2999"]);
        day_column("VARCHAR(50)", &keys, &[], &[Days::Window])
    };
    let strays = || DayColumn {
        before: 4,
        unread: "the oracle reads a window over text as timestamps, and a text that is none stops it",
        ..day_column(
            "VARCHAR(60)",
            &texts(&["-", "0", "0000-00-00", "01/01/1900"]),
            &[Days::Window],
            &[],
        )
    };
    let between = ["2024-12-30", "20241231", "2025 01 01", "2025-01-02"].map(|t| format!("'{t}'"));
    let between = |text_type| day_column(text_type, &between, &[Days::Chunks], &[]);
    let zoned = |keyword: &str| -> Vec<String> {
        [
            format!("{first} 01:00:00 +05:30"),
            format!("{eve} 23:00:00 -03:00"),
            format!("{later} 10:00:00 +00:00"),
        ]
        .map(|t| format!("{keyword}'{t}'"))
        .into()
    };
    let split: &'static [Days] = &[Days::Chunks, Days::Partitions];
    match engine {
        SqlEngine::Pg => vec![
            hidden(),
            strays(),
            between("VARCHAR(70)"),
            day_column("TEXT", &text, ALL_DAYS, &[]),
            day_column("VARCHAR(40)", &other, &[], ALL_DAYS),
            day_column("TIMESTAMPTZ", &zoned(""), ALL_DAYS, &[]),
        ],
        SqlEngine::Mysql => vec![
            hidden(),
            strays(),
            between("VARCHAR(70)"),
            day_column("VARCHAR(40)", &text, ALL_DAYS, &[]),
            day_column("CHAR(40)", &other, &[], ALL_DAYS),
        ],
        SqlEngine::Mssql => {
            let timed = [format!("{eve} 23:59:59"), format!("{first}")]
                .map(|t| format!("'{}'", t.replace('-', "")));
            let held: Vec<String> = [format!("{first}"), format!("{later}")]
                .map(|t| format!("CAST('{t}' AS DATETIME2)"))
                .into();
            vec![
                hidden(),
                strays(),
                between("VARCHAR(70)"),
                day_column("VARCHAR(40)", &text, ALL_DAYS, &[]),
                day_column("NVARCHAR(40)", &text, ALL_DAYS, &[]),
                day_column("CHAR(40)", &other, &[], ALL_DAYS),
                day_column("DATETIMEOFFSET(3)", &zoned(""), ALL_DAYS, &[]),
                DayColumn {
                    declared: "columns: { k: text }",
                    ..day_column("DATETIME", &timed, ALL_DAYS, &[])
                },
                DayColumn {
                    unsplit: NO_DAYS,
                    ..day_column("SQL_VARIANT", &held, &[], split)
                },
            ]
        }
        #[cfg(feature = "oracle")]
        SqlEngine::Oracle => vec![
            between("VARCHAR2(70)"),
            day_column("VARCHAR2(40)", &text, split, &[]),
            day_column("CHAR(40)", &other, &[], split),
            day_column(
                "TIMESTAMP(3) WITH TIME ZONE",
                &zoned("TIMESTAMP "),
                ALL_DAYS,
                &[],
            ),
        ],
    }
}

/// A run that compares `k` of `table`, as `column` declares it, with days: refused by the code `refused`, else the ids and rows it delivers, those before `days` ago left out by a window.
fn read_by_days(
    engine: SqlEngine,
    table: &str,
    days: u32,
    (by, column): (Days, &DayColumn),
    refused: Option<(&str, i32)>,
) -> (usize, usize) {
    let export = if let SqlEngine::Pg = engine {
        format!("public.{table}")
    } else {
        table.to_string()
    };
    let root = tempfile::tempdir().expect("a destination");
    let window = format!("days_window: {days}");
    let (mode, mut lines) = match by {
        Days::Window => ("time_window", vec!["time_column: k", &window]),
        Days::Chunks => ("chunked", vec!["chunk_column: k", "chunk_by_days: 1"]),
        Days::Partitions => ("full", vec!["partition_by: k"]),
    };
    lines.extend((!column.declared.is_empty()).then_some(column.declared));
    let mut rig = engine.staged(engine.rig(&export), mode, &lines);
    if !column.unread.is_empty() {
        rig = rig.no_oracle(column.unread);
    }
    if by == Days::Partitions {
        rig = rig.dest_path(root.path().join("{partition}"));
    }
    if let Some((code, exit)) = refused {
        assert_refused(&rig.run(), Refused::by_code(code, exit));
        return (0, 0);
    }
    rig.run_ok();
    let parts: Vec<_> = if by == Days::Partitions {
        let children = std::fs::read_dir(root.path()).expect("the partitions");
        children
            .flat_map(|c| read_all_parts(&c.expect("a partition").path()))
            .collect()
    } else {
        read_all_parts(&rig.out_dir())
    };
    let (ids, rows) = ids_and_rows(&parts);
    (ids.len(), rows)
}

/// Every day column of `engine` in every way a run compares it with days: each row in range arrives once. Returns the cells that did not.
fn grade_days(engine: SqlEngine) -> Vec<String> {
    const DAYS: u32 = 5;
    let first = || (chrono::Utc::now() - chrono::Duration::days(i64::from(DAYS))).date_naive();
    let mut red = Vec::new();
    for at in 0..day_columns(engine, first()).len() {
        for by in ALL_DAYS {
            let (column_type, verdict) = loop {
                let day = first();
                let column = day_columns(engine, day).swap_remove(at);
                let refused = column.refused.contains(by);
                if !refused && !column.delivered.contains(by) {
                    break (column.column_type, None);
                }
                let verdict = catch_unwind(AssertUnwindSafe(|| {
                    let int = engine.int32();
                    let columns =
                        format!("k {} NOT NULL, id {int} PRIMARY KEY", column.column_type);
                    let (table, _guard) = engine.create("oes_day", &columns);
                    insert_keys(engine, &table, &column.keys, 0);
                    let passed = if *by == Days::Window {
                        engine.exec(&format!("CREATE INDEX {table}_k ON {table} (k)"));
                        column.before
                    } else {
                        0
                    };
                    let want = if refused {
                        0
                    } else {
                        column.keys.len() - passed
                    };
                    let code = match by {
                        Days::Window => NO_DAYS,
                        Days::Chunks | Days::Partitions => column.unsplit,
                    };
                    let refusal = refused.then_some(code);
                    let got = read_by_days(engine, &table, DAYS, (*by, &column), refusal);
                    assert_eq!(got, (want, want));
                }));
                if day == first() {
                    break (column.column_type, Some(verdict.is_ok()));
                }
            };
            let Some(verdict) = verdict else {
                continue;
            };
            let word = if verdict { "PASS" } else { "FAIL" };
            println!("ORDER-EQUALS-SEEK {word} {engine:?}/{column_type}/{by:?}");
            if !verdict {
                red.push(format!("{engine:?}/{column_type}/{by:?}"));
            }
        }
    }
    red
}

/// A window of days over epoch seconds is refused by code, and its way on, `time_column_type: unix`, delivers the row in the window.
fn a_window_over_a_number_is_refused(engine: SqlEngine) {
    let int = engine.int64();
    let columns = format!("k {int} NOT NULL, id {int} PRIMARY KEY");
    let (table, _guard) = engine.create("oes_num", &columns);
    let now = chrono::Utc::now().timestamp();
    insert_keys(engine, &table, &[now.to_string(), "9".to_string()], 0);
    let window = ["time_column: k", "days_window: 5"];
    let rig = engine.staged(engine.rig(&table), "time_window", &window);
    let refused = Refused::by_code("RIVET_CONFIG_MODE_SETTING_INVALID", 1);
    assert_refused(&rig.run(), refused);
    let unix = [window[0], window[1], "time_column_type: unix"];
    let rig = engine.staged(rig, "time_window", &unix);
    rig.run_ok();
    let (ids, rows) = ids_and_rows(&read_all_parts(&rig.out_dir()));
    assert_eq!((ids.into_iter().collect::<Vec<_>>(), rows), (vec![0], 1));
}

/// A window over text that no index starts with reads nothing more: the run delivers, and only `check` says that the days were not checked.
fn a_window_without_an_index_is_not_checked(engine: SqlEngine) {
    let columns = format!("k VARCHAR(40) NOT NULL, id {} PRIMARY KEY", engine.int32());
    let (table, _guard) = engine.create("oes_ind", &columns);
    let today = chrono::Utc::now().date_naive();
    insert_keys(engine, &table, &[format!("'{today}'")], 0);
    let window = ["time_column: k", "days_window: 5"];
    let rig = engine.staged(engine.rig(&table), "time_window", &window);
    let warned = "whether it holds its days as `YYYY-MM-DD` was not checked";
    let said = rig.run_ok_capture();
    assert!(!said.contains(warned), "{said}");
    let checked = rig.cli(&["check"]);
    let said = String::from_utf8_lossy(&checked.stderr);
    assert!(checked.status.success(), "{said}");
    assert!(said.contains(warned), "{said}");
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

/// The body of a cell of a window over one table.
type Window = fn(SqlEngine);

/// The body of a cell: the engine, its key column type, the mode.
type Cell = fn(SqlEngine, &str, Mode);

/// How a verdict line names an [`OddKey`]: its column type and the type it is declared.
fn odd_name((column_type, _, meets): OddKey) -> String {
    match meets {
        Meets::Declared(as_type, _) => format!("{column_type} as {as_type}"),
        Meets::UuidText(_) => format!("{column_type} as uuid"),
        Meets::Delivery | Meets::Refusal(_) => column_type.to_string(),
    }
}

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
    for odd in odd_types(engine) {
        for mode in MODES {
            if mode != Mode::Incremental && !is_indexed(odd.0) {
                continue;
            }
            let verdict = catch_unwind(AssertUnwindSafe(|| odd_cell(engine, *odd, mode)));
            let word = if verdict.is_ok() { "PASS" } else { "FAIL" };
            println!(
                "ORDER-EQUALS-SEEK {word} {engine:?}/odd {}/{mode:?}",
                odd_name(*odd)
            );
            if verdict.is_err() {
                red.push(format!("{engine:?}/odd {}/{mode:?}", odd_name(*odd)));
            }
        }
    }
    red.extend(grade_days(engine));
    let walk = crate::seek_ledger_walk::walk_the_ledger(engine);
    for line in &walk {
        println!("ORDER-EQUALS-SEEK FAIL {engine:?}/ledger {line}");
    }
    red.extend(walk);
    let windows: [(&str, Window); 2] = [
        ("number", a_window_over_a_number_is_refused),
        ("no index", a_window_without_an_index_is_not_checked),
    ];
    let columns = day_columns(engine, chrono::Utc::now().date_naive());
    let compares_text = columns.iter().any(|c| c.refused.contains(&Days::Window));
    for (name, grade) in windows.into_iter().take(1 + usize::from(compares_text)) {
        let passed = catch_unwind(|| grade(engine)).is_ok();
        let word = if passed { "PASS" } else { "FAIL" };
        println!("ORDER-EQUALS-SEEK {word} {engine:?}/{name}/Window");
        if !passed {
            red.push(format!("{engine:?}/{name}/Window"));
        }
    }
    assert!(red.is_empty(), "page order and seek disagree in: {red:?}");
}

/// Every PostgreSQL key type in every seeking mode. Fix cell of #2214.
#[test]
#[ignore = "live: requires docker compose postgres"]
fn order_equals_seek_postgres() {
    grade(SqlEngine::Pg);
}

/// Every MySQL key type in every seeking mode. Fix cell of #2214.
#[test]
#[ignore = "live: requires docker compose mysql"]
fn order_equals_seek_mysql() {
    grade(SqlEngine::Mysql);
}

/// Every SQL Server key type in every seeking mode. Fix cell of #2199, #2214.
#[test]
#[ignore = "live: requires docker compose mssql"]
fn order_equals_seek_mssql() {
    grade(SqlEngine::Mssql);
}

/// Every Oracle key type in every seeking mode. Fix cell of #2214.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn order_equals_seek_oracle() {
    grade(SqlEngine::Oracle);
}

/// A composite-key run over a `DATETIME` that the previous release (`RIVET_PREV_RELEASE_BIN`) left unfinished, read one page after another or by ranges: this build finishes it, graded against the source by the rig oracle.
#[test]
#[ignore = "live: requires docker compose stand + RIVET_PREV_RELEASE_BIN"]
fn a_datetime_run_the_previous_release_left_unfinished_is_finished_by_this_build() {
    let engine = SqlEngine::Mssql;
    engine.alive();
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
        let (ids, rows) = ids_and_rows(&read_all_parts(&rig.out_dir()));
        let all = 2 * TICKS.len();
        assert_eq!(
            (ids.len(), rows),
            (all, all),
            "{workers} worker(s): {ids:?}"
        );
    }
}
