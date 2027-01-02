//! An upgrade that re-types a recorded time column is refused before anything is written: a SQL Server `time(7)` recorded at microseconds now delivers nanoseconds, a `datetime2(7)` / `datetimeoffset(7)` recorded at nanoseconds now delivers microseconds, a PostgreSQL `numeric(p,s)[]` recorded as text now delivers a list.

use crate::common::need::{
    ClickHouse, FakeGcs, InTurn, Mssql, MssqlCdc, Postgres, PostgresCdc, needs,
};
use crate::common::*;

const UNIT_CHANGED: Refused<'_> = Refused::by_code("RIVET_LOAD_COLUMN_UNIT_CHANGED", 5);

const KEPT: &str = "columns: { updated_at: timestamp, created_at: timestamp_tz, opened: time }";

const KEPT_SENTENCE: &str = "To keep microseconds, declare under the export's `columns:`";

const NANOS: &str = "columns: { updated_at: timestamp_ns, created_at: timestamp_tz_ns }";

const NANOS_SENTENCE: &str = "To keep nanoseconds, declare under the export's `columns:`";

/// A load spec recorded at microseconds meets a nanosecond probe: `run` and `check` refuse twice with the warehouse unchanged, and the printed declaration then delivers the source.
fn recorded_microseconds_refuse_a_nanosecond_run(kind: WarehouseKind) {
    let e = SqlEngine::Mssql;
    kind.needs_source::<()>(e.source_type());
    let Some(mut w) = Warehouse::of(kind, "unit") else {
        return;
    };
    let (table, _guard) = e.create(
        "unit",
        "id INT NOT NULL PRIMARY KEY, v INT NOT NULL, updated_at DATETIME2(7) NOT NULL, created_at DATETIMEOFFSET(7) NOT NULL, opened TIME(7) NOT NULL",
    );
    w.adopt(&table);
    e.exec(&format!(
        "INSERT INTO {table} VALUES (1, 1, '2026-08-01T22:00:00.555555', '2026-03-01T23:00:00.765432+00:00', '23:59:59.999999')"
    ));
    let mut rig = w.shape(
        e.staged(e.rig(&table), "incremental", &["cursor_column: v", KEPT]),
        "id",
    );
    rig.run_ok();
    w.load(&rig);
    let before = w.fingerprint(&rig, &table);
    rig.set_export_lines(&["cursor_column: v"]);
    e.exec(&format!(
        "UPDATE {table} SET v = 2, updated_at = '2026-08-02T22:00:00.123456', opened = '00:00:00.000001'"
    ));

    assert_refused(&rig.cli(&["check"]), UNIT_CHANGED);
    let text = rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        UNIT_CHANGED,
        vec![
            Remedy::wrong(
                "reset the export's state",
                Then::Refuses(UNIT_CHANGED),
                |rig| {
                    let reset = rig.cli(&["state", "reset", "--export", rig.export_name()]);
                    assert!(reset.status.success(), "state reset: {reset:?}");
                },
            ),
            Remedy::new(KEPT_SENTENCE, Then::DeliversTheSource, |rig| {
                rig.set_export_lines(&["cursor_column: v", KEPT]);
                rig.run_ok();
            })
            .in_place(),
        ],
    );
    assert!(
        text.contains("`opened: time`")
            && !text.contains("updated_at")
            && !text.contains("created_at"),
        "the refusal names the column whose unit changed and no other:\n{text}"
    );
    w.load(&rig);
    assert_eq!(
        w.pairs(&rig, &table, "id", "v", false, false),
        vec![(1, 2)],
        "the declared run loads into the table written before"
    );
    assert_ne!(before, w.fingerprint(&rig, &table), "the load wrote");
}

#[test]
#[ignore = "live: SQL Server + BigQuery"]
fn mssql_recorded_microseconds_refuse_a_nanosecond_run_bigquery() {
    recorded_microseconds_refuse_a_nanosecond_run(WarehouseKind::BigQuery);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_recorded_microseconds_refuse_a_nanosecond_run_clickhouse() {
    let (_mssql, _clickhouse, _gcs) = needs::<(Mssql, ClickHouse, FakeGcs)>();
    recorded_microseconds_refuse_a_nanosecond_run(WarehouseKind::ClickHouse);
}

/// A load spec recorded at nanoseconds, as 0.34.0 and 0.35.0 recorded an undeclared `datetime2(7)`, meets the microsecond default: `run` and `check` refuse twice with the warehouse unchanged, and the printed declaration then loads every digit into the same table.
#[test]
#[ignore = "live: requires docker compose stand"]
fn recorded_nanoseconds_refuse_a_microsecond_run_before_it_writes() {
    let (_mssql, _clickhouse, _gcs) = needs::<(Mssql, ClickHouse, FakeGcs)>();
    let e = SqlEngine::Mssql;
    let Some(mut w) = Warehouse::of(WarehouseKind::ClickHouse, "unitns") else {
        return;
    };
    let (table, _guard) = e.create(
        "unitns",
        "id INT NOT NULL PRIMARY KEY, v INT NOT NULL, updated_at DATETIME2(7) NOT NULL, created_at DATETIMEOFFSET(7) NOT NULL",
    );
    w.adopt(&table);
    e.exec(&add_rows_sql(
        &table,
        "VALUES (1, 1, '2026-08-01 22:00:00.5555555', '2026-03-01 23:00:00.7654321 +00:00')",
    ));
    let mut rig = w.shape(
        e.staged(e.rig(&table), "incremental", &["cursor_column: v", NANOS]),
        "id",
    );
    rig.run_ok();
    w.load(&rig);
    let before = w.fingerprint(&rig, &table);
    rig.set_export_lines(&["cursor_column: v"]);
    e.exec(&add_rows_sql(
        &table,
        "VALUES (2, 2, '2026-08-02 22:00:00.1234567', '2026-03-02 23:00:00.0000001 +00:00')",
    ));

    assert_refused(&rig.cli(&["check"]), UNIT_CHANGED);
    let text = rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        UNIT_CHANGED,
        vec![
            Remedy::wrong(
                "reset the export's state",
                Then::Refuses(UNIT_CHANGED),
                |rig| {
                    let reset = rig.cli(&["state", "reset", "--export", rig.export_name()]);
                    assert!(reset.status.success(), "state reset: {reset:?}");
                },
            ),
            Remedy::new(NANOS_SENTENCE, Then::DeliversTheSource, |rig| {
                rig.set_export_lines(&["cursor_column: v", NANOS]);
                rig.run_ok();
            })
            .in_place(),
        ],
    );
    assert!(
        text.contains("`updated_at: timestamp_ns`, `created_at: timestamp_tz_ns`"),
        "the refusal prints the declaration of every column:\n{text}"
    );
    assert_eq!(
        w.fingerprint(&rig, &table),
        before,
        "a refused run leaves the warehouse as it was"
    );
    w.load(&rig);
    assert_eq!(
        fine_rows(&w, &table),
        [
            "2026-08-01 22:00:00.555555500 2026-03-01 23:00:00.765432100",
            "2026-08-02 22:00:00.123456700 2026-03-02 23:00:00.000000100",
        ],
        "one table holds the rows of both runs with every digit"
    );
}

/// The two time columns of `table` in ClickHouse as text, in id order.
fn fine_rows(w: &Warehouse, table: &str) -> Vec<String> {
    let both = "concat(toString(updated_at), ' ', toString(created_at))";
    w.texts(table, "id", both)
        .into_iter()
        .map(|(id, v)| v.unwrap_or_else(|| panic!("row {id} holds a NULL")))
        .collect()
}

/// A change stream whose table was loaded at nanoseconds is refused before it writes once the default is microseconds, its checkpoint unmoved, and the printed declaration then loads the waiting change with every digit.
#[test]
#[ignore = "live: requires clickhouse + fake-gcs + mssql-cdc with SQL Server Agent"]
fn a_stream_of_recorded_nanoseconds_refuses_a_microsecond_run_before_it_writes() {
    let (_mssql_cdc, _clickhouse, _gcs) = needs::<(InTurn<MssqlCdc>, ClickHouse, FakeGcs)>();
    let Some(mut w) = Warehouse::of(WarehouseKind::ClickHouse, "unitcdc") else {
        return;
    };
    let mut scn = CdcScenario::mssql_with(
        "unitcdc",
        "id INT NOT NULL PRIMARY KEY, updated_at DATETIME2(7) NOT NULL, created_at DATETIMEOFFSET(7) NOT NULL",
        |rig, _| {
            w.shape(rig.cdc("initial: snapshot"), "id")
                .export_line(NANOS)
        },
    );
    let table = scn.table.clone();
    w.adopt(&table);
    scn.sql(&add_rows_sql(
        &format!("dbo.{table}"),
        "VALUES (1, '2026-08-01 22:00:00.5555555', '2026-03-01 23:00:00.7654321 +00:00')",
    ));
    scn.settle();
    scn.rig.run_ok();
    w.load(&scn.rig);
    let before = w.fingerprint(&scn.rig, &table);
    scn.sql(&add_rows_sql(
        &format!("dbo.{table}"),
        "VALUES (2, '2026-08-02 22:00:00.1234567', '2026-03-02 23:00:00.0000001 +00:00')",
    ));
    scn.settle();

    scn.rig.replace_export_line("columns:", "");
    assert_refused(&scn.rig.cli(&["check"]), UNIT_CHANGED);
    for _ in 0..2 {
        let refused = scn.rig.run();
        assert_refused(&refused, UNIT_CHANGED);
        let text = String::from_utf8_lossy(&refused.stderr).to_string();
        assert!(
            text.contains(NANOS_SENTENCE) && text.contains("`updated_at: timestamp_ns`"),
            "the refusal prints the declaration:\n{text}"
        );
    }
    assert_eq!(
        w.fingerprint(&scn.rig, &table),
        before,
        "a refused run leaves the warehouse as it was"
    );

    scn.rig.replace_export_line("", NANOS);
    scn.rig.run_ok();
    w.load(&scn.rig);
    assert_eq!(
        fine_rows(&w, &table),
        [
            "2026-08-01 22:00:00.555555500 2026-03-01 23:00:00.765432100",
            "2026-08-02 22:00:00.123456700 2026-03-02 23:00:00.000000100",
        ],
        "the change that waited is loaded with every digit"
    );
}

const TEXT: &str = "columns: { a: text }";

const UNDECLARED: &str = "# undeclared";

const TEXT_SENTENCE: &str = "To keep the text, declare under the export's `columns:` `a: text`";

const LIST_SENTENCE: &str = "drop the warehouse tables of the export and give it a new `name:` and a new `destination.prefix`";

/// Column `a` of `table` in ClickHouse: its type, and its values as text in id order.
fn array_rows(w: &Warehouse, table: &str) -> (String, Vec<String>) {
    let column = clickhouse_run_sql_json(&format!(
        "SELECT type FROM system.columns WHERE database = '{}' AND table = '{table}' AND name = 'a'",
        w.database()
    ));
    let of = column[0]["type"].as_str().expect("column a").to_string();
    let rows = w.texts(table, "id", "toString(a)").into_iter();
    let rows = rows.map(|(id, v)| v.unwrap_or_else(|| panic!("row {id} holds a NULL")));
    (of, rows.collect())
}

/// An export whose `numeric(10,2)[]` an earlier release loaded as text, undeclared again with a row waiting: `check` and two runs are refused with the warehouse unchanged, `a: text` loads the row into the same table as text, and the other way the message names delivers every row as a list, for the next run too. Column `b` has no declared precision and stays text.
fn a_recorded_text_array_is_refused_before_it_writes(w: &Warehouse, rig: &mut Rig, table: &str) {
    let before = w.fingerprint(rig, table);
    rig.replace_export_line("columns:", UNDECLARED);
    assert_refused(&rig.cli(&["check"]), UNIT_CHANGED);
    for _ in 0..2 {
        let refused = rig.run();
        assert_refused(&refused, UNIT_CHANGED);
        let text = String::from_utf8_lossy(&refused.stderr).to_string();
        assert!(
            text.contains(TEXT_SENTENCE) && text.contains(LIST_SENTENCE) && !text.contains("`b`"),
            "the refusal names both ways out, and no column that is still text:\n{text}"
        );
    }
    assert_eq!(
        w.fingerprint(rig, table),
        before,
        "a refused run leaves the warehouse as it was"
    );

    rig.replace_export_line(UNDECLARED, TEXT);
    rig.run_ok();
    w.load(rig);
    let (of, rows) = array_rows(w, table);
    assert!(of.contains("String"), "the table keeps the text: {of}");
    assert_eq!(rows, ["{1.50,NULL}", "{-3.25}"], "both runs in one table");

    rig.replace_export_line("columns:", UNDECLARED);
    assert_refused(&rig.run(), UNIT_CHANGED);
    w.start_over(rig, table);
    rig.rebuilt(|r| r.export_named(&unique_name("listed")));
    rig.run_ok();
    w.load(rig);
    assert_eq!(
        array_rows(w, table),
        (
            "Array(Nullable(Decimal(10, 2)))".to_string(),
            vec!["[1.5,NULL]".to_string(), "[-3.25]".to_string()]
        ),
        "the new export delivers the whole table as a list"
    );
    rig.run_ok();
}

/// An incremental export whose array an earlier release recorded as text.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_recorded_text_array_refuses_a_list_run_before_it_writes() {
    let (_postgres, _clickhouse, _gcs) = needs::<(Postgres, ClickHouse, FakeGcs)>();
    let e = SqlEngine::Pg;
    let Some(mut w) = Warehouse::of(WarehouseKind::ClickHouse, "arrtext") else {
        return;
    };
    let (table, _guard) = e.create(
        "arrtext",
        "id INT NOT NULL PRIMARY KEY, v INT NOT NULL, a NUMERIC(10,2)[] NOT NULL, b NUMERIC[] NOT NULL",
    );
    w.adopt(&table);
    e.exec(&add_rows_sql(
        &table,
        "VALUES (1, 1, '{1.50,NULL}', '{7.125}')",
    ));
    let mut rig = w.shape(
        e.staged(e.rig(&table), "incremental", &["cursor_column: v", TEXT]),
        "id",
    );
    rig.run_ok();
    w.load(&rig);
    e.exec(&add_rows_sql(&table, "VALUES (2, 2, '{-3.25}', '{7.125}')"));
    a_recorded_text_array_is_refused_before_it_writes(&w, &mut rig, &table);
}

/// A change stream whose array an earlier release recorded as text.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_of_a_recorded_text_array_refuses_a_list_run_before_it_writes() {
    let (_postgres, _clickhouse, _gcs) = needs::<(PostgresCdc, ClickHouse, FakeGcs)>();
    let Some(mut w) = Warehouse::of(WarehouseKind::ClickHouse, "arrcdc") else {
        return;
    };
    let mut scn = CdcScenario::pg_with(
        "arrcdc",
        "id INT NOT NULL PRIMARY KEY, a NUMERIC(10,2)[] NOT NULL, b NUMERIC[] NOT NULL",
        |rig, _| {
            w.shape(rig.cdc("initial: snapshot"), "id")
                .export_line(TEXT)
        },
    );
    let table = scn.table.clone();
    w.adopt(&table);
    scn.sql(&add_rows_sql(
        &table,
        "VALUES (1, '{1.50,NULL}', '{7.125}')",
    ));
    scn.rig.run_ok();
    w.load(&scn.rig);
    scn.sql(&add_rows_sql(&table, "VALUES (2, '{-3.25}', '{7.125}')"));
    a_recorded_text_array_is_refused_before_it_writes(&w, &mut scn.rig, &table);
}
