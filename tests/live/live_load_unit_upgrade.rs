//! An upgrade that re-types a recorded column is refused before anything is written: SQL Server `time(7)` / `datetime2(7)` / `datetimeoffset(7)` recorded at microseconds now deliver nanoseconds.

use crate::common::need::{ClickHouse, FakeGcs, Mssql, needs};
use crate::common::*;

const UNIT_CHANGED: Refused<'_> = Refused::by_code("RIVET_LOAD_COLUMN_UNIT_CHANGED", 5);

const KEPT: &str = "columns: { updated_at: timestamp, created_at: timestamp_tz, opened: time }";

const KEPT_SENTENCE: &str = "To keep microseconds, declare under the export's `columns:`";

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
        text.contains("`updated_at`")
            && text.contains("`created_at`")
            && text.contains("`opened: time`"),
        "the refusal names every column:\n{text}"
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
