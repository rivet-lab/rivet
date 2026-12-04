//! A `columns:` override whose outcome could depend on the value is refused by its types alone, so `check` and the run read one table and give one answer, whatever the rows hold.

use crate::check_override_wire::check_and_run_refuse_alike_of;
use crate::common::*;
use crate::live_int_to_float_override::readback_only;

const WIRE: Refused<'static> = Refused::by_code("RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);

/// One pair: the source column's DDL type, the value it holds, the declared type, and the value the remedy delivers.
type Pair<'a> = (&'a str, &'a str, &'a str, &'a str);

/// The run and both `check` spellings refuse `rig` by the table's code, and the refusal names a remedy that keeps the type or derives it in the query.
fn refused_by_type(rig: &Rig, what: &str) {
    let said = check_and_run_refuse_alike_of(rig, rig.export_name(), WIRE);
    assert!(
        said.contains("keep the source's own type") && said.contains("in the export's `query:`"),
        "{what}: {said}"
    );
}

/// The same rig with the override removed, run right after the refusal with nothing reset, delivers `value` as the source holds it.
fn the_remedy_delivers(rig: &mut Rig, column: &str, value: &str, what: &str) {
    rig.set_export_lines(&[]);
    rig.run_ok();
    assert_eq!(
        dir_parquet_display(&rig.out_dir(), column),
        vec![Some(value.to_string())],
        "{what}: remedy"
    );
}

fn mysql_pair((ty, value, declared, delivered): Pair<'_>) {
    use mysql::prelude::Queryable;
    let table = unique_name("opt_my");
    let mut conn = mysql_connect();
    conn.query_drop(format!("CREATE TABLE {table} (c {ty} NULL)"))
        .unwrap();
    let _guard = MysqlTable::adopt(table.clone());
    conn.query_drop(format!("INSERT INTO {table} (c) VALUES ({value})"))
        .unwrap();
    let mut rig = readback_only(Rig::mysql_batch(&table).mode("full"))
        .export_line(&format!("columns: {{c: {declared}}}"));
    let what = format!("mysql {ty} -> {declared}");
    refused_by_type(&rig, &what);
    the_remedy_delivers(&mut rig, "c", delivered, &what);
}

/// A MySQL integer or bit column under a narrower integer, or a `bool`, is refused by type though the value fits; `check` and the run agree.
#[test]
#[ignore = "live: mysql"]
fn an_integer_pair_that_could_lose_a_value_is_refused_by_type_mysql() {
    require_alive(LiveService::Mysql);
    for pair in [
        ("BIGINT UNSIGNED", "1", "bool", "1"),
        (
            "BIGINT UNSIGNED",
            "18446744073709551615",
            "bool",
            "18446744073709551615",
        ),
        ("BIGINT UNSIGNED", "1", "int64", "1"),
        ("BIGINT UNSIGNED", "1", "int32", "1"),
        ("BIT(64)", "b'101'", "bool", "5"),
        ("BIT(64)", "b'101'", "int64", "5"),
        ("BIT(64)", "b'101'", "int32", "5"),
        ("BIT(64)", "b'101'", "int16", "5"),
        ("INT", "1", "bool", "1"),
        ("BIGINT", "1", "bool", "1"),
        ("BIGINT", "1", "int32", "1"),
        ("INT", "1", "int16", "1"),
        (
            "TIMESTAMP NULL",
            "'2024-01-02 03:04:05'",
            "date",
            "2024-01-02T03:04:05Z",
        ),
    ] {
        mysql_pair(pair);
    }
}

/// A MySQL integer pair every value of the source fits is still delivered, equal to the source.
#[test]
#[ignore = "live: mysql"]
fn an_integer_pair_that_holds_every_value_is_delivered_equal_mysql() {
    require_alive(LiveService::Mysql);
    use mysql::prelude::Queryable;
    for (ty, value, declared, want) in [
        ("BIGINT", "-7", "int64", "-7"),
        ("INT", "7", "int64", "7"),
        ("SMALLINT", "7", "int32", "7"),
        (
            "BIGINT UNSIGNED",
            "18446744073709551615",
            "decimal(20,0)",
            "18446744073709551615",
        ),
        ("BIT(16)", "b'101'", "int64", "5"),
        ("BIT(64)", "b'101'", "binary", "0000000000000005"),
    ] {
        let table = unique_name("opt_myn");
        let mut conn = mysql_connect();
        conn.query_drop(format!("CREATE TABLE {table} (c {ty} NULL)"))
            .unwrap();
        let _guard = MysqlTable::adopt(table.clone());
        conn.query_drop(format!("INSERT INTO {table} (c) VALUES ({value})"))
            .unwrap();
        let rig = readback_only(Rig::mysql_batch(&table).mode("full"))
            .export_line(&format!("columns: {{c: \"{declared}\"}}"));
        rig.run_ok();
        let got = dir_parquet_display(&rig.out_dir(), "c");
        assert_eq!(got.len(), 1, "{ty} -> {declared}");
        assert_eq!(
            got[0].as_deref().map(str::to_lowercase),
            Some(want.to_string()),
            "{ty} -> {declared}"
        );
    }
}

fn query_pair(make: fn(&str) -> Rig, sql: &str, column: &str, declared: &str, delivered: &str) {
    let name = unique_name("opt_q");
    let mut rig = readback_only(make(&name).query(sql).mode("full"))
        .export_line(&format!("columns: {{{column}: \"{declared}\"}}"));
    let what = format!("{sql} -> {declared}");
    refused_by_type(&rig, &what);
    the_remedy_delivers(&mut rig, column, delivered, &what);
}

/// A PostgreSQL integer under a narrower integer is refused by type though the value fits.
#[test]
#[ignore = "live: postgres"]
fn an_integer_pair_that_could_lose_a_value_is_refused_by_type_postgres() {
    require_alive(LiveService::Postgres);
    for (sql, declared) in [
        ("SELECT CAST(1 AS BIGINT) AS c", "int32"),
        ("SELECT CAST(1 AS BIGINT) AS c", "int16"),
        ("SELECT CAST(1 AS INTEGER) AS c", "int16"),
        ("SELECT TIMESTAMP '2024-01-02 03:04:05' AS c", "date"),
    ] {
        let delivered = if declared == "date" {
            "2024-01-02T03:04:05"
        } else {
            "1"
        };
        query_pair(Rig::pg_batch, sql, "c", declared, delivered);
    }
}

/// A SQL Server integer or date-time under a narrower type is refused by type; `check` and the run agree.
#[test]
#[ignore = "live: mssql"]
fn an_integer_pair_that_could_lose_a_value_is_refused_by_type_mssql() {
    require_alive(LiveService::Mssql);
    for (sql, declared, delivered) in [
        ("SELECT CAST(1 AS BIGINT) AS c", "int32", "1"),
        ("SELECT CAST(1 AS INT) AS c", "int16", "1"),
        ("SELECT CAST(1 AS BIGINT) AS c", "bool", "1"),
        (
            "SELECT CAST('2024-01-02T00:00:00' AS DATETIME2(3)) AS c",
            "date",
            "2024-01-02T00:00:00",
        ),
    ] {
        query_pair(Rig::mssql_batch, sql, "c", declared, delivered);
    }
}

/// An Oracle DATE or TIMESTAMP under `date` is refused by type, a midnight value included.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: oracle"]
fn a_timestamp_under_a_date_override_is_refused_by_type_oracle() {
    require_alive(LiveService::Oracle);
    for sql in [
        "SELECT TIMESTAMP '2024-01-02 00:00:00' AS c FROM dual",
        "SELECT TIMESTAMP '2024-01-02 10:30:00' AS c FROM dual",
        "SELECT DATE '2024-01-02' AS c FROM dual",
    ] {
        let delivered = match sql {
            s if s.contains("10:30") => "2024-01-02T10:30:00.000000000",
            s if s.starts_with("SELECT DATE") => "2024-01-02T00:00:00",
            _ => "2024-01-02T00:00:00.000000000",
        };
        query_pair(Rig::oracle_batch, sql, "C", "date", delivered);
    }
}

/// The verdict of `check` is the run's however often it is asked: twenty checks over rows whose order the engine chooses give one answer.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: oracle"]
fn twenty_checks_over_an_oracle_table_give_the_runs_one_verdict() {
    require_alive(LiveService::Oracle);
    let name = unique_name("opt_or20");
    let rig = readback_only(
        Rig::oracle_batch(&name)
            .query(
                "SELECT TIMESTAMP '2024-01-02 00:00:00' + NUMTODSINTERVAL(LEVEL - 1, 'HOUR') AS c \
                 FROM dual CONNECT BY LEVEL <= 3",
            )
            .mode("full"),
    )
    .export_line("columns: {C: \"date\"}");
    let said = |text: String| {
        text.lines()
            .filter(|l| l.contains("column `C`"))
            .map(|l| l.split_once("] ").map_or(l, |(_, rest)| rest).to_string())
            .collect::<Vec<_>>()
    };
    let want = said(check_and_run_refuse_alike_of(&rig, &name, WIRE));
    assert!(!want.is_empty());
    for _ in 0..20 {
        assert_eq!(said(check_and_run_refuse_alike_of(&rig, &name, WIRE)), want);
    }
}

/// The exit code and first coded refusal of one invocation.
fn verdict_of(out: &std::process::Output) -> (Option<i32>, String) {
    let said = String::from_utf8_lossy(&out.stderr);
    let code = said
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .find(|w| w.starts_with("RIVET_"))
        .unwrap_or("none");
    (out.status.code(), code.to_string())
}

/// A pair that still reads a value is probed on the first row in order of the overridden column, so twenty checks give the verdict of the run, whichever row the engine would have returned first.
fn twenty_checks_give_the_runs_verdict(rig: &Rig, name: &str) {
    let run = verdict_of(&rig.run_args(&["--export", name]));
    assert_ne!(
        run.0,
        Some(0),
        "the run refuses the first row in order: {run:?}"
    );
    for _ in 0..20 {
        assert_eq!(verdict_of(&rig.cli(&["check", "--export", name])), run);
    }
}

/// A text column whose first value in order is no integer is refused by `check` as by the run, every time.
#[test]
#[ignore = "live: mysql"]
fn the_ordered_probe_gives_one_verdict_for_a_text_under_an_integer_mysql() {
    require_alive(LiveService::Mysql);
    let name = unique_name("opt_prb_my");
    let rig = readback_only(
        Rig::mysql_batch(&name)
            .query(
                "SELECT 'x' AS c UNION ALL SELECT '7' UNION ALL SELECT ' bad' UNION ALL SELECT '1'",
            )
            .mode("full"),
    )
    .export_line("columns: {c: int64}");
    twenty_checks_give_the_runs_verdict(&rig, &name);
}

/// A RAW column whose first value in order is no 16-byte uuid is refused by `check` as by the run, every time.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: oracle"]
fn the_ordered_probe_gives_one_verdict_for_a_raw_under_a_uuid_oracle() {
    require_alive(LiveService::Oracle);
    let name = unique_name("opt_prb_or");
    let rig = readback_only(
        Rig::oracle_batch(&name)
            .query(
                "SELECT HEXTORAW('11111111111111111111111111111111') AS c FROM dual \
                 UNION ALL SELECT HEXTORAW('00') FROM dual \
                 UNION ALL SELECT HEXTORAW('22222222222222222222222222222222') FROM dual",
            )
            .mode("full"),
    )
    .export_line("columns: {C: uuid}");
    twenty_checks_give_the_runs_verdict(&rig, &name);
}

/// A CDC export refuses the pair on the baseline leg and on a stream-only export alike: the run and both `check` spellings, with the remedy.
fn refused_alike_on_every_leg(
    baseline: CdcScenario,
    stream: CdcScenario,
    column: &str,
    literal: &str,
    delivered: &str,
    qualified: impl Fn(&str) -> String,
) {
    for (mut scn, anchored) in [(baseline, false), (stream, true)] {
        if anchored {
            scn.rig.run_ok();
        }
        let t = qualified(&scn.table);
        scn.sql(&format!("INSERT INTO {t} (id, v) VALUES (1, {literal})"));
        scn.settle();
        if anchored {
            scn.rig
                .amend_export_lines(&["columns:", &format!("  {column}: \"bool\"")]);
        }
        let rig =
            crate::check_override_wire_cdc::a_refused_baseline_may_leave_its_schema_and_checkpoint(
                scn.rig,
            );
        refused_by_type(&rig, "cdc");
        let mut rig = rig;
        rig.set_export_lines(&[]);
        rig.amend_export_lines(&[]);
        rig.run_ok();
        let mut got = dir_parquet_display(&rig.out_dir(), column);
        got.extend(dir_parquet_display(&rig.out_dir().join("snapshot"), column));
        assert!(
            !got.is_empty() && got.iter().all(|v| v.as_deref() == Some(delivered)),
            "cdc remedy: {got:?}"
        );
    }
}

fn declared_bool(r: Rig, column: &str) -> Rig {
    readback_only(r)
        .export_line("columns:")
        .export_line(&format!("  {column}: \"bool\""))
}

/// An integer under `bool` is refused alike on the baseline leg and the stream of a MySQL export.
#[test]
#[ignore = "live: requires docker compose --profile cdc mysql-cdc"]
fn an_integer_under_bool_is_refused_alike_on_every_leg_mysql() {
    let make = |snap: bool| {
        CdcScenario::mysql_with(
            "opt_cdc_my",
            "id INT PRIMARY KEY, v BIGINT UNSIGNED NULL",
            move |r, _| {
                if snap {
                    declared_bool(r.cdc_line("initial: snapshot"), "v")
                } else {
                    readback_only(r)
                }
            },
        )
    };
    refused_alike_on_every_leg(make(true), make(false), "v", "1", "1", str::to_string);
}

/// An integer under `bool` is refused alike on the baseline leg and the stream of a PostgreSQL export.
#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn an_integer_under_bool_is_refused_alike_on_every_leg_postgres() {
    let make = |snap: bool| {
        CdcScenario::pg_with("opt_cdc_pg", "id BIGINT PRIMARY KEY, v INT", move |r, _| {
            if snap {
                declared_bool(r.cdc_line("initial: snapshot"), "v")
            } else {
                readback_only(r)
            }
        })
    };
    refused_alike_on_every_leg(make(true), make(false), "v", "1", "1", str::to_string);
}

/// An integer under `bool` is refused alike on the baseline leg and the stream of a SQL Server export.
#[test]
#[ignore = "live: requires docker compose mssql (CDC)"]
fn an_integer_under_bool_is_refused_alike_on_every_leg_mssql() {
    let _serial = cross_process_serial("mssql_cdc");
    let make = |snap: bool| {
        CdcScenario::mssql_with("opt_cdc_ms", "id BIGINT PRIMARY KEY, v INT", move |r, t| {
            let r = r.repoint(&format!("dbo.{t}"));
            if snap {
                declared_bool(r.cdc_line("initial: snapshot"), "v")
            } else {
                readback_only(r)
            }
        })
    };
    refused_alike_on_every_leg(make(true), make(false), "v", "1", "1", |t| {
        format!("dbo.{t}")
    });
}

/// An integer under `bool` is refused alike on the baseline leg and the stream of an Oracle export.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle (LogMiner)"]
fn an_integer_under_bool_is_refused_alike_on_every_leg_oracle() {
    let _serial = cross_process_serial("oracle_cdc");
    let make = |snap: bool| {
        CdcScenario::oracle_with("opt_cdc_or", move |r, _| {
            if snap {
                declared_bool(r.cdc_line("initial: snapshot"), "V")
            } else {
                readback_only(r)
            }
        })
    };
    refused_alike_on_every_leg(make(true), make(false), "V", "1", "1", str::to_string);
}
