//! A SQL Server value a `timestamp_ns` override cannot hold is refused by code, never written as NULL.

use crate::common::need::*;
use crate::common::*;

/// One column type under its override: the in-range values, and the values past the nanosecond range.
struct Case {
    ty: &'static str,
    ovr: &'static str,
    plain: &'static str,
    in_range: &'static [&'static str],
    past: &'static [&'static str],
}

const CASES: &[Case] = &[
    Case {
        ty: "DATETIME2(7)",
        ovr: "timestamp_ns",
        plain: "'2024-02-29 12:34:56.123'",
        in_range: &[
            "'1677-09-21 00:12:43.1452242'",
            "'2024-02-29 12:34:56.1234567'",
            "'2262-04-11 23:47:16.8547758'",
        ],
        past: &["'1600-01-01'", "'2300-01-01'", "'9999-12-31 23:59:59.997'"],
    },
    Case {
        ty: "DATETIMEOFFSET(7)",
        ovr: "timestamp_tz_ns",
        plain: "'2024-02-29 12:34:56.123 +02:00'",
        in_range: &[
            "'1677-09-21 00:12:43.1452242 +00:00'",
            "'2024-02-29 12:34:56.1234567 +05:30'",
            "'2262-04-11 23:47:16.8547758 +00:00'",
        ],
        past: &["'2300-01-01 00:00:00.0000000 +02:00'"],
    },
    Case {
        ty: "DATETIME",
        ovr: "timestamp_ns",
        plain: "'2024-02-29 12:34:56.123'",
        in_range: &[
            "'1753-01-01'",
            "'2024-02-29 12:34:56.997'",
            "'2262-04-11 12:00:00'",
        ],
        past: &["'2300-01-01'", "'9999-12-31 23:59:59.997'"],
    },
];

/// A table `id, v` holding `values`, each cast to `ty`, then a NULL row; returns the guard.
fn table_of(ty: &str, values: &[&str]) -> (String, MssqlTable) {
    let cells: Vec<String> = values
        .iter()
        .map(|v| format!("CAST({v} AS {ty})"))
        .collect();
    table_holding(ty, &cells)
}

/// A table `id, v` holding `cells` as they are written, then a NULL row; returns the guard.
fn table_holding(ty: &str, cells: &[String]) -> (String, MssqlTable) {
    let table = unique_name("mssql_nsovr");
    mssql_exec(&format!(
        "CREATE TABLE dbo.{table} (id INT PRIMARY KEY, v {ty} NULL)"
    ));
    let guard = MssqlTable::adopt(table.clone());
    let rows = cells
        .iter()
        .enumerate()
        .map(|(i, cell)| format!("({}, {cell})", i + 1))
        .chain([format!("({}, NULL)", cells.len() + 1)])
        .collect::<Vec<_>>()
        .join(", ");
    mssql_exec(&format!("INSERT INTO dbo.{table} (id, v) VALUES {rows}"));
    (table, guard)
}

fn rig_for(table: &str, ovr: &str) -> Rig {
    Rig::mssql_batch(table)
        .no_oracle("the subject is the override's nanosecond reading, graded below by the server's DATEDIFF_BIG and DATEPART against the parquet nanosecond values")
        .export_line(&format!("columns: {{v: {ovr}}}"))
}

/// A value past 1677-09-21..2262-04-11 under the override is refused by code before any part is written; each remedy the text names delivers the source and a wrong one is walked.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_value_past_the_nanosecond_range_is_refused_and_never_written_as_null_mssql() {
    let _mssql = needs::<Mssql>();
    for case in CASES.iter().filter(|c| c.ovr == "timestamp_ns") {
        for past in case.past {
            let (table, _guard) = table_of(case.ty, &[case.plain, past]);
            let mut rig =
                Rig::mssql_batch(&table).export_line(&format!("columns: {{v: {}}}", case.ovr));
            let ctx = format!("{} {past}", case.ty);
            let first = rig.run();
            assert_refused(
                &first,
                Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5),
            );
            assert_eq!(
                files_with_extension(&rig.out_dir(), "parquet").len(),
                0,
                "{ctx}: nothing is written before the refusal"
            );
            let table_q = table.clone();
            let said = rig.refuses_twice_and_walks_out(
                &["run"],
                &[],
                Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5),
                vec![
                    Remedy::wrong(
                        "empties the destination and runs again",
                        Then::Refuses(Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5)),
                        |r| {
                            for f in std::fs::read_dir(r.out_dir()).expect("the destination").flatten() {
                                let _ = std::fs::remove_file(f.path());
                            }
                        },
                    ),
                    Remedy::new(
                        "Declare `v: text` under `columns:` and rivet delivers the server's own text for every row",
                        Then::DeliversTheSource,
                        |r| r.rebuilt(|rig| rig.restage("full", &["columns: {v: text}"])),
                    ),
                    Remedy::new("Declare the column `timestamp`", Then::DeliversTheSource, |r| {
                        r.rebuilt(|rig| rig.restage("full", &["columns: {v: timestamp}"]))
                    }),
                    Remedy::new("CAST it in the export's `query:`", Then::DeliversTheSource, move |r| {
                        r.rebuilt(|rig| {
                            rig.restage("full", &[]).query(&format!(
                                "SELECT id, CAST(v AS DATETIME2(6)) AS v FROM dbo.{table_q} ORDER BY id"
                            ))
                        })
                    }),
                ],
            );
            assert!(said.contains("column `v` holds "), "{ctx}: {said}");
            assert!(
                !said.contains("is for a batch export"),
                "{ctx}: `text` is read on a change stream too: {said}"
            );
        }
    }
}

/// A `datetimeoffset` declared `timestamp_tz_ns` past the nanosecond range is refused with the datetimeoffset wording, and the remedies the text names deliver.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_datetimeoffset_past_the_nanosecond_range_is_refused_with_the_datetimeoffset_wording() {
    let _mssql = needs::<Mssql>();
    let (table, _guard) = table_of(
        "DATETIMEOFFSET(7)",
        &[
            "'2024-02-29 12:34:56.1234560 +02:00'",
            "'2300-01-01 00:00:00.0000000 +02:00'",
        ],
    );
    let mut rig = Rig::mssql_batch(&table).export_line("columns: {v: timestamp_tz_ns}");
    let table_q = table.clone();
    let said = rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5),
        vec![
            Remedy::wrong(
                "empties the destination and runs again",
                Then::Refuses(Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5)),
                |r| {
                    for f in std::fs::read_dir(r.out_dir()).expect("the destination").flatten() {
                        let _ = std::fs::remove_file(f.path());
                    }
                },
            ),
            Remedy::new(
                "Declare `v: text` under `columns:`",
                Then::DeliversTheSource,
                |r| r.rebuilt(|rig| rig.restage("full", &["columns: {v: text}"])),
            ),
            Remedy::new("Declare the column `timestamp`", Then::DeliversTheSource, |r| {
                r.rebuilt(|rig| rig.restage("full", &["columns: {v: timestamp_tz}"]))
            }),
            Remedy::new("CAST it in the export's `query:`", Then::DeliversTheSource, move |r| {
                r.rebuilt(|rig| {
                    rig.restage("full", &[]).query(&format!(
                        "SELECT id, CAST(v AS DATETIMEOFFSET(6)) AS v FROM dbo.{table_q} ORDER BY id"
                    ))
                })
            }),
        ],
    );
    assert!(
        said.contains("`timestamp_tz` keeps microseconds and drops a finer part silently."),
        "{said}"
    );
}

/// The values at every end of `datetime2(7)` and `datetimeoffset(7)`, each with a 100 ns digit where the type holds one.
const EVERY_DATE: [&str; 5] = [
    "0001-01-01 00:00:00.0000001",
    "1600-01-01 00:00:00.1234567",
    "1969-12-31 23:59:59.9999999",
    "2300-01-01 00:00:00.0000000",
    "9999-12-31 23:59:59.9999999",
];

/// The ids under `dir` with `col` as `YYYY-MM-DD hh:mm:ss.ffffff`, in id order.
fn micros_text(dir: &std::path::Path, col: &str) -> Vec<String> {
    let ids = dir_parquet_display(dir, "id");
    let mut rows: Vec<(i64, String)> = ids
        .into_iter()
        .zip(dir_parquet_display(dir, col))
        .map(|(id, v)| {
            let v = v.unwrap_or_else(|| panic!("{col} of {id:?} is NULL"));
            let at = chrono::NaiveDateTime::parse_from_str(
                v.trim_end_matches('Z'),
                "%Y-%m-%dT%H:%M:%S%.f",
            )
            .unwrap_or_else(|e| panic!("{col} {v}: {e}"));
            let id = id.expect("an id").parse().expect("an integer id");
            (id, at.format("%Y-%m-%d %H:%M:%S%.6f").to_string())
        })
        .collect();
    rows.sort();
    rows.into_iter().map(|(_, v)| v).collect()
}

/// An undeclared `datetime2(7)` and `datetimeoffset(7)` deliver every date of the type at microseconds, cut and never rounded, alike on batch, on the baseline and in the stream; `check` warns of the cut digit and `check --strict` refuses it.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_fine_timestamp_is_microseconds_over_every_date_and_says_what_it_cuts() {
    use arrow::datatypes::{DataType, TimeUnit};
    let mssql_cdc = needs::<InTurn<MssqlCdc>>();
    let mut scn = CdcScenario::mssql_with(
        "finedt",
        "id BIGINT PRIMARY KEY, d DATETIME2(7) NOT NULL, o DATETIMEOFFSET(7) NOT NULL",
        |r, t| r.repoint(&format!("dbo.{t}")).cdc_line("initial: snapshot"),
    );
    let t = scn.table.clone();
    let insert = |from: usize| {
        let row = |(i, v): (usize, &&str)| {
            let values = format!("(id, d, o) VALUES ({}, '{v}', '{v} +00:00')", from + i);
            add_rows_sql(&format!("dbo.{t}"), &values)
        };
        EVERY_DATE.iter().enumerate().map(row).collect::<Vec<_>>()
    };
    let (first, second) = (insert(1), insert(EVERY_DATE.len() + 1));
    for sql in &first {
        scn.sql(sql);
    }
    scn.settle();
    scn.rig.run_ok();
    for sql in &second {
        scn.sql(sql);
    }
    scn.settle();
    scn.rig.run_ok();
    let batch = Rig::mssql_batch(&format!("dbo.{t}")).source_url(&mssql_cdc.url());
    batch.run_ok();

    let cut = |expr: &str| {
        mssql_cdc_query_strings(&format!(
            "SELECT LEFT(CONVERT(varchar(27), {expr}, 121), 26) FROM dbo.{t} ORDER BY id"
        ))
    };
    let snapshot = scn.rig.out_dir().join("snapshot");
    let half = EVERY_DATE.len();
    for (col, want, zone) in [
        ("d", cut("d"), None),
        (
            "o",
            cut("CAST(SWITCHOFFSET(o, '+00:00') AS DATETIME2(7))"),
            Some("UTC".into()),
        ),
    ] {
        let want_type = DataType::Timestamp(TimeUnit::Microsecond, zone);
        for dir in [batch.out_dir(), snapshot.clone(), scn.rig.out_dir()] {
            assert_eq!(
                parquet_column_type(&dir, col),
                want_type,
                "{col} in {dir:?}"
            );
        }
        assert_eq!(want.len(), 2 * half, "{col}: the source holds every row");
        assert_eq!(micros_text(&batch.out_dir(), col), want, "{col}: batch");
        assert_eq!(micros_text(&snapshot, col), want[..half], "{col}: baseline");
        let stream = scn.rig.out_dir();
        assert_eq!(micros_text(&stream, col), want[half..], "{col}: stream");
    }

    for (rig, leg) in [(&batch, "batch"), (&scn.rig, "cdc")] {
        let name = rig.export_name().to_string();
        let args = ["check", "--export", name.as_str(), "--type-report"];
        let said = rig.cli(&args);
        let text = String::from_utf8_lossy(&said.stdout).to_string();
        assert!(said.status.success(), "{leg}: {said:?}");
        assert!(
            text.contains("lossy") && text.contains("timestamp_ns"),
            "{leg}: the report says the column is cut and how to keep the digit:\n{text}"
        );
        assert_refused(
            &rig.run_args(&["--strict"]),
            Refused::by_code("RIVET_TYPE_UNSAFE_MAPPING", 1),
        );
    }
}

/// An incremental export over a fine timestamp delivered at microseconds stores every digit of its cursor: an idle run delivers no row again, and a row one 100 ns tick newer is delivered once, up to the last year of the type.
#[test]
#[ignore = "live: requires docker compose stand"]
fn an_idle_incremental_over_a_cut_cursor_delivers_nothing_again() {
    let _mssql = needs::<Mssql>();
    const SINGLE: &[&str] = &["cursor_column: at"];
    const COALESCE: &[&str] = &[
        "cursor_column: gone",
        "cursor_fallback_column: at",
        "incremental_cursor_mode: coalesce",
    ];
    for (ty, lines, declared) in [
        ("DATETIME2(7)", SINGLE, None),
        ("DATETIME2(7)", SINGLE, Some("columns: {at: timestamp}")),
        ("DATETIME2(7)", COALESCE, None),
        ("DATETIMEOFFSET(7)", SINGLE, None),
    ] {
        let case = format!("{ty} {lines:?} {declared:?}");
        let columns = format!("id INT PRIMARY KEY, at {ty} NOT NULL, gone {ty} NULL");
        let (table, _guard) = SqlEngine::Mssql.create("cutcursor", &columns);
        let lines: Vec<&str> = lines.iter().copied().chain(declared).collect();
        let rig = Rig::mssql_batch(&format!("dbo.{table}")).restage("incremental", &lines);
        let ids = || {
            let mut ids: Vec<i64> = dir_parquet_display(&rig.out_dir(), "id")
                .into_iter()
                .map(|id| id.expect("an id").parse().expect("an integer id"))
                .collect();
            ids.sort_unstable();
            ids
        };
        let mut want = Vec::new();
        for (at, next) in [
            ("2026-01-01 00:00:00.0000011", "2026-01-01 00:00:00.0000012"),
            ("2026-01-01 00:00:01.3333333", "2026-01-01 00:00:01.3333334"),
            ("9999-12-31 23:59:59.9999998", "9999-12-31 23:59:59.9999999"),
        ] {
            for value in [at, next] {
                let id = i64::try_from(want.len()).expect("a small id") + 1;
                SqlEngine::Mssql
                    .insert_rows(&table, "id, at", id..=id, |id| format!("({id}, '{value}')"));
                want.push(id);
                rig.run_ok();
                assert_eq!(ids(), want, "{case}: {value}");
                rig.run_ok();
                assert_eq!(ids(), want, "{case}: idle after {value}");
            }
        }
    }
}

/// A table of in-range values and a NULL delivers every value at its 100 ns tick and the NULL as NULL.
#[test]
#[ignore = "live: requires docker compose stand"]
fn in_range_values_under_the_override_keep_every_digit_and_null_stays_null() {
    let _mssql = needs::<Mssql>();
    for case in CASES {
        let (table, _guard) = table_of(case.ty, case.in_range);
        let rig = rig_for(&table, case.ovr);
        rig.run_ok();
        let want = sqlcmd_lines(
            "rivet-mssql-1",
            &format!(
                "SELECT CONCAT(id, '|', ISNULL(CAST(CAST(DATEDIFF_BIG(SECOND, CAST('1970-01-01' AS DATETIME2(7)), v) AS DECIMAL(38,0)) * 1000000000 \
                 + DATEPART(NANOSECOND, v) AS varchar(40)), 'NULL')) FROM dbo.{table} ORDER BY id"
            ),
        );
        let got: Vec<String> = dir_parquet_id_and_nanos(&rig.out_dir(), "v")
            .into_iter()
            .map(|(id, v)| format!("{id}|{}", v.map_or("NULL".to_string(), |n| n.to_string())))
            .collect();
        assert_eq!(got.len(), case.in_range.len() + 1, "{}: {got:?}", case.ty);
        assert_eq!(got, want, "{}", case.ty);
    }
}

/// A temporal column type with the values a nanosecond timestamp cannot hold and the ones it can.
struct TextCase {
    ty: &'static str,
    style: u8,
    values: &'static [&'static str],
}

const TEXT_CASES: &[TextCase] = &[
    TextCase {
        ty: "DATETIME2(7)",
        style: 121,
        values: &[
            "'0001-01-01 00:00:00.1234567'",
            "'1600-01-01 00:00:00.0000001'",
            "'2024-02-29 12:34:56.1234567'",
            "'2300-01-01 00:00:00'",
            "'9999-12-31 23:59:59.9999999'",
        ],
    },
    TextCase {
        ty: "DATETIMEOFFSET(7)",
        style: 121,
        values: &[
            "'0001-01-01 00:00:00.1234567 +00:00'",
            "'1600-01-01 00:00:00.0000001 +05:30'",
            "'2024-02-29 12:34:56.1234567 +02:00'",
            "'2300-01-01 00:00:00 -08:00'",
            "'9999-12-31 23:59:59.9999999 +00:00'",
        ],
    },
    TextCase {
        ty: "DATETIME2(3)",
        style: 121,
        values: &["'0001-01-01 00:00:00.123'", "'9999-12-31 23:59:59.999'"],
    },
    TextCase {
        ty: "DATETIME",
        style: 121,
        values: &[
            "'1753-01-01'",
            "'2024-02-29 12:34:56.997'",
            "'9999-12-31 23:59:59.997'",
        ],
    },
    TextCase {
        ty: "SMALLDATETIME",
        style: 120,
        values: &["'1900-01-01'", "'2024-02-29 12:34'", "'2079-06-06 23:59'"],
    },
];

/// A temporal column declared `text` delivers the server's own `CONVERT(varchar, v, style)` text (style 121, and 120 for SMALLDATETIME, whose precision is the minute) for every value, the year 0001 and 9999 included, and NULL as NULL.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_temporal_column_declared_text_is_delivered_as_the_servers_text() {
    let _mssql = needs::<Mssql>();
    for case in TEXT_CASES {
        let (table, _guard) = table_of(case.ty, case.values);
        let rig = Rig::mssql_batch(&table).export_line("columns: {v: text}");
        rig.run_ok();
        let want = sqlcmd_lines(
            "rivet-mssql-1",
            &format!(
                "SELECT ISNULL(CONVERT(varchar(40), v, {}), 'NULL') FROM dbo.{table} ORDER BY id",
                case.style
            ),
        );
        let got: Vec<String> = dir_parquet_display(&rig.out_dir(), "v")
            .into_iter()
            .map(|v| v.unwrap_or_else(|| "NULL".to_string()))
            .collect();
        assert_eq!(
            parquet_column_type(&rig.out_dir(), "v"),
            arrow::datatypes::DataType::Utf8,
            "{}",
            case.ty
        );
        assert_eq!(
            got, want,
            "{}: delivered text vs the server CONVERT text",
            case.ty
        );
    }
}

/// An integer, decimal or money column declared `text` on a batch export delivers the server's own `CONVERT` text for every value, and NULL as NULL.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_numeric_column_declared_text_is_delivered_as_the_servers_text() {
    let _mssql = needs::<Mssql>();
    for (ty, values, oracle) in CDC_TYPED_TEXT {
        let (table, _guard) = table_of(ty, values);
        let rig = Rig::mssql_batch(&table).export_line("columns: {v: text}");
        rig.run_ok();
        let want = sqlcmd_lines(
            "rivet-mssql-1",
            &format!("SELECT ISNULL({oracle}, 'NULL') FROM dbo.{table} ORDER BY id"),
        );
        let got: Vec<String> = dir_parquet_display(&rig.out_dir(), "v")
            .into_iter()
            .map(|v| v.unwrap_or_else(|| "NULL".to_string()))
            .collect();
        assert_eq!(got, want, "{ty}: delivered text vs the server CONVERT text");
    }
}

/// A temporal column declared `text` loads into `kind` and a second client reads back the server's own text, years 0001 and 9999 included.
fn text_loads_into(kind: WarehouseKind, case: &TextCase) {
    let Some(mut w) = Warehouse::of(kind, "mssqltxt") else {
        return;
    };
    let (table, _guard) = table_of(case.ty, case.values);
    w.adopt(&table);
    let rig = w.shape(
        Rig::mssql_batch(&table).export_line("columns: {v: text}"),
        "id",
    );
    rig.run_ok();
    w.load(&rig);
    let want = sqlcmd_lines(
        "rivet-mssql-1",
        &format!(
            "SELECT ISNULL(CONVERT(varchar(40), v, {}), 'NULL') FROM dbo.{table} ORDER BY id",
            case.style
        ),
    );
    let got: Vec<String> = w
        .texts(&table, "id", "v")
        .into_iter()
        .map(|(_, v)| v.unwrap_or_else(|| "NULL".to_string()))
        .collect();
    assert_eq!(
        got, want,
        "{} into {kind:?}: read back vs the server text",
        case.ty
    );
}

fn text_loads_every_case_into(kind: WarehouseKind) {
    for case in TEXT_CASES {
        text_loads_into(kind, case);
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_temporal_declared_text_loads_into_clickhouse_as_the_servers_text() {
    let (_mssql, _clickhouse, _gcs) = needs::<(Mssql, ClickHouse, FakeGcs)>();
    text_loads_every_case_into(WarehouseKind::ClickHouse);
}

#[test]
#[ignore = "live: requires docker compose mssql + BigQuery creds"]
fn a_temporal_declared_text_loads_into_bigquery_as_the_servers_text() {
    let _mssql = needs::<Mssql>();
    text_loads_every_case_into(WarehouseKind::BigQuery);
}

#[test]
#[ignore = "live: requires docker compose mssql + Snowflake creds"]
fn a_temporal_declared_text_loads_into_snowflake_as_the_servers_text() {
    let _mssql = needs::<Mssql>();
    text_loads_every_case_into(WarehouseKind::Snowflake);
}

const WIRE: Refused<'static> = Refused::by_code("RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);

fn cdc_scenario(
    label: &str,
    ty: &str,
    literal: &str,
    shape: impl FnOnce(Rig) -> Rig,
) -> CdcScenario {
    let mut scn =
        CdcScenario::mssql_with(label, &format!("id BIGINT PRIMARY KEY, v {ty}"), |r, t| {
            shape(r.repoint(&format!("dbo.{t}")))
        });
    insert_captured(&mut scn, 1, &[literal]);
    scn.settle();
    scn
}

/// One captured row `id, v` per literal, a statement each, the ids counted from `first`.
fn insert_captured(scn: &mut CdcScenario, first: usize, literals: &[&str]) {
    let t = scn.table.clone();
    for (id, literal) in (first..).zip(literals) {
        scn.sql(&format!(
            "INSERT INTO dbo.{t} (id, v) VALUES ({id}, {literal})"
        ));
    }
}

fn declared_text(rig: Rig) -> Rig {
    rig.export_line("columns:").export_line("  v: \"text\"")
}

/// The run, `doctor` and both `check` spellings refuse `rig`'s export by `WIRE`; returns the run's stderr.
fn refused_alike(rig: &Rig, name: &str) -> String {
    let run = rig.run_args(&["--export", name]);
    assert_refused(&run, WIRE);
    assert_refused(&rig.cli(&["check", "--export", name]), WIRE);
    assert_refused(
        &rig.cli(&["check", "--export", name, "--type-report"]),
        WIRE,
    );
    assert_refused(&rig.cli(&["doctor"]), WIRE);
    String::from_utf8_lossy(&run.stderr).into_owned()
}

/// `check`, `check --type-report` and `doctor` pass over `rig`'s export.
fn admitted_alike(rig: &Rig, name: &str) {
    for args in [
        vec!["check", "--export", name],
        vec!["check", "--export", name, "--type-report"],
        vec!["doctor"],
    ] {
        let out = rig.cli(&args);
        assert!(
            out.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

/// Where a refused text declaration is raised: the baseline leg of a CDC export, or a stream-only export.
#[derive(Clone, Copy)]
enum Leg {
    Baseline,
    StreamOnly,
}

impl Leg {
    fn shape(self, rig: Rig) -> Rig {
        match self {
            Leg::Baseline => declared_text(rig.cdc_line("initial: snapshot")),
            Leg::StreamOnly => declared_text(rig),
        }
    }

    fn declared_as(self) -> &'static str {
        match self {
            Leg::Baseline => "string",
            Leg::StreamOnly => "text",
        }
    }

    fn delivered(self, rig: &Rig) -> std::path::PathBuf {
        match self {
            Leg::Baseline => rig.out_dir().join("snapshot"),
            Leg::StreamOnly => rig.out_dir(),
        }
    }
}

const CDC_TEXT_UNREAD: &[(&str, &str, &str)] = &[
    ("DATE", "daten", "'1999-01-02'"),
    (
        "UNIQUEIDENTIFIER",
        "guid",
        "'550E8400-E29B-41D4-A716-446655440000'",
    ),
];

/// A date or a uniqueidentifier declared `text` is refused on the baseline leg and on a stream-only export by the batch table's own pair refusal, and removing the declaration delivers.
fn a_declared_text_over_a_date_or_a_guid_is_refused_on_every_cdc_leg(leg: Leg) {
    for (ty, native, literal) in CDC_TEXT_UNREAD {
        let mut scn = cdc_scenario("cdctxt_ug", ty, literal, |r| leg.shape(r));
        let name = scn.rig.export_name().to_string();
        let said = refused_alike(&scn.rig, &name);
        assert!(
            said.contains(&format!("column `v` is {native} (read as"))
                && said.contains(&format!("`columns:` declares it {}", leg.declared_as())),
            "{ty}: {said}"
        );
        assert!(said.contains("Remove the override"), "{ty}: {said}");
        assert_eq!(
            files_with_extension(&scn.rig.out_dir(), "parquet").len(),
            0,
            "{ty}: a refused declaration delivered a part"
        );
        scn.rig.replace_export_line("columns:", "");
        scn.rig.replace_export_line("  v:", "");
        admitted_alike(&scn.rig, &name);
        scn.rig.run_ok();
        assert_eq!(
            dir_parquet_display(&leg.delivered(&scn.rig), "id").len(),
            1,
            "{ty}: the declaration after the remedy"
        );
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_baseline_declared_text_over_a_date_or_a_guid_is_refused_and_its_remedy_delivers() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    a_declared_text_over_a_date_or_a_guid_is_refused_on_every_cdc_leg(Leg::Baseline);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_only_export_declared_text_over_a_date_or_a_guid_is_refused_and_its_remedy_delivers() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    a_declared_text_over_a_date_or_a_guid_is_refused_on_every_cdc_leg(Leg::StreamOnly);
}

const SERVER_TEXT: &str = "CONVERT(NVARCHAR(4000), v)";

/// The date-time text the batch export delivers, every fraction digit of the type.
const DATE_TIME_TEXT: &str = "CONVERT(NVARCHAR(4000), v, 121)";

const CDC_TYPED_TEXT: &[(&str, &[&str], &str)] = &[
    (
        "DATETIME2(7)",
        &[
            "'0001-01-01'",
            "'2024-02-29 13:14:15.1234567'",
            "'9999-12-31 23:59:59.9999999'",
        ],
        DATE_TIME_TEXT,
    ),
    (
        "DATETIMEOFFSET(7)",
        &[
            "'2024-02-29 13:14:15.1234567 +02:00'",
            "'9999-12-31 23:59:59 +00:00'",
        ],
        DATE_TIME_TEXT,
    ),
    (
        "DATETIME",
        &["'1753-01-01'", "'2024-02-29 13:14:15.003'"],
        DATE_TIME_TEXT,
    ),
    (
        "SMALLDATETIME",
        &["'2024-02-29 13:14'"],
        "CONVERT(NVARCHAR(4000), v, 120)",
    ),
    (
        "BIGINT",
        &["-9223372036854775808", "0", "9223372036854775807"],
        SERVER_TEXT,
    ),
    ("INT", &["-2147483648", "0", "2147483647"], SERVER_TEXT),
    ("SMALLINT", &["-32768", "0", "32767"], SERVER_TEXT),
    ("TINYINT", &["0", "255"], SERVER_TEXT),
    (
        "DECIMAL(18,4)",
        &["12.5", "-0.0001", "99999999999999.9999"],
        SERVER_TEXT,
    ),
    (
        "NUMERIC(18,4)",
        &["12.5", "-0.0001", "99999999999999.9999"],
        SERVER_TEXT,
    ),
    (
        "MONEY",
        &["12.34", "-0.0001", "922337203685477.5807"],
        "CONVERT(NVARCHAR(4000), v, 2)",
    ),
    (
        "SMALLMONEY",
        &["12.34", "214748.3647"],
        "CONVERT(NVARCHAR(4000), v, 2)",
    ),
];

const CDC_TYPED_TEXT_REFUSED: &[(&str, &str, &str)] = &[
    ("BIT", "1", "bitn (read as bool)"),
    ("FLOAT", "0.1", "float8 (read as float64)"),
    ("REAL", "0.1", "float4 (read as float32)"),
    ("TIME(7)", "'10:11:12'", "timen (read as time(microsecond))"),
    ("BINARY(8)", "0x00ff", "bigbinary (read as binary)"),
    ("VARBINARY(16)", "0xe9", "bigvarbin (read as binary)"),
    ("IMAGE", "0xe9", "image (read as binary)"),
];

/// Declared `text` over each admitted typed column on a CDC export with a baseline: both legs deliver every value as the server's own text.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_baseline_and_a_stream_deliver_one_spelling_of_a_text_over_a_typed_column() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    for (ty, values, server_text) in CDC_TYPED_TEXT {
        let label = ty.split('(').next().unwrap_or(ty).to_lowercase();
        let mut scn = CdcScenario::mssql_with(
            &format!("cdctyp_{label}"),
            &format!("id BIGINT PRIMARY KEY, v {ty}"),
            |r, t| declared_text(r.repoint(&format!("dbo.{t}")).cdc_line("initial: snapshot")),
        );
        let t = scn.table.clone();
        for (i, lit) in values.iter().enumerate() {
            scn.sql(&format!(
                "INSERT INTO dbo.{t} (id, v) VALUES ({}, {lit})",
                i + 1
            ));
        }
        scn.settle();
        scn.rig.run_ok();
        for (i, lit) in values.iter().enumerate() {
            scn.sql(&format!(
                "INSERT INTO dbo.{t} (id, v) VALUES ({}, {lit})",
                values.len() + i + 1
            ));
        }
        scn.settle();
        scn.rig.run_ok();
        let want: std::collections::BTreeSet<String> =
            mssql_cdc_query_strings(&format!("SELECT DISTINCT {server_text} FROM dbo.{t}"))
                .into_iter()
                .collect();
        let delivered = |col: &str| -> Vec<Option<String>> {
            let mut all = dir_parquet_display(&scn.rig.out_dir(), col);
            all.extend(dir_parquet_display(&Leg::Baseline.delivered(&scn.rig), col));
            all
        };
        let got: std::collections::BTreeSet<String> =
            delivered("v").into_iter().flatten().collect();
        let ids: std::collections::BTreeSet<_> = delivered("id").into_iter().collect();
        assert_eq!(
            ids.len(),
            values.len() * 2,
            "{ty}: the stream delivers every row"
        );
        assert_eq!(got, want, "{ty}: one spelling per value across both legs");
    }
}

/// Declared `text` over a typed column the stream spells otherwise is refused on the baseline by the run, `doctor` and both `check` spellings.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_declared_text_over_a_typed_column_the_stream_spells_otherwise_is_refused_on_the_baseline() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    for (ty, literal, read) in CDC_TYPED_TEXT_REFUSED {
        let label = ty.split('(').next().unwrap_or(ty).to_lowercase();
        let scn = cdc_scenario(&format!("cdctyr_{label}"), ty, literal, |r| {
            Leg::Baseline.shape(r)
        });
        let name = scn.rig.export_name().to_string();
        let said = refused_alike(&scn.rig, &name);
        assert!(
            said.contains(&format!(
                "column `v` is {read} and `columns:` declares it string — Mssql does not convert that pair, and writing it as NULL would lose every value. Remove the override, or CAST the column to the declared type in the export's `query:` (a `mode: cdc` export has no `query:`: remove the override)."
            )),
            "{ty}: {said}"
        );
    }
}

/// What a batch export delivers for a `datetimeoffset(7)` with a 100 ns digit: `text` keeps the server's text, `timestamp_tz` drops the digit.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_batch_datetimeoffset_keeps_its_100_ns_digit_only_as_text() {
    let _mssql = needs::<Mssql>();
    let (table, _guard) = table_of(
        "DATETIMEOFFSET(7)",
        &["'2300-01-01 00:00:00.0000001 +02:00'"],
    );
    for (declared, want) in [
        ("text", "2300-01-01 00:00:00.0000001 +02:00"),
        ("timestamp_tz", "2299-12-31T22:00:00Z"),
    ] {
        let mut rig = Rig::mssql_batch(&table).export_line(&format!("columns: {{v: {declared}}}"));
        if declared == "timestamp_tz" {
            rig = rig.no_oracle("a declared microsecond timestamp drops the 100 ns digit by design; the oracle flags it and this cell asserts the delivered value");
        }
        rig.run_ok();
        assert_eq!(
            dir_parquet_display(&rig.out_dir(), "v"),
            vec![Some(want.to_string()), None],
            "{declared}"
        );
    }
}

/// What a stream-only export delivers for a `datetimeoffset(7)` past the nanosecond range: `timestamp_tz_ns` is refused, `text` delivers the server's own text as the batch export does, and the default and `timestamp_tz` deliver the instant.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_stream_only_datetimeoffset_past_the_nanosecond_range_is_delivered_as_text_or_timestamp_tz() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    let literal = "'2300-01-01 00:00:00.0000001 +02:00'";
    let scn = cdc_scenario("cdcoff_ms", "DATETIMEOFFSET(7)", literal, |r| {
        r.export_line("columns: {v: timestamp_tz_ns}")
    });
    assert_refused(
        &scn.rig.run(),
        Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5),
    );
    let scn = cdc_scenario("cdcoff_ms", "DATETIMEOFFSET(7)", literal, declared_text);
    scn.rig.run_ok();
    assert_eq!(
        dir_parquet_display(&scn.rig.out_dir(), "v"),
        vec![Some(literal.trim_matches('\'').to_string())],
        "text"
    );
    let scn = cdc_scenario("cdcoff_ms", "DATETIMEOFFSET(7)", literal, |r| {
        r.export_line("columns:")
            .export_line("  v: \"timestamp_tz\"")
            .no_oracle("a declared microsecond timestamp drops the 100 ns digit by design; the oracle flags it and this cell asserts the delivered value")
    });
    scn.rig.run_ok();
    assert_eq!(
        dir_parquet_display(&scn.rig.out_dir(), "v"),
        vec![Some("2299-12-31T22:00:00Z".to_string())],
        "timestamp_tz"
    );
}

/// A CDC baseline leg declared `text` over a text column, or `timestamp_ns` over a `datetime2(7)`, is delivered as before.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_baseline_declared_over_a_text_column_or_a_nanosecond_timestamp_is_delivered() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    for (ty, literal, declared, want) in [
        ("NVARCHAR(40)", "N'abc'", "text", "abc"),
        (
            "DATETIME2(7)",
            "'2024-02-29 12:34:56.1234567'",
            "timestamp_ns",
            "2024-02-29T12:34:56.123456700",
        ),
    ] {
        let scn = cdc_scenario("cdcnbr_ms", ty, literal, |r| {
            r.cdc_line("initial: snapshot")
                .export_line("columns:")
                .export_line(&format!("  v: \"{declared}\""))
        });
        scn.rig.run_ok();
        assert_eq!(
            dir_parquet_display(&scn.rig.out_dir().join("snapshot"), "v"),
            vec![Some(want.to_string())],
            "{ty} {declared}"
        );
    }
}

/// A CDC baseline leg declared `text` over a `date` is still refused by the batch table's own message, not the baseline guard's.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_cdc_baseline_declared_text_over_a_date_keeps_the_batch_tables_refusal() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    let scn = cdc_scenario("cdcdate_ms", "DATE", "'2024-02-29'", |r| {
        declared_text(r.cdc_line("initial: snapshot"))
    });
    let name = scn.rig.export_name().to_string();
    let said = refused_alike(&scn.rig, &name);
    assert!(!said.contains("the baseline leg would deliver"), "{said}");
}

/// A wire type whose text may hold what its encoding does not allow, how such a value is written, its bytes, and the cast that delivers them.
const BROKEN_TEXTS: &[(&str, &str, &[u8], &str)] = &[
    (
        "NVARCHAR(20)",
        "NCHAR(0xD83D) + N'x'",
        b"\x3d\xd8x\0",
        "[v]",
    ),
    (
        "NVARCHAR(MAX)",
        "N'x' + NCHAR(0xDE00)",
        b"x\0\x00\xde",
        "[v]",
    ),
    ("NCHAR(2)", "NCHAR(0xD83D) + N'x'", b"\x3d\xd8x\0", "[v]"),
    (
        "NTEXT",
        "NCHAR(0xD83D) + N'x'",
        b"\x3d\xd8x\0",
        "CAST([v] AS nvarchar(max))",
    ),
    (
        "SQL_VARIANT",
        "CAST(NCHAR(0xD83D) + N'x' AS NVARCHAR(20))",
        b"\x3d\xd8x\0",
        "[v]",
    ),
    (
        "VARCHAR(20) COLLATE Japanese_CI_AS",
        "0x6181FF",
        b"a\x81\xff",
        "[v]",
    ),
];

/// A text that is not valid in its own encoding is refused by code and by the name of its column, on a whole table and on chunks by a key; the cast the text names delivers the server's bytes.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_text_with_no_utf8_form_is_refused_by_the_name_of_its_column() {
    let _mssql = needs::<Mssql>();
    let same = Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
    for (ty, value, bytes, read) in BROKEN_TEXTS {
        let (table, _guard) = table_holding(ty, &[value.to_string()]);
        let keyed = Rig::mssql_batch(&table)
            .restage("chunked", &["chunk_by_key: id"])
            .run();
        assert_refused(&keyed, same);
        let cast = format!(
            "SELECT id, CAST({read} AS varbinary(max)) AS [v] FROM dbo.{table} ORDER BY id"
        );
        let mut rig = Rig::mssql_batch(&table);
        let said = rig.refuses_twice_and_walks_out(
            &["run"],
            &[],
            same,
            vec![
                Remedy::wrong("runs again as it is", Then::Refuses(same), |_| {}),
                Remedy::new(
                    "`CAST([v] AS varbinary(max)) AS [v]` in the export's `query:`",
                    Then::DeliversTheSource,
                    |r| r.rebuilt(|rig| rig.query(&cast)),
                ),
            ],
        );
        assert!(said.contains("column `v` holds a text"), "{ty}: {said}");
        let parts = read_all_parts(&rig.out_dir());
        let held = parts.last().expect("a delivered part");
        let held = held.column_by_name("v").expect("the cast column");
        let held = held
            .as_any()
            .downcast_ref::<arrow::array::BinaryArray>()
            .expect("bytes");
        assert_eq!(held.value(0), *bytes, "{ty}: the server's bytes");
        assert!(said.contains("Correct the value at the source"), "{said}");
        SqlEngine::Mssql.exec(&format!("UPDATE dbo.{table} SET v = 'x'"));
        Rig::mssql_batch(&table).run_ok();
    }
}

/// A captured text that is not valid in its own encoding stops the stream by code and by the name of its column, and the value corrected at the source alone does not lift it, because the change table keeps the old one; the re-baseline the text names delivers the source.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_captured_text_with_no_utf8_form_is_refused_until_the_stream_is_rebaselined() {
    let _mssql_cdc = needs::<InTurn<MssqlCdc>>();
    let mut s = cdc_scenario("cdc_badtext", "NVARCHAR(20)", "N'a'", |r| {
        r.cdc_line("initial: snapshot")
    });
    let table = s.table.clone();
    insert_captured(&mut s, 2, &["NCHAR(0xD83D) + N'x'"]);
    s.settle();
    let baseline = Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
    assert_refused(&s.rig.run(), baseline);
    s.sql(&format!("DELETE FROM dbo.{table} WHERE id = 2"));
    s.settle();
    s.rig.run_ok();
    insert_captured(&mut s, 2, &["NCHAR(0xD83D) + N'x'"]);
    s.sql(&format!("DELETE FROM dbo.{table} WHERE id = 2"));
    insert_captured(&mut s, 2, &["N'x'"]);
    s.settle();
    let same = Refused::by_code("RIVET_SOURCE_CDC_CELL_UNSUPPORTED", 5);
    let said = s.rig.refuses_twice_and_walks_out(
        &["run"],
        &[],
        same,
        vec![
            Remedy::wrong(
                "corrects the value and runs again",
                Then::Refuses(same),
                |_| {},
            ),
            Remedy::new(
                "Re-baseline the stream in one run",
                Then::DeliversTheSource,
                |r| apply_rebaseline_remedy(r, true),
            ),
        ],
    );
    assert!(said.contains("column `v` holds a text"), "{said}");
}
