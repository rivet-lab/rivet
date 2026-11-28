//! SQL Server `sql_variant` and CLR UDT columns are delivered as text, batch and CDC.
//!
//! tiberius 0.12 panicked (`unimplemented!`) on a `sql_variant` cell and batch had to
//! refuse the column up front; CDC had no guard at all. The oracle is the server's own
//! rendering through `sqlcmd`: `CONVERT(nvarchar(4000), v, 121)` (ISO for temporals)
//! for the variant, and the lowercase hex of `CAST(x AS varbinary(max))` for
//! `hierarchyid` / `geometry` / `geography`. Also pins the one tiberius 0.13 default
//! rivet overrides: no 30 s bound on a server round-trip.

use crate::common::*;
use crate::live_value_refusal_text_remedy_load::{ChDb, clickhouse_rows_json, json_text};

const COLS: &str = "id INT PRIMARY KEY, v sql_variant, h hierarchyid, g geometry, gg geography";

/// One INSERT per row: an int, an nvarchar, a datetime2(7), a decimal, a datetimeoffset, NULLs.
fn inserts(table: &str) -> Vec<String> {
    [
        "1, CAST(42 AS int), '/1/2/', geometry::STGeomFromText('POINT(1 2)', 0), \
         geography::Point(47.65, -122.34, 4326)",
        "2, CAST(N'héllo ✓' AS nvarchar(20)), NULL, NULL, NULL",
        "3, CAST('2024-02-29 12:34:56.1234567' AS datetime2(7)), '/', NULL, NULL",
        "4, CAST(12.50 AS decimal(10,2)), NULL, NULL, NULL",
        "5, CAST('2024-02-29 12:00:00.5 +05:30' AS datetimeoffset(1)), NULL, NULL, NULL",
        "6, NULL, NULL, NULL, NULL",
    ]
    .iter()
    .map(|v| format!("INSERT INTO dbo.{table} (id, v, h, g, gg) VALUES ({v})"))
    .collect()
}

/// The source's own text for every row, as `id|v|h|g|gg` with `NULL` for SQL NULL.
fn source_rendering(container: &str, table: &str) -> Vec<String> {
    let hex = |c: &str| format!("LOWER(CONVERT(varchar(max), CAST({c} AS varbinary(max)), 2))");
    sqlcmd_lines(
        container,
        &format!(
            "SELECT CONCAT(id, '|', ISNULL(CONVERT(nvarchar(4000), v, 121), N'NULL'), '|', \
             ISNULL({}, 'NULL'), '|', ISNULL({}, 'NULL'), '|', ISNULL({}, 'NULL')) \
             FROM dbo.{table} ORDER BY id",
            hex("h"),
            hex("g"),
            hex("gg")
        ),
    )
}

/// The rows of `SELECT {cols}` over the parts under `dir`, as DuckDB returns them.
fn parquet_rows(dir: &std::path::Path, cols: &str) -> serde_json::Value {
    let c = stage_for_duckdb(dir);
    duckdb_run_sql_json(&format!(
        "SELECT {cols} FROM read_parquet('{c}/**/*.parquet') ORDER BY id"
    ))
}

/// What rivet wrote, read back by DuckDB, in the same `id|v|h|g|gg` shape.
fn delivered(dir: &std::path::Path) -> Vec<String> {
    let v = parquet_rows(dir, "id, v, h, g, gg");
    v["rows"]
        .as_array()
        .expect("duckdb rows")
        .iter()
        .map(|r| {
            (0..5)
                .map(|i| r[i].as_str().unwrap_or("NULL").to_string())
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn a_batch_export_delivers_sql_variant_and_udt_columns_as_the_source_renders_them() {
    require_alive(LiveService::Mssql);
    let table = unique_name("mssql_variant");
    mssql_exec(&format!("CREATE TABLE dbo.{table} ({COLS})"));
    let _guard = MssqlTable::adopt(table.clone());
    for sql in inserts(&table) {
        mssql_exec(&sql);
    }
    let want = source_rendering("rivet-mssql-1", &table);
    assert_eq!(want.len(), 6, "oracle rows: {want:?}");
    let rig = Rig::mssql_batch(&table)
        .no_oracle("sql_variant / CLR UDT: the DuckDB mssql scanner renders ToString()/WKB where rivet delivers the wire bytes; no shared rendering to compare");
    rig.run_ok();
    assert_eq!(delivered(&rig.out_dir()), want);
}

#[test]
#[ignore = "live: requires docker compose mssql with SQL Server Agent + CDC"]
fn a_cdc_capture_delivers_sql_variant_and_udt_columns_as_the_source_renders_them() {
    let mut sc = CdcScenario::mssql_with("mssql_cdc_variant", COLS, |r, _| {
        r.no_oracle("sql_variant / CLR UDT: the DuckDB mssql scanner renders ToString()/WKB where rivet delivers the wire bytes; no shared rendering to compare")
    });
    sc.rig.run_ok(); // pin
    let table = sc.table.clone();
    for sql in inserts(&table) {
        sc.sql(&sql);
    }
    sc.settle();
    sc.rig.run_ok();
    let want = source_rendering("rivet-mssql-cdc-1", &table);
    assert_eq!(want.len(), 6, "oracle rows: {want:?}");
    assert_eq!(delivered(&sc.rig.out_dir()), want);
}

/// A read held behind a schema lock for over 30 s completes. It does not go red when
/// `command_timeout(None)` is removed: tiberius 0.13's 30 s default did not fire while the
/// server held the lock (measured 2026-09-30), so this guards the outcome, not that setting.
#[test]
#[ignore = "live+gate-only: requires docker compose mssql; quarantined from CI, where the reader was not blocked on 3 of 4 runs (cause open)"]
fn a_read_blocked_longer_than_thirty_seconds_still_completes() {
    require_alive(LiveService::Mssql);
    let table = format!("rivet.dbo.{}", unique_name("mssql_slow"));
    mssql_exec(&format!(
        "CREATE TABLE {table} (id BIGINT PRIMARY KEY, v BIGINT NOT NULL);\nINSERT INTO {table} VALUES (1,1);"
    ));
    let _guard = MssqlTable::adopt(table.clone());
    let rig = Rig::mssql_batch("mssql_slow")
        .query(&format!("SELECT id, v FROM {table}"))
        .source_line("tuning:")
        .source_line("  lock_timeout_s: 0")
        .source_line("  statement_timeout_s: 0")
        .source_line("  max_retries: 0");
    // A schema-modification lock blocks every reader, snapshot isolation included.
    let tx = format!(
        "BEGIN TRAN; ALTER TABLE {table} ADD blocker INT NULL;\nWAITFOR DELAY '00:01:30';\nROLLBACK;"
    );
    // Resolved before the lock: OBJECT_ID itself waits on the schema lock it would look for.
    let oid = mssql_query_i64(&format!("SELECT OBJECT_ID('{table}')"));
    let writer = std::thread::spawn(move || mssql_exec(&tx));
    let t0 = std::time::Instant::now();
    while mssql_query_i64(&format!(
        "SELECT COUNT(*) FROM sys.dm_tran_locks WHERE request_mode = 'Sch-M' \
         AND resource_associated_entity_id = {oid}"
    )) == 0
    {
        assert!(
            t0.elapsed().as_secs() < 5,
            "fixture: the writer never took the schema lock"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    let started = std::time::Instant::now();
    let said = rig.run_ok_capture();
    let took = started.elapsed();
    writer.join().expect("writer thread");
    assert!(
        took.as_secs() >= 31,
        "the read was not blocked past tiberius' 30 s default ({took:?}), so this proves nothing:\n{said}"
    );
    assert_eq!(duckdb_dir_parquet_i64(&rig.out_dir(), "v"), vec![1]);
}

const VARIANT_COLS: &str = "id INT PRIMARY KEY, v sql_variant, x xml, s nvarchar(20)";

/// A batch rig over a variant table; the scanner's text of a sql_variant is the server's default conversion, so the cell grades the delivered text against a server read-back itself.
fn variant_rig(table: &str) -> Rig {
    Rig::mssql_batch(table).no_oracle(VARIANT_NO_ORACLE)
}

const VARIANT_NO_ORACLE: &str = "sql_variant: the DuckDB mssql scanner renders a money as 2 decimals, a float as 1.79769e+308 and a varbinary as mojibake; the cell grades the delivered text against the server's own read-back of it";

/// A `sql_variant` literal, the type the delivered text is read back as in the server, and the text rivet delivers for it.
fn variant_cases() -> Vec<(&'static str, &'static str, String)> {
    let zeros = |n: usize| "0".repeat(n);
    let case = |lit, ty, text: &str| (lit, ty, text.to_string());
    vec![
        case("CAST(2147483647 AS int)", "int", "2147483647"),
        case(
            "CAST(-9223372036854775808 AS bigint)",
            "bigint",
            "-9223372036854775808",
        ),
        case("CAST(255 AS tinyint)", "tinyint", "255"),
        case("CAST(-32768 AS smallint)", "smallint", "-32768"),
        case("CAST(1 AS bit)", "bit", "1"),
        case(
            "CAST(99999999999999999999999999999999999999 AS decimal(38,0))",
            "decimal(38,0)",
            "99999999999999999999999999999999999999",
        ),
        case(
            "CAST(-0.0000000001 AS decimal(38,10))",
            "decimal(38,10)",
            "-0.0000000001",
        ),
        case("CAST(12.50 AS numeric(10,2))", "numeric(10,2)", "12.50"),
        case("CAST(12345.6789 AS money)", "money", "12345.6789"),
        case(
            "CAST(-214748.3648 AS smallmoney)",
            "smallmoney",
            "-214748.3648",
        ),
        (
            "CAST(1.7976931348623157E+308 AS float)",
            "float",
            format!("17976931348623157{}", zeros(292)),
        ),
        ("CAST(3.4E+38 AS real)", "real", format!("34{}", zeros(37))),
        case("CAST(0.1 AS float)", "float", "0.1"),
        case("CAST(0.1 AS real)", "real", "0.1"),
        (
            "CAST(1E-300 AS float)",
            "float",
            format!("0.{}1", zeros(299)),
        ),
        case(
            "N'ü' + NCHAR(0xD83D) + NCHAR(0xDE00)",
            "nvarchar(20)",
            "ü😀",
        ),
        case("CAST('abc' AS varchar(10))", "varchar(10)", "abc"),
        case("CAST('' AS varchar(10))", "varchar(10)", ""),
        case("CAST('ab' AS char(5))", "char(5)", "ab   "),
        case("CAST(N'ab' AS nchar(4))", "nchar(4)", "ab  "),
        case("CAST(0x00FF AS varbinary(10))", "varbinary(10)", "00ff"),
        case("CAST(0x AS varbinary(10))", "varbinary(10)", ""),
        case("CAST(0x0102 AS binary(4))", "binary(4)", "01020000"),
        case(
            "CAST('6BA7B810-9DAD-11D1-80B4-00C04FD430C8' AS uniqueidentifier)",
            "uniqueidentifier",
            "6BA7B810-9DAD-11D1-80B4-00C04FD430C8",
        ),
        case("CAST('0001-01-01' AS date)", "date", "0001-01-01"),
        case("CAST('9999-12-31' AS date)", "date", "9999-12-31"),
        case(
            "CAST('23:59:59.9999999' AS time(7))",
            "time(7)",
            "23:59:59.9999999",
        ),
        case("CAST('01:02:03' AS time(0))", "time(0)", "01:02:03"),
        case(
            "CAST('2000-02-29 12:34:56.1234567' AS datetime2(7))",
            "datetime2(7)",
            "2000-02-29 12:34:56.1234567",
        ),
        case(
            "CAST('0001-01-01 00:00:00' AS datetime2(0))",
            "datetime2(0)",
            "0001-01-01 00:00:00",
        ),
        case(
            "CAST('9999-12-31 09:59:59.9999999 -14:00' AS datetimeoffset(7))",
            "datetimeoffset(7)",
            "9999-12-31 09:59:59.9999999 -14:00",
        ),
        case(
            "CAST('2000-01-01 00:00:00 +05:30' AS datetimeoffset(0))",
            "datetimeoffset(0)",
            "2000-01-01 00:00:00 +05:30",
        ),
        case(
            "CAST('2000-01-01 12:34:56.003' AS datetime)",
            "datetime",
            "2000-01-01 12:34:56.003",
        ),
        case(
            "CAST('1753-01-01' AS datetime)",
            "datetime",
            "1753-01-01 00:00:00.000",
        ),
        case(
            "CAST('2000-01-01 12:34' AS smalldatetime)",
            "smalldatetime",
            "2000-01-01 12:34:00",
        ),
        case(
            "CAST(N'é' AS varchar(10)) COLLATE Latin1_General_CI_AS",
            "varchar(10)",
            "é",
        ),
    ]
}

/// One row per case plus a NULL variant, each beside an `xml` and an nvarchar cell.
fn variant_inserts(table: &str) -> Vec<String> {
    let mut rows: Vec<String> = variant_cases()
        .iter()
        .enumerate()
        .map(|(i, (lit, _, _))| format!("{}, {lit}, N'<a>x</a>', N'é'", i + 1))
        .collect();
    rows.push("100, NULL, NULL, NULL".to_string());
    rows.iter()
        .map(|v| format!("INSERT INTO dbo.{table} (id, v, x, s) VALUES ({v})"))
        .collect()
}

/// The ids whose delivered text, parsed back by the server as the stored base type, equals the stored value.
fn variant_round_trip(container: &str, table: &str, delivered: &[(i64, String)]) -> Vec<i64> {
    let cases = variant_cases();
    let branches: Vec<String> = delivered
        .iter()
        .filter_map(|(id, text)| {
            let (_, ty, _) = cases.get(usize::try_from(*id).ok()?.checked_sub(1)?)?;
            let lit = format!("N'{}'", text.replace('\'', "''"));
            let back = if ty.contains("binary") {
                format!("CONVERT({ty}, {lit}, 2)")
            } else {
                format!("CAST({lit} AS {ty})")
            };
            Some(format!(
                "SELECT {id} AS id FROM dbo.{table} WHERE id = {id} AND {back} = CAST(v AS {ty})"
            ))
        })
        .collect();
    sqlcmd_lines(
        container,
        &format!("{} ORDER BY id", branches.join(" UNION ALL ")),
    )
    .iter()
    .map(|l| l.trim().parse().expect("a matched id"))
    .collect()
}

/// What rivet wrote under `dir` for `col` as `(id, text)`, with `None` for a null.
fn variant_delivered(dir: &std::path::Path, col: &str) -> Vec<(i64, Option<String>)> {
    let v = parquet_rows(dir, &format!("id, {col}"));
    v["rows"]
        .as_array()
        .expect("duckdb rows")
        .iter()
        .map(|r| {
            (
                r[0].as_i64()
                    .or_else(|| r[0].as_str()?.parse().ok())
                    .expect("id"),
                r[1].as_str().map(str::to_string),
            )
        })
        .collect()
}

/// The `rivet.text_form` of `col` in every part under `dir` that holds the column.
fn variant_text_forms(dir: &std::path::Path, col: &str) -> Vec<Option<String>> {
    files_under(dir)
        .into_iter()
        .filter(|p| p.extension().is_some_and(|e| e == "parquet"))
        .filter_map(|p| {
            let b = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                std::fs::File::open(p).expect("open part"),
            )
            .expect("parquet part");
            let f = b.schema().field_with_name(col).ok()?.clone();
            Some(f.metadata().get("rivet.text_form").cloned())
        })
        .collect()
}

/// Every delivered value equals the pinned text, the server reads each back as the stored value, and the NULL stays NULL.
fn assert_variant_values(container: &str, table: &str, dir: &std::path::Path) {
    let got = variant_delivered(dir, "v");
    let cases = variant_cases();
    assert_eq!(got.len(), cases.len() + 1, "delivered rows: {got:?}");
    for ((id, text), (lit, _, want)) in got.iter().zip(cases.iter()) {
        assert_eq!(text.as_deref(), Some(want.as_str()), "id {id}: {lit}");
    }
    assert_eq!(got.last().map(|r| r.1.clone()), Some(None), "NULL variant");
    let texts: Vec<(i64, String)> = got
        .iter()
        .filter_map(|(id, t)| t.clone().map(|t| (*id, t)))
        .collect();
    let matched = variant_round_trip(container, table, &texts);
    let want_ids: Vec<i64> = (1..=i64::try_from(cases.len()).expect("len")).collect();
    assert_eq!(
        matched, want_ids,
        "ids the server did not read back as the stored value"
    );
}

/// The variant column says `server_text` in every part; the columns beside it carry no label.
fn assert_variant_labelled(dir: &std::path::Path) {
    let forms = variant_text_forms(dir, "v");
    assert!(
        !forms.is_empty() && forms.iter().all(|f| f.as_deref() == Some("server_text")),
        "v: rivet.text_form per part: {forms:?}"
    );
    for col in ["id", "x", "s"] {
        let beside = variant_text_forms(dir, col);
        assert!(
            !beside.is_empty() && beside.iter().all(Option::is_none),
            "{col}: rivet.text_form per part: {beside:?}"
        );
    }
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn a_batch_export_labels_sql_variant_server_text_and_keeps_the_text_of_every_base_type() {
    require_alive(LiveService::Mssql);
    let table = unique_name("mssql_variant_lbl");
    mssql_exec(&format!("CREATE TABLE dbo.{table} ({VARIANT_COLS})"));
    let _guard = MssqlTable::adopt(table.clone());
    for sql in variant_inserts(&table) {
        mssql_exec(&sql);
    }
    let rig = variant_rig(&table);
    rig.run_ok();
    let dir = rig.out_dir();
    assert_variant_values("rivet-mssql-1", &table, &dir);
    assert_variant_labelled(&dir);
}

#[test]
#[ignore = "live: requires docker compose mssql with SQL Server Agent + CDC"]
fn a_cdc_capture_labels_sql_variant_server_text_and_keeps_the_text_of_every_base_type() {
    let mut sc = CdcScenario::mssql_with("mssql_cdc_variant_lbl", VARIANT_COLS, |r, _| {
        r.no_oracle(VARIANT_NO_ORACLE)
    });
    sc.rig.run_ok();
    let table = sc.table.clone();
    for sql in variant_inserts(&table) {
        sc.sql(&sql);
    }
    sc.settle();
    sc.rig.run_ok();
    let dir = sc.rig.out_dir();
    assert_variant_values("rivet-mssql-cdc-1", &table, &dir);
    assert_variant_labelled(&dir);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn a_columns_text_declaration_on_a_sql_variant_column_still_delivers_the_text_unlabelled() {
    require_alive(LiveService::Mssql);
    let table = unique_name("mssql_variant_decl");
    mssql_exec(&format!("CREATE TABLE dbo.{table} ({VARIANT_COLS})"));
    let _guard = MssqlTable::adopt(table.clone());
    for sql in variant_inserts(&table) {
        mssql_exec(&sql);
    }
    let rig = variant_rig(&table).export_line("columns: {v: text}");
    rig.run_ok();
    let dir = rig.out_dir();
    assert_variant_values("rivet-mssql-1", &table, &dir);
    assert_eq!(variant_text_forms(&dir, "v"), vec![None]);
}

#[test]
#[ignore = "live: requires docker compose mssql + RIVET_PREV_RELEASE_BIN"]
fn a_sql_variant_column_a_previous_release_wrote_is_not_drift_under_fail_and_keeps_its_text() {
    require_alive(LiveService::Mssql);
    let table = unique_name("mssql_variant_up");
    mssql_exec(&format!("CREATE TABLE dbo.{table} ({VARIANT_COLS})"));
    let _guard = MssqlTable::adopt(table.clone());
    for sql in variant_inserts(&table) {
        mssql_exec(&sql);
    }
    mssql_exec(&format!("ALTER TABLE dbo.{table} DROP COLUMN x"));
    let rig = variant_rig(&table).export_line("on_schema_drift: fail");
    let Some(old) = rig.as_previous_release() else {
        return;
    };
    let before = old.run();
    assert!(
        before.status.success(),
        "{}",
        String::from_utf8_lossy(&before.stderr)
    );
    let dir = rig.out_dir();
    assert_variant_values("rivet-mssql-1", &table, &dir);
    assert_eq!(variant_text_forms(&dir, "v"), vec![None]);
    for part in files_under(&dir) {
        std::fs::remove_file(part).expect("clear the previous release's parts");
    }
    let mine = rig.run();
    let err = String::from_utf8_lossy(&mine.stderr);
    assert_eq!(mine.status.code(), Some(0), "{err}");
    assert!(!err.contains("type changed"), "{err}");
    assert!(!err.contains("schema changed"), "{err}");
    assert_variant_values("rivet-mssql-1", &table, &dir);
    let forms = variant_text_forms(&dir, "v");
    assert!(
        !forms.is_empty() && forms.iter().all(|f| f.as_deref() == Some("server_text")),
        "v: rivet.text_form per part: {forms:?}"
    );
}

const VARIANT_WAREHOUSE_BUCKET: &str = "rivet-qa-clickhouse-load";
const VARIANT_CH_PASSWORD_ENV: &str = "RIVET_TEST_CH_PASSWORD";

fn variant_table() -> (String, MssqlTable) {
    let table = unique_name("mssql_variant_wh");
    mssql_exec(&format!("CREATE TABLE dbo.{table} ({VARIANT_COLS})"));
    let guard = MssqlTable::adopt(table.clone());
    for sql in variant_inserts(&table) {
        mssql_exec(&sql);
    }
    (table, guard)
}

/// The text rivet delivers for every row as `id|text`, with `NULL` for the NULL variant.
fn variant_expected() -> Vec<String> {
    let mut rows: Vec<String> = variant_cases()
        .iter()
        .enumerate()
        .map(|(i, (_, _, text))| format!("{}|{text}", i + 1))
        .collect();
    rows.push("100|NULL".to_string());
    rows
}

#[test]
#[ignore = "live: requires clickhouse + fake-gcs + mssql"]
fn a_labelled_sql_variant_column_loads_into_clickhouse_with_the_delivered_text_of_every_base_type()
{
    require_alive(LiveService::Mssql);
    require_alive(LiveService::ClickHouse);
    require_alive(LiveService::FakeGcs);
    ensure_gcs_bucket(VARIANT_WAREHOUSE_BUCKET);
    let (table, _guard) = variant_table();
    let db = ChDb::new();
    let rig = variant_rig(&table)
        .dest_gcs(
            VARIANT_WAREHOUSE_BUCKET,
            &unique_name("variantch"),
            FAKE_GCS_ENDPOINT,
        )
        .top_line(&format!(
            "load: {{ target: clickhouse, url: \"{CLICKHOUSE_HTTP_URL}\", database: {}, \
             user: {CLICKHOUSE_USER}, password_env: {VARIANT_CH_PASSWORD_ENV}, pk: [id] }}",
            db.0
        ));
    rig.run_ok();
    rig.load_ok(&[], &[(VARIANT_CH_PASSWORD_ENV, CLICKHOUSE_PASSWORD)]);
    let rows = clickhouse_rows_json(&format!(
        "SELECT id, ifNull(v, 'NULL') FROM {}.{table} ORDER BY id FORMAT JSONCompact",
        db.0
    ));
    let got: Vec<String> = rows
        .iter()
        .map(|r| {
            format!(
                "{}|{}",
                r[0].clone().unwrap_or_default(),
                r[1].clone().unwrap_or_default()
            )
        })
        .collect();
    assert_eq!(got, variant_expected(), "clickhouse: the text as delivered");
}

#[test]
#[ignore = "live: requires BigQuery creds + mssql"]
fn a_labelled_sql_variant_column_loads_into_bigquery_with_the_delivered_text_of_every_base_type() {
    let Some(bq) = BqLive::from_env("variant_bq") else {
        return;
    };
    require_alive(LiveService::Mssql);
    let (table, _guard) = variant_table();
    let _cleanup = bq.cleanup(&[&table]);
    let rig = variant_rig(&table)
        .dest_gcs_live(&bq.bucket, &format!("{}/{table}", bq.prefix))
        .top_line(&bq.load_line(""));
    rig.run_ok();
    rig.load_ok(&[], &[]);
    let rows = bq.read_bq_rows(&format!(
        "SELECT id, IFNULL(v, 'NULL') AS v FROM `{}.{}.{table}` ORDER BY id",
        bq.project, bq.dataset
    ));
    let got: Vec<String> = rows
        .iter()
        .map(|r| {
            format!(
                "{}|{}",
                json_text(&r["id"]).unwrap_or_default(),
                json_text(&r["v"]).unwrap_or_default()
            )
        })
        .collect();
    assert_eq!(got, variant_expected(), "bigquery: the text as delivered");
}
