//! `rivet check` refuses a `columns:` override the run's converter refuses, with the run's code and exit class.

use crate::common::need::*;
use crate::common::*;
use rivet::config::SourceType;

const CODE: &str = "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH";

/// The run and both `check` spellings refuse `rig`'s export by `CODE`, exit 1; returns the run's stderr.
fn check_and_run_refuse_alike(rig: Rig, name: &str) -> String {
    check_and_run_refuse_alike_by(rig, name, Refused::by_code(CODE, 1))
}

/// The run and both `check` spellings refuse `rig`'s export by `want`; returns the run's stderr.
pub(crate) fn check_and_run_refuse_alike_by(rig: Rig, name: &str, want: Refused<'_>) -> String {
    check_and_run_refuse_alike_of(&rig, name, want)
}

/// The run and both `check` spellings refuse the export of `rig`, which stays usable; returns the run's stderr.
pub(crate) fn check_and_run_refuse_alike_of(rig: &Rig, name: &str, want: Refused<'_>) -> String {
    let run = rig.run_args(&["--export", name]);
    assert_refused(&run, want);
    assert_refused(&rig.cli(&["check", "--export", name]), want);
    assert_refused(
        &rig.cli(&["check", "--export", name, "--type-report"]),
        want,
    );
    String::from_utf8_lossy(&run.stderr).into_owned()
}

/// The run and both `check` spellings refuse the full export of `query` under the `columns:` entry `column` by `want`; returns the run's stderr.
fn an_override_is_refused(
    rig_of: fn(&str) -> Rig,
    prefix: &str,
    query: &str,
    column: &str,
    want: Refused<'_>,
) -> String {
    let name = unique_name(prefix);
    let out = tempfile::tempdir().unwrap();
    let rig = rig_of(&name)
        .query(query)
        .mode("full")
        .export_line("columns:")
        .export_line(&format!("  {column}"))
        .dest_path(out.path().to_path_buf());
    check_and_run_refuse_alike_by(rig, &name, want)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_refuses_a_float8_column_declared_string_postgres() {
    let _pg = needs::<Postgres>();
    let stderr = an_override_is_refused(
        Rig::pg_batch,
        "ovw_wire_pg",
        "SELECT CAST(1.5 AS DOUBLE PRECISION) AS n",
        "n: \"string\"",
        Refused::by_code(CODE, 1),
    );
    assert!(stderr.contains(CODE), "the run names {CODE}: {stderr}");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_refuses_a_text_value_declared_uuid_mysql() {
    let _mysql = needs::<Mysql>();
    let said = an_override_is_refused(
        Rig::mysql_batch,
        "ovw_wire_my",
        "SELECT 'not-a-uuid' AS u",
        "u: \"uuid\"",
        Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5),
    );
    assert!(said.contains("column `u` is declared uuid"), "{said}");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_nanosecond_timestamp_override_is_refused_by_the_wire_check_postgres() {
    let _pg = needs::<Postgres>();
    let stderr = an_override_is_refused(
        Rig::pg_batch,
        "ovw_ns_pg",
        "SELECT TIMESTAMP '2300-01-01 00:00:00' AS ts",
        "ts: \"timestamp_ns\"",
        Refused::by_code(CODE, 1),
    );
    assert!(stderr.contains(CODE), "the run names {CODE}: {stderr}");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_refuses_a_float_column_declared_string_mssql() {
    let _mssql = needs::<Mssql>();
    an_override_is_refused(
        Rig::mssql_batch,
        "ovw_wire_ms",
        "SELECT CAST(7 AS FLOAT) AS n",
        "n: \"string\"",
        Refused::by_code(CODE, 1),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_refuses_a_timestamp_with_a_time_declared_date_oracle() {
    let _oracle = needs::<Oracle>();
    an_override_is_refused(
        Rig::oracle_batch,
        "ovw_wire_or",
        "SELECT TIMESTAMP '2024-01-01 10:30:00' AS d FROM dual",
        "D: \"date\"",
        Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5),
    );
}

/// `check` exits 0 and prints the values-unread note on stderr only for an export that declares `columns:`.
fn check_says_it_read_no_values_only_under_columns(declared: Rig, plain: Rig, name: &str) {
    let said = |rig: &Rig| {
        let o = rig
            .run_after(
                &["check", "--export", name],
                &["--export", name],
                Pairing::SameRefusal,
            )
            .preflight;
        let (err, out) = (
            String::from_utf8_lossy(&o.stderr).into_owned(),
            String::from_utf8_lossy(&o.stdout).into_owned(),
        );
        assert_eq!(o.status.code(), Some(0), "{err}");
        assert!(!out.contains("note[values-unread]"), "stdout: {out}");
        err
    };
    let with = said(&declared);
    assert!(with.contains("note[values-unread]"), "{with}");
    for code in [
        "RIVET_SOURCE_VALUE_UNREPRESENTABLE",
        "RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE",
    ] {
        assert!(with.contains(code), "{code}: {with}");
    }
    let without = said(&plain);
    assert!(!without.contains("note[values-unread]"), "{without}");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_says_it_read_no_values_only_under_columns_postgres() {
    let _pg = needs::<Postgres>();
    let name = unique_name("ovw_note_pg");
    let out = tempfile::tempdir().unwrap();
    let rig = || {
        Rig::pg_batch(&name)
            .query("SELECT id, quantity FROM orders")
            .mode("full")
            .dest_path(out.path().to_path_buf())
    };
    let declared = rig()
        .export_line("columns:")
        .export_line("  quantity: \"int64\"");
    check_says_it_read_no_values_only_under_columns(declared, rig(), &name);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_says_it_read_no_values_only_under_columns_mysql() {
    let _mysql = needs::<Mysql>();
    let name = unique_name("ovw_note_my");
    let out = tempfile::tempdir().unwrap();
    let rig = || {
        Rig::mysql_batch(&name)
            .query("SELECT CAST(7 AS SIGNED) AS n")
            .mode("full")
            .dest_path(out.path().to_path_buf())
    };
    let declared = rig().export_line("columns:").export_line("  n: \"int64\"");
    check_says_it_read_no_values_only_under_columns(declared, rig(), &name);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_says_it_read_no_values_only_under_columns_mssql() {
    let _mssql = needs::<Mssql>();
    let name = unique_name("ovw_note_ms");
    let out = tempfile::tempdir().unwrap();
    let rig = || {
        Rig::mssql_batch(&name)
            .query("SELECT CAST(7 AS BIGINT) AS n")
            .mode("full")
            .dest_path(out.path().to_path_buf())
    };
    let declared = rig().export_line("columns:").export_line("  n: \"int64\"");
    check_says_it_read_no_values_only_under_columns(declared, rig(), &name);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_says_it_read_no_values_only_under_columns_oracle() {
    let _oracle = needs::<Oracle>();
    let name = unique_name("ovw_note_or");
    let out = tempfile::tempdir().unwrap();
    let rig = || {
        Rig::oracle_batch(&name)
            .query("SELECT CAST(7 AS NUMBER(10,0)) AS n FROM dual")
            .mode("full")
            .dest_path(out.path().to_path_buf())
    };
    let declared = rig().export_line("columns:").export_line("  N: \"int64\"");
    check_says_it_read_no_values_only_under_columns(declared, rig(), &name);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_still_accepts_overrides_the_run_accepts_postgres() {
    let _pg = needs::<Postgres>();
    let name = unique_name("ovw_ok_pg");
    let out = tempfile::tempdir().unwrap();
    let rig = Rig::pg_batch(&name)
        .query("SELECT id, quantity, price, status FROM orders")
        .mode("full")
        .export_line("columns:")
        .export_line("  quantity: \"int64\"")
        .export_line("  status: \"string\"")
        .dest_path(out.path().to_path_buf());
    for args in [
        &["check", "--export", name.as_str()][..],
        &["check", "--export", name.as_str(), "--type-report"][..],
    ] {
        let o = rig.cli(args);
        assert_eq!(
            o.status.code(),
            Some(0),
            "{}",
            String::from_utf8_lossy(&o.stderr)
        );
    }
    let o = rig.run_args(&["--export", &name]);
    assert_eq!(
        o.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&o.stderr)
    );
}

/// The run and both `check` spellings refuse a `decimal(20,0)` override over a value with cents, exit 5.
fn a_lossy_scale_override_is_refused(engine: SqlEngine, prefix: &str) {
    let (table, _drop) = engine.numeric_table(2);
    let name = unique_name(prefix);
    let out = tempfile::tempdir().unwrap();
    let rig = engine
        .rig(&name)
        .query(&format!("SELECT id, amount FROM {table} WHERE id = 1"))
        .mode("full")
        .export_line("columns:")
        .export_line("  amount: \"decimal(20,0)\"")
        .dest_path(out.path().to_path_buf());
    let said = check_and_run_refuse_alike_by(
        rig,
        &name,
        Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5),
    );
    assert!(said.contains("1.5"), "{said}");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lossy_scale_override_is_refused_by_check_like_the_run_postgres() {
    let _pg = needs::<Postgres>();
    a_lossy_scale_override_is_refused(SqlEngine::Pg, "ovw_scale_pg");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_lossy_scale_override_is_refused_by_check_like_the_run_mysql() {
    let _mysql = needs::<Mysql>();
    a_lossy_scale_override_is_refused(SqlEngine::Mysql, "ovw_scale_my");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_nanosecond_timestamp_override_is_refused_by_the_wire_check_mysql() {
    let _mysql = needs::<Mysql>();
    for (declared, remedy, label) in [
        (
            "timestamp_ns",
            "declare `timestamp` (microseconds)",
            "timestamp(nanosecond)",
        ),
        (
            "timestamp_tz_ns",
            "declare `timestamp_tz` (microseconds)",
            "timestamp_tz(nanosecond,UTC)",
        ),
    ] {
        let name = unique_name("ovw_ns_my");
        let out = tempfile::tempdir().unwrap();
        let rig = Rig::mysql_batch(&name)
            .query("SELECT CAST('2024-01-01 00:00:01.123456' AS DATETIME(6)) AS ts")
            .mode("full")
            .export_line("columns:")
            .export_line(&format!("  ts: \"{declared}\""))
            .dest_path(out.path().to_path_buf());
        let stderr = check_and_run_refuse_alike(rig, &name);
        assert!(stderr.contains(remedy), "{declared}: {stderr}");
        assert!(
            stderr.contains(&format!(
                "column `ts` is datetime (read as timestamp(microsecond)) and `columns:` declares it {label}"
            )),
            "{declared}: {stderr}"
        );
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_nanosecond_timestamp_override_is_refused_on_an_empty_source_mysql() {
    let _mysql = needs::<Mysql>();
    let stderr = an_override_is_refused(
        Rig::mysql_batch,
        "ovw_ns_my_empty",
        "SELECT CAST('2024-01-01 00:00:01' AS DATETIME(6)) AS ts FROM (SELECT 1) t WHERE 1 = 0",
        "ts: \"timestamp_ns\"",
        Refused::by_code(CODE, 1),
    );
    assert!(stderr.contains(CODE), "the run names {CODE}: {stderr}");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_value_the_declared_type_cannot_read_is_refused_not_an_internal_stop_mssql() {
    let _mssql = needs::<Mssql>();
    for (expr, declared, label) in [
        ("CAST(1 AS TINYINT)", "bool", "bool"),
        ("CAST(1 AS INT)", "float8", "float64"),
        (
            "CAST('2024-01-01' AS DATE)",
            "timestamp",
            "timestamp(microsecond)",
        ),
        ("CAST(1.5 AS DECIMAL(10,2))", "int8", "int64"),
    ] {
        let name = unique_name("ovw_val_ms");
        let out = tempfile::tempdir().unwrap();
        let rig = Rig::mssql_batch(&name)
            .query(&format!("SELECT {expr} AS c"))
            .mode("full")
            .export_line("columns:")
            .export_line(&format!("  c: \"{declared}\""))
            .dest_path(out.path().to_path_buf());
        let stderr = check_and_run_refuse_alike(rig, &name);
        assert!(
            stderr.contains("column `c` is ")
                && stderr.contains(&format!(
                    "and `columns:` declares it {label} — Mssql does not convert that pair"
                )),
            "{expr} as {declared}: {stderr}"
        );
    }
}

/// The message every wide-decimal refusal carries after the declared type.
const WIDE_DECIMAL_REFUSAL: &str = "its precision is above 38; declare the column's own `decimal(p,s)` with p <= 38 (see the source column definition), or remove the override";

/// A wide-decimal refusal names the cause and the rule, and the operator's own `valid` declaration then passes `check` and delivers `delivered` for the one source row.
fn wide_decimal_refusal_then_valid_declaration_delivers(
    rig: impl Fn(&str, &str) -> Rig,
    column: &str,
    prefix: &str,
    (wide, valid, delivered): (&str, &str, &str),
) {
    let name = unique_name(prefix);
    let out = tempfile::tempdir().unwrap();
    let refused = rig(&name, wide).dest_path(out.path().to_path_buf());
    let stderr = check_and_run_refuse_alike(refused, &name);
    assert!(stderr.contains(WIDE_DECIMAL_REFUSAL), "{wide}: {stderr}");
    assert!(!stderr.contains("`text`"), "{stderr}");
    let name = unique_name(prefix);
    let out = tempfile::tempdir().unwrap();
    let applied = rig(&name, valid).dest_path(out.path().to_path_buf());
    let checked = applied.cli(&["check", "--export", &name]);
    assert_eq!(
        checked.status.code(),
        Some(0),
        "{column}: {}",
        String::from_utf8_lossy(&checked.stderr)
    );
    let run = applied.run_args(&["--export", &name]);
    assert_eq!(
        run.status.code(),
        Some(0),
        "{column}: {}",
        String::from_utf8_lossy(&run.stderr)
    );
    assert_eq!(
        dir_parquet_decimal_strings(out.path(), column),
        vec![delivered.to_string()],
        "{wide} -> {valid}"
    );
}

/// The wide declarations, the operator's own valid declaration for a source holding 12.50, and the text it must deliver.
const WIDE_DECIMAL_CASES: [(&str, &str, &str); 2] = [
    ("decimal(50,2)", "decimal(10,2)", "12.50"),
    ("decimal(50,40)", "decimal(38,2)", "12.50"),
];

/// Every wide-decimal case over `column` of `query` on `rig_of`'s engine is refused, and its valid declaration delivers.
fn a_wide_decimal_override_is_refused(
    rig_of: fn(&str) -> Rig,
    query: &str,
    column: &str,
    prefix: &str,
) {
    for case in WIDE_DECIMAL_CASES {
        wide_decimal_refusal_then_valid_declaration_delivers(
            |name, declared| {
                rig_of(name)
                    .query(query)
                    .mode("full")
                    .export_line("columns:")
                    .export_line(&format!("  {column}: \"{declared}\""))
            },
            column,
            prefix,
            case,
        );
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_decimal_override_past_precision_38_is_refused_by_the_wire_check_mssql() {
    let _mssql = needs::<Mssql>();
    a_wide_decimal_override_is_refused(
        Rig::mssql_batch,
        "SELECT CAST(12.5 AS DECIMAL(10,2)) AS d",
        "d",
        "ovw_dec_ms",
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_decimal_override_past_precision_38_is_refused_by_the_wire_check_oracle() {
    let _oracle = needs::<Oracle>();
    a_wide_decimal_override_is_refused(
        Rig::oracle_batch,
        "SELECT CAST(12.5 AS NUMBER(10,2)) AS d FROM dual",
        "D",
        "ovw_dec_or",
    );
}

const UNMAPPED_REFUSAL: Refused<'static> = Refused::by_code("RIVET_TYPE_UNSAFE_MAPPING", 1);

/// A `format: csv` export of a column declared `declared` is admitted by both `check` spellings and delivered by the run as a csv line `is_cell` accepts.
fn csv_column_is_delivered_like_check(
    rig: Rig,
    name: &str,
    column: &str,
    declared: &str,
    is_cell: impl Fn(&str) -> bool,
) {
    let out = tempfile::tempdir().unwrap();
    let rig = rig
        .with_format("csv")
        .export_line("columns:")
        .export_line(&format!("  {column}: \"{declared}\""))
        .dest_path(out.path().to_path_buf());
    for args in [
        &["check", "--export", name][..],
        &["check", "--export", name, "--type-report"][..],
    ] {
        let o = rig.cli(args);
        assert_eq!(
            o.status.code(),
            Some(0),
            "{args:?}: {}",
            String::from_utf8_lossy(&o.stderr)
        );
    }
    let o = rig.run_args(&["--export", name]);
    assert_eq!(
        o.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&o.stderr)
    );
    let parts: Vec<_> = files_under(out.path())
        .into_iter()
        .filter(|p| p.extension().is_some_and(|e| e == "csv"))
        .collect();
    assert_eq!(parts.len(), 1, "{parts:?} in {:?}", files_under(out.path()));
    let text = std::fs::read_to_string(&parts[0]).unwrap();
    assert!(text.lines().any(is_cell), "no delivered cell in {text:?}");
}

/// An export of a column no Arrow type carries is refused by the run and both `check` spellings with the one `columns:` declaration refusal.
fn unmapped_column_is_refused_like_the_run(rig: Rig, name: &str, column: &str) {
    let said = check_and_run_refuse_alike_by(rig, name, UNMAPPED_REFUSAL);
    assert!(
        said.contains("1 column(s) need a `columns:` declaration"),
        "{said}"
    );
    assert!(said.contains(&format!("column '{column}'")), "{said}");
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_csv_export_of_a_decimal256_column_is_delivered_like_check_admits_postgres() {
    let _pg = needs::<Postgres>();
    let name = unique_name("fmt_dec_pg");
    let table = unique_name("fmt_dec_tbl");
    pg_connect()
        .batch_execute(&format!(
            "CREATE TABLE {table} (price NUMERIC(10,2)); INSERT INTO {table} VALUES (12.5)"
        ))
        .unwrap();
    let _drop = PgTable::adopt(table.clone());
    let rig = Rig::pg_batch(&name)
        .query(&format!("SELECT price FROM {table}"))
        .mode("full");
    csv_column_is_delivered_like_check(rig, &name, "price", "decimal(60,10)", |l| {
        l == "12.5000000000"
    });
}

/// The full csv export of `query` on `rig_of`'s engine delivers `cell` for `column` declared `declared`, as `check` admits.
fn a_csv_cell_is_delivered(
    rig_of: fn(&str) -> Rig,
    prefix: &str,
    query: &str,
    (column, declared, cell): (&str, &str, &str),
) {
    let name = unique_name(prefix);
    let rig = rig_of(&name).query(query).mode("full");
    csv_column_is_delivered_like_check(rig, &name, column, declared, |l| l == cell);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_csv_export_of_a_decimal256_column_is_delivered_like_check_admits_mysql() {
    let _mysql = needs::<Mysql>();
    a_csv_cell_is_delivered(
        Rig::mysql_batch,
        "fmt_dec_my",
        "SELECT CAST(12.5 AS DECIMAL(10,2)) AS d",
        ("d", "decimal(60,10)", "12.5000000000"),
    );
}

/// A column no Arrow type carries, declared as an integer, is refused by the run and both `check` spellings with the one wire-mismatch code, naming the column.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_declared_type_on_a_column_without_an_arrow_type_is_refused_by_check_like_the_run_postgres() {
    let _pg = needs::<Postgres>();
    let said = an_override_is_refused(
        Rig::pg_batch,
        "unmapped_ovr_pg",
        "SELECT '10.0.0.1'::inet AS c",
        "c: \"int64\"",
        Refused::by_code(CODE, 1),
    );
    assert!(
        said.contains("column `c` is inet") && said.contains("Postgres does not convert that pair"),
        "{said}"
    );
}

/// A NULL literal column is refused by `check` like the run: both read the wire type of the statement itself.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_mysql_null_literal_column_is_refused_by_check_like_the_run() {
    let _mysql = needs::<Mysql>();
    let name = unique_name("unmapped_my");
    let out = tempfile::tempdir().unwrap();
    let rig = Rig::mysql_batch(&name)
        .query("SELECT 1 AS id, NULL AS g")
        .mode("full")
        .dest_path(out.path().to_path_buf());
    unmapped_column_is_refused_like_the_run(rig, &name, "g");
}

/// A chunked run reads its query as a derived table, where a NULL literal has a type: `check` admits it and the run delivers it.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_mysql_null_literal_read_in_chunks_is_admitted_by_check_and_delivered() {
    let _mysql = needs::<Mysql>();
    let table = seed_mysql_numeric_table(3);
    let t = table.name();
    let out = tempfile::tempdir().unwrap();
    let rig = Rig::mysql_batch(t)
        .query(&format!("SELECT DISTINCT id, NULL AS g FROM {t}"))
        .mode("chunked")
        .export_line("chunk_column: id")
        .export_line("chunk_size: 2")
        .dest_path(out.path().to_path_buf());
    for args in [&["check", "--export", t][..], &["run", "--export", t][..]] {
        let o = rig.cli(args);
        let said = String::from_utf8_lossy(&o.stderr);
        assert_eq!(o.status.code(), Some(0), "{args:?}: {said}");
    }
}

/// SQL Server takes some statements only as they are: a full run sends them so, and `check` and `plan` answer for the same statement; a run that wraps its query refuses them, and so do both.
#[test]
#[ignore = "live: requires docker compose stand"]
fn check_plan_and_run_give_one_answer_to_a_statement_no_derived_table_takes() {
    let _mssql = needs::<Mssql>();
    let table = seed_mssql_numeric_table(3);
    let t = table.name();
    let answers = |sql: &str, lines: &[&str], exit: i32, rows: usize, says: &str| {
        for command in ["check", "plan"] {
            let out = tempfile::tempdir().unwrap();
            let mut rig = Rig::mssql_batch(t)
                .query(sql)
                .mode(if lines.is_empty() { "full" } else { "chunked" })
                .dest_path(out.path().to_path_buf());
            for line in lines {
                rig = rig.export_line(line);
            }
            let both = rig.run_after(&[command, "--export", t], &[], Pairing::SameRefusal);
            let said = String::from_utf8_lossy(&both.preflight.stderr);
            let code = both.preflight.status.code();
            assert_eq!(code, Some(exit), "{command} `{sql}`: {said}");
            assert!(said.contains(says), "{command} `{sql}`: {said}");
            let ran = String::from_utf8_lossy(&both.run.stderr);
            assert_eq!(both.run.status.code(), Some(exit), "`{sql}`: {ran}");
            assert_eq!(total_parquet_rows(out.path()), rows, "`{sql}`");
        }
    };
    let procedure = format!("EXEC sp_executesql N'SELECT id, amount FROM {t}'");
    answers(&procedure, &[], 0, 3, "");
    answers(&format!("SELECT id FROM {t} ORDER BY id"), &[], 0, 3, "");
    answers(
        &format!("WITH x AS (SELECT id FROM {t}) SELECT id FROM x"),
        &[],
        0,
        3,
        "",
    );
    let staged = format!("SELECT id INTO #z FROM {t}; SELECT id FROM #z");
    answers(
        &staged,
        &[],
        0,
        3,
        "the columns are known only when the query runs",
    );
    let silent = format!("SELECT id INTO #z FROM {t}");
    answers(&silent, &[], 1, 0, "returns no result set");
    let chunked = ["chunk_column: id", "chunk_size: 2"];
    answers(&procedure, &chunked, 1, 0, "RIVET_SOURCE_QUERY_FAILED");
}

/// A later result set is delivered when its columns are those of the first, and stops the run when they are not; `check` says it judged only the first.
#[test]
#[ignore = "live: requires docker compose stand"]
fn a_later_result_set_is_delivered_or_refused_and_check_says_it_read_the_first() {
    let _mssql = needs::<Mssql>();
    let first = "SELECT 1 AS id, 2 AS v;";
    for (later, rows) in [
        ("SELECT 3 AS id, 4 AS v", Some(2)),
        ("SELECT 4 AS v, 3 AS id", None),
        ("SELECT 3 AS id", None),
        ("SELECT 3 AS id, 4 AS v, 5 AS w", None),
        ("SELECT 3 AS id, 'x' AS v", None),
    ] {
        let out = tempfile::tempdir().unwrap();
        let name = unique_name("later_set");
        let rig = Rig::mssql_batch(&name)
            .query(&format!("{first} {later}"))
            .mode("full")
            .dest_path(out.path().to_path_buf());
        let checked = rig.cli(&["check", "--export", &name]);
        let said = String::from_utf8_lossy(&checked.stderr);
        assert_eq!(checked.status.code(), Some(0), "`{later}`: {said}");
        assert!(
            said.contains("only the first result set"),
            "`{later}`: {said}"
        );
        let ran = rig.run_args(&["--export", &name]);
        let told = String::from_utf8_lossy(&ran.stderr);
        assert_eq!(
            ran.status.code(),
            Some(i32::from(rows.is_none())),
            "`{later}`: {told}"
        );
        assert_eq!(
            rows.is_none(),
            told.contains("[RIVET_SOURCE_QUERY_FAILED]"),
            "`{later}`: {told}"
        );
        assert_eq!(
            total_parquet_rows(out.path()),
            rows.unwrap_or(0),
            "`{later}`"
        );
    }
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_still_accepts_a_csv_decimal128_export_and_a_declared_cidr_postgres() {
    let _pg = needs::<Postgres>();
    let name = unique_name("fmt_ok_pg");
    let out = tempfile::tempdir().unwrap();
    let rig = Rig::pg_batch(&name)
        .query("SELECT price, '10.0.0.0/8'::cidr::text AS c FROM orders")
        .mode("full")
        .export_line("columns:")
        .export_line("  price: \"decimal(38,10)\"")
        .with_format("csv")
        .dest_path(out.path().to_path_buf());
    for args in [
        &["check", "--export", name.as_str()][..],
        &["check", "--export", name.as_str(), "--type-report"][..],
        &["plan", "--export", name.as_str()][..],
    ] {
        let o = rig.cli(args);
        assert_eq!(
            o.status.code(),
            Some(0),
            "{args:?}: {}",
            String::from_utf8_lossy(&o.stderr)
        );
    }
    let o = rig.run_args(&["--export", &name]);
    assert_eq!(
        o.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&o.stderr)
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_csv_export_of_a_nanosecond_timestamp_column_is_delivered_like_check_admits_mssql() {
    let _mssql = needs::<Mssql>();
    a_csv_cell_is_delivered(
        Rig::mssql_batch,
        "fmt_ns_ms",
        "SELECT CAST('2024-01-01 10:30:00' AS DATETIME2) AS d",
        ("d", "timestamp_ns", "2024-01-01T10:30:00.000000000"),
    );
}

/// The csv text of a whole-table export of `table` under `format: csv`, with the `columns` line.
fn csv_text_of_table_mssql(table: &str, columns: Option<&str>) -> String {
    let out = tempfile::tempdir().unwrap();
    let mut rig = Rig::mssql_batch(table)
        .with_format("csv")
        .dest_path(out.path().to_path_buf());
    if let Some(line) = columns {
        rig = rig.export_line(line);
    }
    let o = rig.run();
    assert_eq!(
        o.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&o.stderr)
    );
    let parts: Vec<_> = files_under(out.path())
        .into_iter()
        .filter(|p| p.extension().is_some_and(|e| e == "csv"))
        .collect();
    assert_eq!(parts.len(), 1, "{parts:?}");
    std::fs::read_to_string(&parts[0]).unwrap()
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_csv_export_of_a_datetime_table_writes_six_digits_and_nine_under_a_nanosecond_declaration_mssql()
 {
    let _mssql = needs::<Mssql>();
    let coarse = unique_name("csv_dt_coarse");
    mssql_exec(&format!(
        "CREATE TABLE dbo.{coarse} (id INT PRIMARY KEY, c0 DATETIME2(0) NOT NULL, c3 DATETIME2(3) NOT NULL, \
         c6 DATETIME2(6) NOT NULL, o6 DATETIMEOFFSET(6) NULL, o3 DATETIMEOFFSET(3) NOT NULL, d DATE NOT NULL, \
         t6 TIME(6) NOT NULL, sdt SMALLDATETIME NOT NULL, dt DATETIME NOT NULL)"
    ));
    let _coarse_guard = MssqlTable::adopt(coarse.clone());
    mssql_exec(&format!(
        "INSERT INTO dbo.{coarse} VALUES \
         (1,'2026-01-15 13:45:30','2026-01-15 13:45:30.123','2026-01-15 13:45:30.123456','2026-01-15 13:45:30.123456 +05:30',\
          '2026-01-15 13:45:30.123 -02:00','2026-01-15','13:45:30.123456','2026-01-15 13:46','2026-01-15 13:45:30.127'),\
         (2,'1900-01-01 00:00:00','2000-01-01 00:00:00','0001-01-01 00:00:00',NULL,\
          '9999-12-31 23:59:59.999 +00:00','0001-01-01','00:00:00','1900-01-01','1753-01-01')"
    ));
    assert_eq!(
        csv_text_of_table_mssql(&coarse, None),
        "id,c0,c3,c6,o6,o3,d,t6,sdt,dt\n\
         1,2026-01-15T13:45:30.000000,2026-01-15T13:45:30.123000,2026-01-15T13:45:30.123456,2026-01-15T08:15:30.123456Z,\
         2026-01-15T15:45:30.123000Z,2026-01-15,13:45:30.123456,2026-01-15T13:46:00.000000,2026-01-15T13:45:30.126667\n\
         2,1900-01-01T00:00:00.000000,2000-01-01T00:00:00.000000,0001-01-01T00:00:00.000000,,\
         9999-12-31T23:59:59.999000Z,0001-01-01,00:00:00.000000,1900-01-01T00:00:00.000000,1753-01-01T00:00:00.000000\n"
    );
    let fine = unique_name("csv_dt_fine");
    mssql_exec(&format!(
        "CREATE TABLE dbo.{fine} (id INT PRIMARY KEY, d7 DATETIME2 NOT NULL, o7 DATETIMEOFFSET NULL)"
    ));
    let _fine_guard = MssqlTable::adopt(fine.clone());
    mssql_exec(&format!(
        "INSERT INTO dbo.{fine} VALUES (1,'2026-01-15 13:45:30.1234567','2026-01-15 13:45:30.1234567 +05:30'),\
         (2,'2000-01-01 00:00:00',NULL)"
    ));
    assert_eq!(
        csv_text_of_table_mssql(&fine, None),
        "id,d7,o7\n1,2026-01-15T13:45:30.123456,2026-01-15T08:15:30.123456Z\n2,2000-01-01T00:00:00.000000,\n"
    );
    assert_eq!(
        csv_text_of_table_mssql(
            &fine,
            Some("columns: { d7: timestamp_ns, o7: timestamp_tz_ns }")
        ),
        "id,d7,o7\n1,2026-01-15T13:45:30.123456700,2026-01-15T08:15:30.123456700Z\n2,2000-01-01T00:00:00.000000000,\n"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn a_csv_export_of_a_nanosecond_timestamp_column_is_delivered_like_check_admits_oracle() {
    let _oracle = needs::<Oracle>();
    a_csv_cell_is_delivered(
        Rig::oracle_batch,
        "fmt_ns_or",
        "SELECT TIMESTAMP '2024-01-01 10:30:00' AS D FROM dual",
        ("D", "timestamp_ns", "2024-01-01T10:30:00.000000000"),
    );
}

const FIRST_ROW_PROBE: &str = ") rivet_probe";

/// The head of a MySQL packet that executes a prepared statement without parameters: a probe asked again on its connection sends no text.
const MYSQL_EXECUTE: &str = "\n\0\0\0\u{17}";

/// What one `rivet check --export name` cost the source: connections opened, first-row probes sent.
struct CheckCost {
    connections: usize,
    probes: usize,
}

/// Rows of every `.parquet` the run delivered under `out`.
fn delivered_rows(out: &std::path::Path) -> usize {
    files_under(out)
        .iter()
        .filter(|p| p.extension().is_some_and(|e| e == "parquet"))
        .map(|p| parquet_rows(p))
        .sum()
}

/// Runs `check` on `rig` through a counting forwarder and returns what it cost, `probes_of` read before anything else runs; then holds the same check to its run, which delivers one row under `out`.
fn check_cost_through_forward(
    rig: Rig,
    name: &str,
    url: &str,
    out: &std::path::Path,
    probes_of: &dyn Fn(&TcpForward) -> usize,
) -> CheckCost {
    let (forward, respelled) = respelled_source(url);
    let rig = rig.source_url(&respelled);
    let checked = rig.cli(&["check", "--export", name]);
    assert!(
        checked.status.success(),
        "{}",
        String::from_utf8_lossy(&checked.stderr)
    );
    let cost = CheckCost {
        connections: forward.accepted(),
        probes: probes_of(&forward),
    };
    let after = rig.run_after(
        &["check", "--export", name],
        &["--export", name],
        Pairing::SameRefusal,
    );
    assert!(after.green, "the check the run is held to vouches for it");
    assert_eq!(
        delivered_rows(out),
        1,
        "the run the check vouched for delivered the one source row"
    );
    cost
}

/// One export, with or without a `columns:` override, as `rig_of` builds it.
fn overridden_or_plain(rig: Rig, declared: Option<(&str, &str)>, out: &std::path::Path) -> Rig {
    let rig = rig.mode("full").dest_path(out.to_path_buf());
    match declared {
        Some((column, ty)) => rig
            .export_line("columns:")
            .export_line(&format!("  {column}: \"{ty}\"")),
        None => rig,
    }
}

/// `check` reads the first row of an overridden export once, on the plan's own connection, the only one the check opens; the driver puts `sent.0` of one probe on the wire `sent.1` times; the run after it delivers.
fn check_probes_an_override_once(
    rig_of: impl Fn(&str) -> Rig,
    url: &str,
    column: &str,
    ty: &str,
    tag: &str,
    sent: (&str, usize),
) {
    let probes_of = |forward: &TcpForward| forward.sent_count(sent.0);
    let out = tempfile::tempdir().unwrap();
    let name = unique_name(tag);
    let with = check_cost_through_forward(
        overridden_or_plain(rig_of(&name), Some((column, ty)), out.path()),
        &name,
        url,
        out.path(),
        &probes_of,
    );
    assert_eq!(
        with.probes, sent.1,
        "the first-row probe of one overridden export is sent once"
    );
    assert_eq!(
        with.connections, 1,
        "every question of the check over one connection"
    );
    let out = tempfile::tempdir().unwrap();
    let name = unique_name(tag);
    let without = check_cost_through_forward(
        overridden_or_plain(rig_of(&name), None, out.path()),
        &name,
        url,
        out.path(),
        &probes_of,
    );
    assert_eq!(without.probes, 0, "no override, no first-row probe");
    assert_eq!(
        without.connections, 1,
        "every question of the check over one connection"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_reads_the_first_row_of_an_overridden_export_once_postgres() {
    let pg = needs::<Postgres>();
    let pg_url = pg.url();
    check_probes_an_override_once(
        |name| Rig::pg_batch(name).query("SELECT CAST(1 AS BIGINT) AS n"),
        pg_url.as_str(),
        "n",
        "int64",
        "ovw_once_pg",
        (FIRST_ROW_PROBE, 1),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_reads_the_first_row_of_an_overridden_export_once_mysql() {
    let mysql = needs::<Mysql>();
    check_probes_an_override_once(
        |name| Rig::mysql_batch(name).query("SELECT CAST(1.5 AS DECIMAL(12,2)) AS n"),
        &mysql.url(),
        "n",
        "decimal(12,2)",
        "ovw_once_my",
        (MYSQL_EXECUTE, 2),
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_reads_the_first_row_of_an_overridden_export_once_oracle() {
    let oracle = needs::<Oracle>();
    check_probes_an_override_once(
        |name| Rig::oracle_batch(name).query("SELECT CAST(1.5 AS NUMBER(12,2)) AS N FROM dual"),
        &oracle.url(),
        "N",
        "decimal(12,2)",
        "ovw_once_or",
        (FIRST_ROW_PROBE, 2),
    );
}

/// First-row probes the server executed over a statement holding `marker`, read from its plan-cache statistics.
fn mssql_first_row_probes_of(marker: &str) -> i64 {
    mssql_query_i64(&format!(
        "SELECT ISNULL(SUM(qs.execution_count), 0) FROM sys.dm_exec_query_stats qs \
         CROSS APPLY sys.dm_exec_sql_text(qs.sql_handle) t \
         WHERE t.text LIKE '%{FIRST_ROW_PROBE}%' AND t.text LIKE '%{marker}%' \
         AND t.text NOT LIKE '%dm_exec_query_stats%'"
    ))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_reads_the_first_row_of_an_overridden_export_once_mssql() {
    let mssql = needs::<Mssql>();
    let marker = unique_name("ovw_once_ms_col");
    let out = tempfile::tempdir().unwrap();
    let name = unique_name("ovw_once_ms");
    let rig = overridden_or_plain(
        Rig::mssql_batch(&name).query(&format!("SELECT CAST(1.5 AS DECIMAL(12,2)) AS {marker}")),
        Some((&marker, "decimal(12,2)")),
        out.path(),
    );
    let cost = check_cost_through_forward(rig, &name, &mssql.url(), out.path(), &|_| {
        usize::try_from(mssql_first_row_probes_of(&marker)).unwrap()
    });
    assert_eq!(
        cost.probes, 1,
        "the server executed the first-row probe of one overridden export once"
    );
    assert_eq!(
        cost.connections, 1,
        "every question of the check over one connection"
    );
}

/// Makes the one-row table of a collision and returns its name with the guard that drops it.
type CollisionTable = dyn Fn(&Collision) -> (String, Box<dyn std::any::Any>);

/// One engine's shape of the partition-child collision: its rig, the column, a declaration it accepts, one it refuses and how.
struct Collision {
    engine: SourceType,
    date_column: &'static str,
    rig: fn(&str) -> Rig,
    column_type: &'static str,
    column: &'static str,
    value: &'static str,
    valid: &'static str,
    refused: &'static str,
    refusal: Refused<'static>,
}

const POSTGRES_COLLISION: Collision = Collision {
    engine: SourceType::Postgres,
    date_column: "d",
    rig: Rig::pg_batch,
    column_type: "DOUBLE PRECISION",
    column: "n",
    value: "1.5",
    valid: "float64",
    refused: "string",
    refusal: Refused::by_code(CODE, 1),
};

const MYSQL_COLLISION: Collision = Collision {
    engine: SourceType::Mysql,
    date_column: "d",
    rig: Rig::mysql_batch,
    column_type: "VARCHAR(20)",
    column: "u",
    value: "'not-a-uuid'",
    valid: "string",
    refused: "uuid",
    refusal: Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5),
};

const MSSQL_COLLISION: Collision = Collision {
    engine: SourceType::Mssql,
    date_column: "d",
    rig: Rig::mssql_batch,
    column_type: "FLOAT",
    column: "n",
    value: "1.5",
    valid: "float64",
    refused: "string",
    refusal: Refused::by_code(CODE, 1),
};

#[cfg(feature = "oracle")]
const ORACLE_COLLISION: Collision = Collision {
    engine: SourceType::Oracle,
    date_column: "D",
    rig: Rig::oracle_batch,
    column_type: "TIMESTAMP",
    column: "N",
    value: "TIMESTAMP '2024-01-01 10:30:00'",
    valid: "timestamp",
    refused: "date",
    refusal: Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5),
};

/// A partitioned export `name` with a valid override and a declared export named like its child with a refused one, in the order `child_first` says; `nested` makes the declared child partitioned too.
fn partition_child_collision_rig(
    c: &Collision,
    table: &str,
    name: &str,
    shape: (bool, bool),
    root: &std::path::Path,
) -> Rig {
    let (child_first, nested) = shape;
    let query = format!("SELECT {}, {} FROM {table}", c.date_column, c.column);
    let parent = (name.to_string(), c.valid, true);
    let declared = (format!("{name}__2024-01-01"), c.refused, nested);
    let [first, second] = if child_first {
        [declared, parent]
    } else {
        [parent, declared]
    };
    let mut out = (c.rig)(&first.0)
        .query(&query)
        .mode("full")
        .export_line("columns:")
        .export_line(&format!("  {}: \"{}\"", c.column, first.1));
    if first.2 {
        out = out
            .export_line(&format!("partition_by: {}", c.date_column))
            .export_line("partition_granularity: day")
            .dest_path(root.join("{partition}"));
    }
    out = out
        .also_export(&second.0, &query)
        .also_export_line("columns:")
        .also_export_line(&format!("  {}: \"{}\"", c.column, second.1));
    match second.2 {
        true => out
            .also_export_line(&format!("partition_by: {}", c.date_column))
            .also_export_line("partition_granularity: day")
            .also_export_dest_suffix("{partition}"),
        false => out,
    }
}

/// `check` of a config whose declared export is named like a partition child refuses it by the run's code and exit, and says nothing the run would not.
fn check_probes_a_declared_export_named_like_a_partition_child(
    c: &Collision,
    create: &CollisionTable,
    shape: (bool, bool),
) {
    needs_source::<()>(c.engine);
    let name = unique_name("ovw_pchild");
    let (table, _guard) = create(c);
    let out = tempfile::tempdir().unwrap();
    let rig = partition_child_collision_rig(c, &table, &name, shape, out.path());
    let child = format!("{name}__2024-01-01");
    let after = rig.run_after(&["check"], &["--export", &child], Pairing::SameRefusal);
    assert_refused(&after.preflight, c.refusal);
    assert_refused(&after.run, c.refusal);
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&after.preflight.stdout),
        String::from_utf8_lossy(&after.preflight.stderr)
    );
    for advisory in ["Rejected:", "note[values-unread]", "Verdicts"] {
        assert!(
            !said.contains(advisory),
            "check refused after printing `{advisory}`:\n{said}"
        );
    }
}

/// The statements that make and fill the one-row table `table` of `c`, the date column `d` first.
fn collision_table_sql(c: &Collision, table: &str, date: &str) -> [String; 2] {
    [
        format!(
            "CREATE TABLE {table} (d DATE, {} {})",
            c.column, c.column_type
        ),
        format!("INSERT INTO {table} VALUES ({date}, {})", c.value),
    ]
}

/// Runs one collision shape on Postgres, the table dropped after.
fn collision_on_postgres(shape: (bool, bool)) {
    check_probes_a_declared_export_named_like_a_partition_child(
        &POSTGRES_COLLISION,
        &|c| {
            let table = unique_name("ovw_pchild_tbl");
            for sql in collision_table_sql(c, &table, "'2024-01-01'") {
                pg_connect().batch_execute(&sql).unwrap();
            }
            (table.clone(), Box::new(PgTable::adopt(table)))
        },
        shape,
    );
}

/// Runs one collision shape on MySQL, the table dropped after.
fn collision_on_mysql(shape: (bool, bool)) {
    check_probes_a_declared_export_named_like_a_partition_child(
        &MYSQL_COLLISION,
        &|c| {
            let table = unique_name("ovw_pchild_tbl");
            for sql in collision_table_sql(c, &table, "'2024-01-01'") {
                mysql::prelude::Queryable::query_drop(&mut mysql_connect(), sql).unwrap();
            }
            (table.clone(), Box::new(MysqlTable::adopt(table)))
        },
        shape,
    );
}

/// Runs one collision shape on SQL Server, the table dropped after.
fn collision_on_mssql(shape: (bool, bool)) {
    check_probes_a_declared_export_named_like_a_partition_child(
        &MSSQL_COLLISION,
        &|c| {
            let table = unique_name("ovw_pchild_tbl");
            for sql in collision_table_sql(c, &table, "'2024-01-01'") {
                mssql_exec(&sql);
            }
            (table.clone(), Box::new(MssqlTable::adopt(table)))
        },
        shape,
    );
}

/// Runs one collision shape on Oracle, the table dropped after.
#[cfg(feature = "oracle")]
fn collision_on_oracle(shape: (bool, bool)) {
    check_probes_a_declared_export_named_like_a_partition_child(
        &ORACLE_COLLISION,
        &|c| {
            let table = OracleTable::create(
                "ovw_pchild_tbl",
                &format!("D DATE, {} {}", c.column, c.column_type),
            );
            ora_exec(&format!(
                "INSERT INTO {} VALUES (DATE '2024-01-01', {})",
                table.name(),
                c.value
            ));
            (table.name().to_string(), Box::new(table))
        },
        shape,
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_probes_a_declared_export_named_like_a_partition_child_postgres() {
    collision_on_postgres((false, false));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_probes_a_declared_export_named_like_a_partition_child_declared_first_postgres() {
    collision_on_postgres((true, false));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_probes_a_partitioned_export_named_like_a_partition_child_postgres() {
    collision_on_postgres((false, true));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_probes_a_partitioned_export_named_like_a_partition_child_declared_first_postgres() {
    collision_on_postgres((true, true));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_probes_a_declared_export_named_like_a_partition_child_mysql() {
    collision_on_mysql((false, false));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_probes_a_declared_export_named_like_a_partition_child_declared_first_mysql() {
    collision_on_mysql((true, false));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_probes_a_partitioned_export_named_like_a_partition_child_mysql() {
    collision_on_mysql((false, true));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_probes_a_partitioned_export_named_like_a_partition_child_declared_first_mysql() {
    collision_on_mysql((true, true));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_probes_a_declared_export_named_like_a_partition_child_mssql() {
    collision_on_mssql((false, false));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_probes_a_declared_export_named_like_a_partition_child_declared_first_mssql() {
    collision_on_mssql((true, false));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_probes_a_partitioned_export_named_like_a_partition_child_mssql() {
    collision_on_mssql((false, true));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_probes_a_partitioned_export_named_like_a_partition_child_declared_first_mssql() {
    collision_on_mssql((true, true));
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn check_probes_a_declared_export_named_like_a_partition_child_oracle() {
    collision_on_oracle((false, false));
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn check_probes_a_declared_export_named_like_a_partition_child_declared_first_oracle() {
    collision_on_oracle((true, false));
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn check_probes_a_partitioned_export_named_like_a_partition_child_oracle() {
    collision_on_oracle((false, true));
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn check_probes_a_partitioned_export_named_like_a_partition_child_declared_first_oracle() {
    collision_on_oracle((true, true));
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn check_probes_a_declared_export_named_like_a_baseline_leg_postgres() {
    let _postgres_cdc = needs::<PostgresCdc>();
    let mut scn = CdcScenario::pg_with(
        "cdcw_leg_pg",
        "id BIGINT PRIMARY KEY, v DOUBLE PRECISION",
        |r, _| {
            r.cdc_line("initial: snapshot")
                .export_line("columns:")
                .export_line("  v: \"float64\"")
        },
    );
    scn.insert(1);
    scn.settle();
    let leg = format!("{}__snapshot_{}", scn.rig.export_name(), scn.table);
    let query = format!("SELECT id, v FROM {}", scn.table);
    let rig =
        crate::check_override_wire_cdc::a_refused_baseline_may_leave_its_schema_and_checkpoint(
            scn.rig
                .also_export(&leg, &query)
                .also_export_line("columns:")
                .also_export_line("  v: \"string\""),
        );
    let after = rig.run_after(&["check"], &["--export", &leg], Pairing::SameRefusal);
    assert_refused(&after.preflight, Refused::by_code(CODE, 1));
    assert_refused(&after.run, Refused::by_code(CODE, 1));
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&after.preflight.stdout),
        String::from_utf8_lossy(&after.preflight.stderr)
    );
    for advisory in ["Rejected:", "note[values-unread]", "Verdicts"] {
        assert!(
            !said.contains(advisory),
            "check refused after printing `{advisory}`:\n{said}"
        );
    }
}
