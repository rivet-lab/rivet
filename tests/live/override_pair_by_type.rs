//! A `columns:` override whose outcome could depend on the value is refused by its types alone, so `check` and the run read one table and give one answer, whatever the rows hold; the refusal's remedies are run as printed.

use crate::check_override_wire::check_and_run_refuse_alike_of;
use crate::common::*;
use crate::live_int_to_float_override::readback_only;
use arrow::datatypes::DataType;

const WIRE: Refused<'static> = Refused::by_code("RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1);
const VALUE: Refused<'static> = Refused::by_code("RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);

/// A source table and the rig that exports it whole.
struct Fixture {
    rig: Rig,
    from: String,
    column: &'static str,
    _guard: Box<dyn std::any::Any>,
}

/// Builds a table `(id, c <ty>)` holding `rows` as `(id, literal)`.
type Make = fn(&str, &[(u32, &str)]) -> Fixture;

/// What the refusal's printed remedy does once the override is gone: the source's own type, a printed query, or a printed declaration.
enum Then<'a> {
    Keep(&'a [&'a str]),
    NoQuery(&'a [&'a str]),
    Query(DataType, &'a [&'a str]),
    Declared(DataType, &'a [&'a str]),
}

fn rows_of<'a>(values: &'a [&'a str]) -> Vec<(u32, &'a str)> {
    (1..).zip(values.iter().copied()).collect()
}

fn mysql_fx(ty: &str, rows: &[(u32, &str)]) -> Fixture {
    use mysql::prelude::Queryable;
    let table = unique_name("opt_my");
    let mut conn = mysql_connect();
    conn.query_drop(format!(
        "CREATE TABLE {table} (id INT PRIMARY KEY, c {ty} NULL)"
    ))
    .unwrap();
    let guard = MysqlTable::adopt(table.clone());
    for (id, v) in rows {
        conn.query_drop(format!("INSERT INTO {table} (id, c) VALUES ({id}, {v})"))
            .unwrap();
    }
    Fixture {
        rig: readback_only(Rig::mysql_batch(&table).mode("full")),
        from: table,
        column: "c",
        _guard: Box::new(guard),
    }
}

fn pg_fx(ty: &str, rows: &[(u32, &str)]) -> Fixture {
    let table = unique_name("opt_pg");
    let mut conn = pg_connect();
    conn.batch_execute(&format!(
        "CREATE TABLE {table} (id INT PRIMARY KEY, c {ty})"
    ))
    .unwrap();
    let guard = PgTable::adopt(table.clone());
    for (id, v) in rows {
        conn.batch_execute(&format!("INSERT INTO {table} (id, c) VALUES ({id}, {v})"))
            .unwrap();
    }
    Fixture {
        rig: readback_only(Rig::pg_batch(&table).mode("full")),
        from: table,
        column: "c",
        _guard: Box::new(guard),
    }
}

fn mssql_fx(ty: &str, rows: &[(u32, &str)]) -> Fixture {
    let table = unique_name("opt_ms");
    mssql_exec(&format!(
        "CREATE TABLE {table} (id INT PRIMARY KEY, c {ty} NULL)"
    ));
    let guard = MssqlTable::adopt(table.clone());
    for (id, v) in rows {
        mssql_exec(&format!("INSERT INTO {table} (id, c) VALUES ({id}, {v})"));
    }
    Fixture {
        rig: readback_only(Rig::mssql_batch(&table).mode("full")),
        from: table,
        column: "c",
        _guard: Box::new(guard),
    }
}

#[cfg(feature = "oracle")]
fn oracle_fx(ty: &str, rows: &[(u32, &str)]) -> Fixture {
    let t = OracleTable::create("opt_or", &format!("id NUMBER(10) PRIMARY KEY, c {ty}"));
    for (id, v) in rows {
        ora_exec(&format!(
            "INSERT INTO {} (id, c) VALUES ({id}, {v})",
            t.name()
        ));
    }
    Fixture {
        rig: readback_only(Rig::oracle_batch(t.name()).mode("full")),
        from: t.name().to_string(),
        column: "C",
        _guard: Box::new(t),
    }
}

/// The text between the first `after` of `said` and the next backtick.
fn printed<'a>(said: &'a str, after: &str) -> &'a str {
    let at = said
        .find(after)
        .unwrap_or_else(|| panic!("`{after}` printed in: {said}"))
        + after.len();
    said[at..].split('`').next().unwrap()
}

/// The run and both `check` spellings refuse `type -> declared` by the table's code, the refusal prints the remedies, and each remedy delivers `then` right after, with nothing reset.
fn pair(make: Make, ty: &str, values: &[&str], declared: &str, then: Then<'_>) {
    let Fixture {
        rig,
        from,
        column,
        _guard,
    } = make(ty, &rows_of(values));
    let mut rig = rig.export_line(&format!("columns: {{{column}: \"{declared}\"}}"));
    let what = format!("{ty} -> {declared}");
    let said = check_and_run_refuse_alike_of(&rig, rig.export_name(), WIRE);
    assert!(
        said.contains("keep the source's own type (remove the override)"),
        "{what}: {said}"
    );
    rig.set_export_lines(&[]);
    let (kind, want) = match then {
        Then::Keep(want) => (None, want),
        Then::NoQuery(want) => {
            assert!(
                said.contains("has no query expression that returns that type"),
                "{what}: {said}"
            );
            (None, want)
        }
        Then::Query(kind, want) => {
            let expr = printed(&said, "`query:` with `");
            rig = rig.query(&format!("SELECT {expr} FROM {from}"));
            (Some(kind), want)
        }
        Then::Declared(kind, want) => {
            let decl = printed(&said, "declare `").to_string();
            rig.set_export_lines(&[&format!("columns: {{{column}: \"{decl}\"}}")]);
            (Some(kind), want)
        }
    };
    rig.run_ok();
    if let Some(kind) = kind {
        assert_eq!(parquet_column_type(&rig.out_dir(), column), kind, "{what}");
    }
    let got: Vec<_> = dir_parquet_display(&rig.out_dir(), column)
        .into_iter()
        .map(|v| v.map(|s| s.to_lowercase()))
        .collect();
    let want: Vec<_> = want.iter().map(|s| Some(s.to_lowercase())).collect();
    assert_eq!(got, want, "{what}: remedy");
}

/// A MySQL integer or bit column under a narrower integer, a flag or a float is refused by type though the value fits, and the remedy delivers; `check` and the run agree.
#[test]
#[ignore = "live: mysql"]
fn an_integer_pair_that_could_lose_a_value_is_refused_by_type_mysql() {
    require_alive(LiveService::Mysql);
    let u64max = "18446744073709551615";
    let dec19 = DataType::Decimal128(19, 0);
    for (ty, value, declared, then) in [
        ("BIGINT UNSIGNED", "1", "bool", Then::NoQuery(&["1"])),
        ("BIGINT UNSIGNED", u64max, "bool", Then::NoQuery(&[u64max])),
        ("BIGINT UNSIGNED", "1", "int64", Then::Keep(&["1"])),
        ("BIGINT UNSIGNED", "1", "int32", Then::Keep(&["1"])),
        ("BIT(64)", "b'101'", "bool", Then::Keep(&["5"])),
        ("BIT(64)", "b'101'", "int64", Then::Keep(&["5"])),
        ("BIT(64)", "b'101'", "int32", Then::Keep(&["5"])),
        ("BIT(64)", "b'101'", "int16", Then::Keep(&["5"])),
        ("INT", "1", "bool", Then::NoQuery(&["1"])),
        ("BIGINT", "1", "bool", Then::NoQuery(&["1"])),
        ("BIGINT", "1", "int32", Then::NoQuery(&["1"])),
        ("INT", "1", "int16", Then::Keep(&["1"])),
        ("INT UNSIGNED", "1", "int32", Then::Keep(&["1"])),
        ("MEDIUMINT UNSIGNED", "1", "int16", Then::Keep(&["1"])),
        ("SMALLINT UNSIGNED", "1", "int16", Then::Keep(&["1"])),
        (
            "INT UNSIGNED",
            "1",
            "float4",
            Then::Declared(DataType::Decimal128(10, 0), &["1"]),
        ),
        (
            "BIGINT",
            "9007199254740993",
            "float8",
            Then::Declared(dec19.clone(), &["9007199254740993"]),
        ),
        (
            "BIGINT",
            "1",
            "float4",
            Then::Declared(dec19.clone(), &["1"]),
        ),
        (
            "INT",
            "16777217",
            "float4",
            Then::Declared(DataType::Decimal128(10, 0), &["16777217"]),
        ),
        (
            "BIGINT UNSIGNED",
            u64max,
            "float8",
            Then::Declared(DataType::Decimal128(20, 0), &[u64max]),
        ),
        (
            "BIGINT",
            "-9223372036854775808",
            "decimal(18,0)",
            Then::Declared(dec19, &["-9223372036854775808"]),
        ),
        ("DECIMAL(10,0)", "1", "int32", Then::Keep(&["1"])),
        (
            "TIMESTAMP NULL",
            "'2024-01-02 03:04:05'",
            "date",
            Then::Query(DataType::Date32, &["2024-01-02"]),
        ),
    ] {
        pair(mysql_fx, ty, &[value], declared, then);
    }
}

/// A MySQL pair every value of the source fits is still delivered, equal to the source, whatever the width of the type it is read as.
#[test]
#[ignore = "live: mysql"]
fn an_integer_pair_that_holds_every_value_is_delivered_equal_mysql() {
    require_alive(LiveService::Mysql);
    for (ty, value, declared, want) in [
        ("BIGINT", "-7", "int64", "-7"),
        ("INT", "7", "int64", "7"),
        ("SMALLINT", "7", "int32", "7"),
        ("SMALLINT", "7", "float4", "7.0"),
        ("INT", "2147483647", "float8", "2147483647.0"),
        ("INT UNSIGNED", "4294967295", "float8", "4294967295.0"),
        ("INT UNSIGNED", "4294967295", "int64", "4294967295"),
        ("MEDIUMINT UNSIGNED", "16777215", "int32", "16777215"),
        ("MEDIUMINT UNSIGNED", "16777215", "float4", "16777215.0"),
        ("MEDIUMINT", "-8388608", "float4", "-8388608.0"),
        ("MEDIUMINT", "-8388608", "int32", "-8388608"),
        ("SMALLINT UNSIGNED", "65535", "float4", "65535.0"),
        ("SMALLINT UNSIGNED", "65535", "int32", "65535"),
        ("DECIMAL(9,0)", "999999999", "int32", "999999999"),
        (
            "DECIMAL(18,0)",
            "999999999999999999",
            "int64",
            "999999999999999999",
        ),
        (
            "BIGINT UNSIGNED",
            "18446744073709551615",
            "decimal(20,0)",
            "18446744073709551615",
        ),
        ("TINYINT(1)", "-100", "decimal(3,0)", "-100"),
        ("BIT(16)", "b'101'", "int64", "5"),
        ("BIT(64)", "b'101'", "binary", "0000000000000005"),
    ] {
        let Fixture {
            rig,
            column,
            _guard,
            ..
        } = mysql_fx(ty, &[(1, value)]);
        let rig = rig.export_line(&format!("columns: {{{column}: \"{declared}\"}}"));
        rig.run_ok();
        let got = dir_parquet_display(&rig.out_dir(), column);
        assert_eq!(
            got.iter()
                .map(|v| v.as_deref().map(str::to_lowercase))
                .collect::<Vec<_>>(),
            vec![Some(want.to_string())],
            "{ty} -> {declared}"
        );
    }
}

/// A PostgreSQL integer or date-time under a flag, a narrower integer, a narrow decimal or a date is refused by type; each printed remedy delivers.
#[test]
#[ignore = "live: postgres"]
fn an_integer_pair_that_could_lose_a_value_is_refused_by_type_postgres() {
    require_alive(LiveService::Postgres);
    for (ty, value, declared, then) in [
        (
            "INT",
            "1",
            "bool",
            Then::Query(DataType::Boolean, &["true"]),
        ),
        ("BIGINT", "1", "int32", Then::Query(DataType::Int32, &["1"])),
        ("BIGINT", "1", "int16", Then::Query(DataType::Int16, &["1"])),
        ("INT", "1", "int16", Then::Query(DataType::Int16, &["1"])),
        (
            "BIGINT",
            "9007199254740993",
            "decimal(18,0)",
            Then::Declared(DataType::Decimal128(19, 0), &["9007199254740993"]),
        ),
        (
            "TIMESTAMP",
            "'2024-01-02 03:04:05'",
            "date",
            Then::Query(DataType::Date32, &["2024-01-02"]),
        ),
        ("NUMERIC(10,0)", "1", "int16", Then::Keep(&["1"])),
    ] {
        pair(pg_fx, ty, &[value], declared, then);
    }
}

/// A SQL Server integer or date-time under a flag, a narrower type or a nanosecond timestamp is refused by type; each printed remedy delivers.
#[test]
#[ignore = "live: mssql"]
fn an_integer_pair_that_could_lose_a_value_is_refused_by_type_mssql() {
    require_alive(LiveService::Mssql);
    for (ty, value, declared, then) in [
        (
            "INT",
            "1",
            "bool",
            Then::Query(DataType::Boolean, &["true"]),
        ),
        ("BIGINT", "1", "int32", Then::Query(DataType::Int32, &["1"])),
        ("INT", "1", "int16", Then::Query(DataType::Int16, &["1"])),
        (
            "BIGINT",
            "9007199254740993",
            "decimal(18,0)",
            Then::Declared(DataType::Decimal128(19, 0), &["9007199254740993"]),
        ),
        (
            "DATETIME2(3)",
            "'2024-01-02T03:04:05'",
            "date",
            Then::Query(DataType::Date32, &["2024-01-02"]),
        ),
    ] {
        pair(mssql_fx, ty, &[value], declared, then);
    }
}

/// An Oracle DATE or TIMESTAMP under `date` is refused by type, a midnight value included; Oracle has no date-only column to derive, so the remedy keeps the timestamp.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: oracle"]
fn a_timestamp_under_a_date_override_is_refused_by_type_oracle() {
    require_alive(LiveService::Oracle);
    for (ty, value, delivered) in [
        (
            "TIMESTAMP(6)",
            "TIMESTAMP '2024-01-02 00:00:00'",
            "2024-01-02T00:00:00",
        ),
        (
            "TIMESTAMP(6)",
            "TIMESTAMP '2024-01-02 10:30:00'",
            "2024-01-02T10:30:00",
        ),
        ("DATE", "DATE '2024-01-02'", "2024-01-02T00:00:00"),
    ] {
        let Fixture {
            rig,
            column,
            _guard,
            ..
        } = oracle_fx(ty, &[(1, value)]);
        let mut rig = rig.export_line(&format!("columns: {{{column}: \"date\"}}"));
        let said = check_and_run_refuse_alike_of(&rig, rig.export_name(), WIRE);
        assert!(said.contains("Oracle has no query expression"), "{said}");
        rig.set_export_lines(&[]);
        rig.run_ok();
        let got = dir_parquet_display(&rig.out_dir(), column);
        assert!(
            got[0].as_deref().is_some_and(|v| v.starts_with(delivered)),
            "{ty}: {got:?}"
        );
    }
}

/// An Oracle NUMBER under a flag, a narrower integer, a float or a nanosecond timestamp is refused by type, a NUMBER whose digits fit is not; the printed query or declaration delivers.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: oracle"]
fn a_number_pair_that_could_lose_a_value_is_refused_by_type_oracle() {
    require_alive(LiveService::Oracle);
    for (ty, value, declared, then) in [
        (
            "NUMBER(18,0)",
            "5",
            "int32",
            Then::Query(DataType::Int32, &["5"]),
        ),
        ("NUMBER(5,0)", "5", "int16", Then::NoQuery(&["5"])),
        (
            "NUMBER(1,0)",
            "1",
            "bool",
            Then::Query(DataType::Boolean, &["true"]),
        ),
        (
            "NUMBER(18,0)",
            "9007199254740993",
            "float8",
            Then::Declared(DataType::Decimal128(18, 0), &["9007199254740993"]),
        ),
        (
            "NUMBER(19,0)",
            "123456789012345678",
            "int64",
            Then::Query(DataType::Int64, &["123456789012345678"]),
        ),
    ] {
        pair(oracle_fx, ty, &[value], declared, then);
    }
}

/// An Oracle NUMBER(p,0) whose p digits fit the declared integer or float is delivered, as the type says, whatever width rivet reads it as.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: oracle"]
fn a_number_whose_digits_fit_the_declared_type_is_delivered_oracle() {
    require_alive(LiveService::Oracle);
    for (ty, value, declared, kind, want) in [
        ("NUMBER(4,0)", "9999", "int16", DataType::Int16, "9999"),
        ("NUMBER(1,0)", "-9", "int16", DataType::Int16, "-9"),
        (
            "NUMBER(9,0)",
            "999999999",
            "int32",
            DataType::Int32,
            "999999999",
        ),
        (
            "NUMBER(7,0)",
            "9999999",
            "float8",
            DataType::Float64,
            "9999999",
        ),
    ] {
        let Fixture {
            rig,
            column,
            _guard,
            ..
        } = oracle_fx(ty, &[(1, value)]);
        let rig = rig.export_line(&format!("columns: {{{column}: \"{declared}\"}}"));
        rig.run_ok();
        assert_eq!(parquet_column_type(&rig.out_dir(), column), kind, "{ty}");
        let got = dir_parquet_display(&rig.out_dir(), column);
        assert_eq!(
            got[0].as_deref().map(|v| v.trim_end_matches(".0")),
            Some(want),
            "{ty} -> {declared}"
        );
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

/// A pair that still reads a value is probed on the first row in order, so twenty checks give the verdict of the run, whichever row the engine would have returned first.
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

/// A RAW column of a table keyed by `id`, whose first row in key order is no 16-byte uuid and is not the column's smallest value, is refused by `check` as by the run, every time.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: oracle"]
fn the_probe_of_a_table_is_ordered_by_its_key_oracle() {
    require_alive(LiveService::Oracle);
    let Fixture {
        rig,
        column,
        _guard,
        ..
    } = oracle_fx(
        "RAW(16)",
        &[
            (2, "HEXTORAW('22222222222222222222222222222222')"),
            (1, "HEXTORAW('FF')"),
            (3, "HEXTORAW('33333333333333333333333333333333')"),
        ],
    );
    let rig = rig.export_line(&format!("columns: {{{column}: uuid}}"));
    twenty_checks_give_the_runs_verdict(&rig, rig.export_name());
}

/// A microsecond timestamp under `timestamp_ns` is still read per value: the row first in key order is probed, so twenty checks give the verdict of the run on a table whose first row in key order is out of range and is not the column's smallest value.
#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: oracle"]
fn a_microsecond_timestamp_under_a_nanosecond_one_is_probed_in_key_order_oracle() {
    require_alive(LiveService::Oracle);
    let Fixture {
        rig,
        column,
        _guard,
        ..
    } = oracle_fx(
        "TIMESTAMP(6)",
        &[
            (2, "TIMESTAMP '2020-01-01 00:00:00'"),
            (1, "TIMESTAMP '2500-01-01 00:00:00'"),
        ],
    );
    let rig = rig.export_line(&format!("columns: {{{column}: timestamp_ns}}"));
    twenty_checks_give_the_runs_verdict(&rig, rig.export_name());
}

/// A text column of a table keyed by `id` whose first row in key order is bad and sorts after the good ones is refused by `check` as by the run, every time.
fn the_probe_follows_the_key_not_the_column(make: Make, ty: &str, declared: &str, rows: &[&str]) {
    let Fixture {
        rig,
        column,
        _guard,
        ..
    } = make(ty, &[(2, rows[1]), (1, rows[0]), (3, rows[2])]);
    let rig = rig.export_line(&format!("columns: {{{column}: \"{declared}\"}}"));
    twenty_checks_give_the_runs_verdict(&rig, rig.export_name());
}

#[test]
#[ignore = "live: mysql"]
fn the_probe_of_a_table_is_ordered_by_its_key_mysql() {
    require_alive(LiveService::Mysql);
    the_probe_follows_the_key_not_the_column(
        mysql_fx,
        "VARCHAR(40)",
        "int64",
        &["'zzz'", "'1'", "'2'"],
    );
}

#[test]
#[ignore = "live: postgres"]
fn the_probe_of_a_table_is_ordered_by_its_key_postgres() {
    require_alive(LiveService::Postgres);
    the_probe_follows_the_key_not_the_column(pg_fx, "TEXT", "json", &["'zzz'", "'1'", "'2'"]);
}

#[test]
#[ignore = "live: mssql"]
fn the_probe_of_a_table_is_ordered_by_its_key_mssql() {
    require_alive(LiveService::Mssql);
    the_probe_follows_the_key_not_the_column(
        mssql_fx,
        "NVARCHAR(40)",
        "uuid",
        &[
            "'zzz'",
            "'11111111-1111-1111-1111-111111111111'",
            "'22222222-2222-2222-2222-222222222222'",
        ],
    );
}

/// A text column declared `json` whose first value is not JSON is refused by `check` with the code and exit of the run, which judges the same value.
#[test]
#[ignore = "live: postgres"]
fn a_text_declared_json_is_judged_by_the_probe_as_by_the_run_postgres() {
    require_alive(LiveService::Postgres);
    let Fixture {
        rig,
        column,
        _guard,
        ..
    } = pg_fx("TEXT", &[(1, "'not json'")]);
    let rig = rig.export_line(&format!("columns: {{{column}: json}}"));
    let said = check_and_run_refuse_alike_of(&rig, rig.export_name(), VALUE);
    assert!(said.contains("not JSON"), "{said}");
}

/// A keyless table with a point and a composite holding one (neither can be ordered by) and a text column declared `json` over 'abc' is refused by `check` as by the run: the probe orders by the declared column only.
#[test]
#[ignore = "live: postgres"]
fn a_keyless_table_with_an_unorderable_column_is_probed_postgres() {
    require_alive(LiveService::Postgres);
    let table = unique_name("opt_pt");
    let shape = format!("{table}_shape");
    let mut conn = pg_connect();
    conn.batch_execute(&format!(
        "CREATE TYPE {shape} AS (p point); \
         CREATE TABLE {table} (loc point, shape {shape}, code text)"
    ))
    .unwrap();
    let _guard = PgTable::adopt(table.clone());
    conn.batch_execute(&format!(
        "INSERT INTO {table} VALUES ('(1,1)', ROW('(1,1)'), 'abc'), ('(2,2)', ROW('(2,2)'), 'xyz')"
    ))
    .unwrap();
    let rig =
        readback_only(Rig::pg_batch(&table).mode("full")).export_line("columns: {code: json}");
    check_and_run_refuse_alike_of(&rig, &table, VALUE);
    drop(_guard);
    conn.batch_execute(&format!("DROP TYPE IF EXISTS {shape}"))
        .unwrap();
}

/// A SQL Server decimal the catalog gave a wider precision than its declaration is refused by that precision, whatever the rows hold, by `check` and the run alike; a declaration that holds it is delivered.
#[test]
#[ignore = "live: mssql"]
fn a_decimal_declared_narrower_than_its_catalog_precision_is_refused_by_type_mssql() {
    require_alive(LiveService::Mssql);
    for (ty, values) in [
        ("DECIMAL(38,10)", vec!["1.5", "100000000000000000000"]),
        ("DECIMAL(38,10)", vec!["1.5"]),
        ("DECIMAL(20,2)", vec!["1.5"]),
        ("DECIMAL(18,4)", vec!["1.5"]),
    ] {
        let Fixture {
            rig,
            column,
            _guard,
            ..
        } = mssql_fx(ty, &rows_of(&values));
        let rig = rig.export_line(&format!("columns: {{{column}: \"decimal(18,2)\"}}"));
        refused_by_type(&rig, ty);
    }
    let Fixture {
        rig,
        column,
        _guard,
        ..
    } = mssql_fx("DECIMAL(12,2)", &[(1, "1.5")]);
    let rig = rig.export_line(&format!("columns: {{{column}: \"decimal(18,2)\"}}"));
    rig.run_ok();
    assert_eq!(
        dir_parquet_display(&rig.out_dir(), column),
        vec![Some("1.50".to_string())]
    );
}

/// A decimal of a query the catalog cannot describe is read per value: its first value in order that overflows the declaration is refused by `check` as by the run.
#[test]
#[ignore = "live: mssql"]
fn a_decimal_of_a_query_is_probed_as_the_run_judges_it_mssql() {
    require_alive(LiveService::Mssql);
    let name = unique_name("opt_dec_ms");
    let rig = readback_only(
        Rig::mssql_batch(&name)
            .query(
                "SELECT CAST(-100000000000000000000 AS DECIMAL(38,10)) AS c \
                 UNION ALL SELECT CAST(1.5 AS DECIMAL(38,10))",
            )
            .mode("full"),
    )
    .export_line("columns: {c: \"decimal(18,2)\"}");
    check_and_run_refuse_alike_of(&rig, &name, VALUE);
}

/// A text column whose first value in order is no uuid is refused by `check` as by the run, every time, on a query with no key to order by.
#[test]
#[ignore = "live: mssql"]
fn the_probe_of_a_query_is_ordered_by_its_columns_mssql() {
    require_alive(LiveService::Mssql);
    let name = unique_name("opt_prb_ms");
    let rig = readback_only(
        Rig::mssql_batch(&name)
            .query(
                "SELECT CAST('11111111-1111-1111-1111-111111111111' AS NVARCHAR(40)) AS c \
                 UNION ALL SELECT '0 not a uuid' \
                 UNION ALL SELECT '22222222-2222-2222-2222-222222222222'",
            )
            .mode("full"),
    )
    .export_line("columns: {c: uuid}");
    twenty_checks_give_the_runs_verdict(&rig, &name);
}

/// Two values the collation calls equal, one of which (`TRUE`, the first by bytes) is no JSON, are ordered by their exact form: `check` reads the same one every time and gives the run's verdict.
#[test]
#[ignore = "live: mysql"]
fn two_values_a_collation_calls_equal_give_one_probe_row_mysql() {
    require_alive(LiveService::Mysql);
    let name = unique_name("opt_tie_my");
    let rig = readback_only(
        Rig::mysql_batch(&name)
            .query(
                "SELECT CAST('true' AS CHAR(5) CHARACTER SET utf8mb4) COLLATE utf8mb4_general_ci AS c \
                 UNION ALL SELECT 'TRUE'",
            )
            .mode("full"),
    )
    .export_line("columns: {c: json}");
    twenty_checks_give_the_runs_verdict(&rig, &name);
}

/// A nullable integer is judged by its own size: a decimal that holds the size is delivered equal, one that does not is refused by `check` and the run alike, whatever the rows hold.
#[test]
#[ignore = "live: mssql"]
fn a_nullable_integer_is_judged_by_its_own_size_mssql() {
    require_alive(LiveService::Mssql);
    for (ty, value, declared, want) in [
        ("INT", "-2147483648", "decimal(12,2)", "-2147483648.00"),
        ("INT", "7", "decimal(10,0)", "7"),
        ("SMALLINT", "32767", "decimal(7,2)", "32767.00"),
        ("TINYINT", "255", "decimal(5,2)", "255.00"),
        ("BIGINT", "1", "decimal(19,0)", "1"),
    ] {
        let Fixture {
            rig,
            column,
            _guard,
            ..
        } = mssql_fx(ty, &[(1, value)]);
        let rig = rig.export_line(&format!("columns: {{{column}: \"{declared}\"}}"));
        assert!(
            rig.cli(&["check", "--export", rig.export_name()])
                .status
                .success()
        );
        rig.run_ok();
        assert_eq!(
            dir_parquet_display(&rig.out_dir(), column),
            vec![Some(want.to_string())],
            "{ty} -> {declared}"
        );
    }
    for (ty, declared) in [
        ("INT", "decimal(9,0)"),
        ("SMALLINT", "decimal(4,0)"),
        ("TINYINT", "decimal(2,0)"),
        ("BIGINT", "decimal(18,0)"),
    ] {
        let Fixture {
            rig,
            column,
            _guard,
            ..
        } = mssql_fx(ty, &[(1, "1")]);
        let rig = rig.export_line(&format!("columns: {{{column}: \"{declared}\"}}"));
        refused_by_type(&rig, ty);
    }
}

/// A column with no override is delivered at the decimal type 0.34.1 gave it, whatever the server describes: a product at the first batch's scale with the widest precision, and a re-cast column at the table's declared precision.
#[test]
#[ignore = "live: mssql"]
fn a_decimal_with_no_override_keeps_its_delivered_type_mssql() {
    require_alive(LiveService::Mssql);
    let table = unique_name("opt_ms_keep");
    mssql_exec(&format!(
        "CREATE TABLE {table} (id INT PRIMARY KEY, price DECIMAL(10,2) NULL, qty INT NULL, amount DECIMAL(38,10) NULL)"
    ));
    let _guard = MssqlTable::adopt(table.clone());
    mssql_exec(&format!(
        "INSERT INTO {table} (id, price, qty, amount) VALUES (1, 1.50, 3, 1.5)"
    ));
    let rig = readback_only(
        Rig::mssql_batch(&table)
            .query(&format!(
                "SELECT id, price*qty AS total, CAST(amount AS DECIMAL(12,2)) AS amount FROM {table}"
            ))
            .mode("full"),
    );
    rig.run_ok();
    assert_eq!(
        parquet_column_type(&rig.out_dir(), "total"),
        DataType::Decimal128(38, 2)
    );
    assert_eq!(
        parquet_column_type(&rig.out_dir(), "amount"),
        DataType::Decimal128(38, 10)
    );
}

/// The server is asked to describe an export's query only when the export has a `columns:` override: a run with none sends no `dm_exec_describe_first_result_set`.
#[test]
#[ignore = "live: mssql"]
fn an_export_with_no_override_is_not_described_mssql() {
    require_alive(LiveService::Mssql);
    let Fixture {
        rig,
        column,
        from,
        _guard,
    } = mssql_fx("DECIMAL(12,2)", &[(1, "1.5")]);
    let described = || {
        mssql_query_i64_on(
            1433,
            &format!(
                "SELECT COUNT(*) FROM sys.dm_exec_query_stats s CROSS APPLY \
                 sys.dm_exec_sql_text(s.sql_handle) t WHERE t.text LIKE \
                 '%dm_exec_describe_first_result_set%{from}%' AND t.text NOT LIKE \
                 '%dm_exec_sql_text%'"
            ),
        )
    };
    rig.run_ok();
    assert_eq!(described(), 0, "a run with no override described its query");
    let rig = rig.export_line(&format!("columns: {{{column}: \"decimal(12,2)\"}}"));
    rig.run_ok();
    assert!(described() > 0, "control: a run with an override describes");
}

/// A column a query re-casts is judged as the query returns it, not as its table declares it: the override is delivered when it holds the cast type, and refused when it does not.
#[test]
#[ignore = "live: mssql"]
fn a_re_cast_column_is_judged_as_the_query_returns_it_mssql() {
    require_alive(LiveService::Mssql);
    for (ty, cast, declared, want) in [
        ("DECIMAL(38,10)", "DECIMAL(12,2)", "decimal(18,2)", "1.50"),
        ("DECIMAL(38,10)", "DECIMAL(20,4)", "decimal(20,4)", "1.5000"),
    ] {
        let Fixture {
            rig,
            column,
            from,
            _guard,
        } = mssql_fx(ty, &[(1, "1.5")]);
        let rig = rig
            .query(&format!(
                "SELECT id, CAST({column} AS {cast}) AS {column} FROM {from}"
            ))
            .export_line(&format!("columns: {{{column}: \"{declared}\"}}"));
        rig.run_ok();
        assert_eq!(
            dir_parquet_display(&rig.out_dir(), column),
            vec![Some(want.to_string())],
            "{ty} cast {cast}"
        );
    }
    let Fixture {
        rig,
        column,
        from,
        _guard,
    } = mssql_fx("DECIMAL(12,2)", &[(1, "1.5")]);
    let rig = rig
        .query(&format!(
            "SELECT id, CAST({column} AS DECIMAL(38,10)) AS {column} FROM {from}"
        ))
        .export_line(&format!("columns: {{{column}: \"decimal(12,2)\"}}"));
    refused_by_type(&rig, "re-cast wider");
}

/// A column that is not `json` and not text, declared `json`, is read per value: `check` refuses its first value that is not JSON as the run does, a PostgreSQL range and a PostgreSQL enum alike.
#[test]
#[ignore = "live: postgres"]
fn a_range_and_an_enum_declared_json_are_judged_by_the_probe_postgres() {
    require_alive(LiveService::Postgres);
    let kind = unique_name("opt_enum");
    let mut conn = pg_connect();
    conn.batch_execute(&format!("CREATE TYPE {kind} AS ENUM ('red', 'blue')"))
        .unwrap();
    for (ty, value) in [
        ("tsrange", "'[2020-01-01,2021-01-01)'"),
        ("numrange", "'[1,2)'"),
        (kind.as_str(), "'red'"),
    ] {
        let Fixture {
            rig,
            column,
            _guard,
            ..
        } = pg_fx(ty, &[(1, value)]);
        let rig = rig.export_line(&format!("columns: {{{column}: json}}"));
        let said = check_and_run_refuse_alike_of(&rig, rig.export_name(), VALUE);
        assert!(said.contains("not JSON"), "{ty}: {said}");
    }
    conn.batch_execute(&format!("DROP TYPE IF EXISTS {kind}"))
        .unwrap();
}

/// A PostgreSQL `json` column declared `json` is read per value: its first value, a lone surrogate the server stores as text, is refused by `check` as by the run.
#[test]
#[ignore = "live: postgres"]
fn a_json_column_declared_json_is_judged_by_the_probe_postgres() {
    require_alive(LiveService::Postgres);
    let Fixture {
        rig,
        column,
        _guard,
        ..
    } = pg_fx("json", &[(1, "'\"\\ud800\"'")]);
    let rig = rig.export_line(&format!("columns: {{{column}: json}}"));
    let said = check_and_run_refuse_alike_of(&rig, rig.export_name(), VALUE);
    assert!(said.contains("not JSON"), "{said}");
}

/// `check` reads each export's probe row once: a column the source cannot order, declared `json`, is warned about once, not once per probe, and the run delivers it.
#[test]
#[ignore = "live: postgres"]
fn check_reads_the_probe_row_of_an_export_once_postgres() {
    require_alive(LiveService::Postgres);
    let Fixture {
        rig,
        column,
        _guard,
        ..
    } = pg_fx("jsonpath", &[(1, "'1'")]);
    let rig = rig.export_line(&format!("columns: {{{column}: json}}"));
    let checked = rig.cli(&["check", "--export", rig.export_name()]);
    let said = String::from_utf8_lossy(&checked.stderr);
    assert!(checked.status.success(), "{said}");
    assert_eq!(
        said.matches("cannot be ordered by the source").count(),
        1,
        "{said}"
    );
    let ran = rig.cli(&["run", "--export", rig.export_name()]);
    assert!(
        ran.status.success(),
        "{}",
        String::from_utf8_lossy(&ran.stderr)
    );
}

/// A MySQL enum declared `json` is read per value: `check` refuses its first value that is not JSON as the run does.
#[test]
#[ignore = "live: mysql"]
fn an_enum_declared_json_is_judged_by_the_probe_mysql() {
    require_alive(LiveService::Mysql);
    let Fixture {
        rig,
        column,
        _guard,
        ..
    } = mysql_fx("ENUM('red', 'blue')", &[(1, "'red'")]);
    let rig = rig.export_line(&format!("columns: {{{column}: json}}"));
    let said = check_and_run_refuse_alike_of(&rig, rig.export_name(), VALUE);
    assert!(said.contains("not JSON"), "{said}");
}

/// A MySQL VARBINARY declared `string` whose first row in key order is not UTF-8 is refused by `check` with the code and exit of the run, which judges the same value.
#[test]
#[ignore = "live: mysql"]
fn a_varbinary_declared_string_is_judged_by_the_probe_mysql() {
    require_alive(LiveService::Mysql);
    let Fixture {
        rig,
        column,
        _guard,
        ..
    } = mysql_fx("VARBINARY(16)", &[(2, "0x41"), (1, "0xC0")]);
    let rig = rig.export_line(&format!("columns: {{{column}: string}}"));
    let said = check_and_run_refuse_alike_of(&rig, rig.export_name(), VALUE);
    assert!(said.contains("not valid UTF-8"), "{said}");
}

/// A MySQL `TINYINT(1)` holds a whole byte though it is read as a flag: declared `decimal(2,0)` over a row holding 100 it is refused by type, by `check` and the run alike, before any row is written.
#[test]
#[ignore = "live: mysql"]
fn a_tinyint_flag_under_a_two_digit_decimal_is_refused_by_type_mysql() {
    require_alive(LiveService::Mysql);
    let Fixture {
        rig,
        column,
        _guard,
        ..
    } = mysql_fx("TINYINT(1)", &[(1, "100")]);
    let rig = rig.export_line(&format!("columns: {{{column}: \"decimal(2,0)\"}}"));
    refused_by_type(&rig, "tinyint(1) -> decimal(2,0)");
    assert!(dir_parquet_display(&rig.out_dir(), column).is_empty());
}

/// A PostgreSQL `numeric(10,2)` declared `decimal(12,2)`, a pair the table admits, whose only row is NaN is refused by `check` with the code and exit of the run: `check` reads the first row of every export that declares `columns:`.
#[test]
#[ignore = "live: postgres"]
fn a_numeric_nan_under_a_wider_decimal_is_refused_by_check_as_by_the_run_postgres() {
    require_alive(LiveService::Postgres);
    let Fixture {
        rig,
        column,
        _guard,
        ..
    } = pg_fx("NUMERIC(10,2)", &[(1, "'NaN'")]);
    let rig = rig.export_line(&format!("columns: {{{column}: \"decimal(12,2)\"}}"));
    check_and_run_refuse_alike_of(&rig, rig.export_name(), VALUE);
}

/// A text column whose first value as written is good and whose first value in order is no integer is refused by `check` as by the run, every time.
#[test]
#[ignore = "live: mysql"]
fn the_ordered_probe_gives_one_verdict_for_a_text_under_an_integer_mysql() {
    require_alive(LiveService::Mysql);
    let name = unique_name("opt_prb_my");
    let rig = readback_only(
        Rig::mysql_batch(&name)
            .query(
                "SELECT '7' AS c UNION ALL SELECT 'x' UNION ALL SELECT ' bad' UNION ALL SELECT '1'",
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

/// The run and both `check` spellings refuse `rig` by the table's code, and the refusal names the remedy that keeps the type.
fn refused_by_type(rig: &Rig, what: &str) {
    refused_saying(
        rig,
        what,
        "keep the source's own type (remove the override)",
    );
}

/// The run and both `check` spellings refuse `rig` by the table's code, and the refusal says `remedy`.
fn refused_saying(rig: &Rig, what: &str, remedy: &str) {
    let said = check_and_run_refuse_alike_of(rig, rig.export_name(), WIRE);
    assert!(said.contains(remedy), "{what}: {said}");
}

/// A CDC export refuses the pair on the baseline leg and on a stream-only export alike: the run and both `check` spellings, with the remedy.
fn refused_alike_on_every_leg(
    baseline: CdcScenario,
    stream: CdcScenario,
    declaration: (&str, &str),
    literal: &str,
    delivered: &str,
    qualified: impl Fn(&str) -> String,
) {
    refused_alike_saying(
        baseline,
        stream,
        declaration,
        (literal, delivered),
        "keep the source's own type (remove the override)",
        qualified,
    );
}

/// A CDC export refuses the pair on the baseline leg and on a stream-only export alike, each refusal saying `remedy`.
fn refused_alike_saying(
    baseline: CdcScenario,
    stream: CdcScenario,
    (column, declared): (&str, &str),
    (literal, delivered): (&str, &str),
    remedy: &str,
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
                .amend_export_lines(&["columns:", &format!("  {column}: \"{declared}\"")]);
        }
        let rig =
            crate::check_override_wire_cdc::a_refused_baseline_may_leave_its_schema_and_checkpoint(
                scn.rig,
            );
        refused_saying(&rig, "cdc", remedy);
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

fn declared_as(r: Rig, column: &str, declared: &str) -> Rig {
    readback_only(r)
        .export_line("columns:")
        .export_line(&format!("  {column}: \"{declared}\""))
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
                    declared_as(r.cdc_line("initial: snapshot"), "v", "bool")
                } else {
                    readback_only(r)
                }
            },
        )
    };
    refused_alike_on_every_leg(
        make(true),
        make(false),
        ("v", "bool"),
        "1",
        "1",
        str::to_string,
    );
}

/// An integer under `bool` is refused alike on the baseline leg and the stream of a PostgreSQL export.
#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn an_integer_under_bool_is_refused_alike_on_every_leg_postgres() {
    let make = |snap: bool| {
        CdcScenario::pg_with("opt_cdc_pg", "id BIGINT PRIMARY KEY, v INT", move |r, _| {
            if snap {
                declared_as(r.cdc_line("initial: snapshot"), "v", "bool")
            } else {
                readback_only(r)
            }
        })
    };
    refused_alike_on_every_leg(
        make(true),
        make(false),
        ("v", "bool"),
        "1",
        "1",
        str::to_string,
    );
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
                declared_as(r.cdc_line("initial: snapshot"), "v", "bool")
            } else {
                readback_only(r)
            }
        })
    };
    refused_alike_on_every_leg(make(true), make(false), ("v", "bool"), "1", "1", |t| {
        format!("dbo.{t}")
    });
}

/// A SQL Server decimal declared narrower than its catalog precision is refused alike on the baseline leg and the stream, by `check` and the run, before any row.
#[test]
#[ignore = "live: requires docker compose mssql (CDC)"]
fn a_decimal_declared_narrower_is_refused_alike_on_every_leg_mssql() {
    let _serial = cross_process_serial("mssql_cdc");
    let make = |snap: bool| {
        CdcScenario::mssql_with(
            "opt_cdc_dm",
            "id BIGINT PRIMARY KEY, v DECIMAL(38,10)",
            move |r, t| {
                let r = r.repoint(&format!("dbo.{t}"));
                if snap {
                    declared_as(r.cdc_line("initial: snapshot"), "v", "decimal(18,2)")
                } else {
                    readback_only(r)
                }
            },
        )
    };
    refused_alike_on_every_leg(
        make(true),
        make(false),
        ("v", "decimal(18,2)"),
        "1.5",
        "1.5000000000",
        |t| format!("dbo.{t}"),
    );
}

/// A SQL Server decimal declared `float8`, a type that cannot hold every `decimal(20,0)`, is refused alike on the baseline leg and the stream of a SQL Server export.
#[test]
#[ignore = "live: requires docker compose mssql (CDC)"]
fn a_decimal_declared_float8_is_refused_alike_on_every_leg_mssql() {
    let _serial = cross_process_serial("mssql_cdc");
    let make = |snap: bool| {
        CdcScenario::mssql_with(
            "opt_cdc_df",
            "id BIGINT PRIMARY KEY, v DECIMAL(20,0)",
            move |r, t| {
                let r = r.repoint(&format!("dbo.{t}"));
                if snap {
                    declared_as(r.cdc_line("initial: snapshot"), "v", "float8")
                } else {
                    readback_only(r)
                }
            },
        )
    };
    refused_alike_on_every_leg(make(true), make(false), ("v", "float8"), "1", "1", |t| {
        format!("dbo.{t}")
    });
}

/// A decimal declared `float4`, which narrows it, is refused alike on the baseline leg and the stream of a PostgreSQL export.
#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn a_decimal_declared_float4_is_refused_alike_on_every_leg_postgres() {
    let make = |snap: bool| {
        CdcScenario::pg_with(
            "opt_cdc_pf",
            "id BIGINT PRIMARY KEY, v NUMERIC(10,2)",
            move |r, _| {
                if snap {
                    declared_as(r.cdc_line("initial: snapshot"), "v", "float4")
                } else {
                    readback_only(r)
                }
            },
        )
    };
    refused_alike_saying(
        make(true),
        make(false),
        ("v", "float4"),
        ("1.5", "1.50"),
        "Remove the override, or CAST the column",
        str::to_string,
    );
}

/// A `numeric(20,2)` declared `float8`, which the batch refuses before any row, is refused alike on the baseline leg and the stream of a PostgreSQL export.
#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn a_numeric_declared_float8_is_refused_alike_on_every_leg_postgres() {
    let make = |snap: bool| {
        CdcScenario::pg_with(
            "opt_cdc_pfloat",
            "id BIGINT PRIMARY KEY, v NUMERIC(20,2)",
            move |r, _| {
                if snap {
                    declared_as(r.cdc_line("initial: snapshot"), "v", "float8")
                } else {
                    readback_only(r)
                }
            },
        )
    };
    refused_alike_saying(
        make(true),
        make(false),
        ("v", "float8"),
        ("1.5", "1.50"),
        "Remove the override, or CAST the column",
        str::to_string,
    );
}

/// A PostgreSQL `numeric(10,2)` declared `json` on a stream-only export is read per value as the batch reads it, so a value that is JSON is delivered, and an export with no override delivers the number as before.
#[test]
#[ignore = "live: requires docker compose --profile cdc postgres-cdc"]
fn a_pair_the_batch_reads_per_value_is_delivered_on_the_stream_postgres() {
    for (tag, declared) in [("pv", true), ("pnone", false)] {
        let mut scn = CdcScenario::pg_with(
            &format!("opt_cdc_{tag}"),
            "id BIGINT PRIMARY KEY, v NUMERIC(10,2)",
            |r, _| r,
        );
        scn.rig.run_ok();
        let t = scn.table.clone();
        scn.sql(&format!("INSERT INTO {t} (id, v) VALUES (1, 12.5)"));
        scn.settle();
        if declared {
            scn.rig.amend_export_lines(&["columns:", "  v: \"json\""]);
        }
        let rig = readback_only(scn.rig);
        let checked = rig.cli(&["check"]);
        assert_eq!(checked.status.code(), Some(0), "{tag}: {checked:?}");
        let ran = rig.run();
        assert_eq!(ran.status.code(), Some(0), "{tag}: {ran:?}");
        let got: Vec<_> = dir_parquet_display(&rig.out_dir(), "v")
            .into_iter()
            .flatten()
            .collect();
        assert_eq!(got, ["12.50"], "{tag}");
    }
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
                declared_as(r.cdc_line("initial: snapshot"), "V", "bool")
            } else {
                readback_only(r)
            }
        })
    };
    refused_alike_on_every_leg(
        make(true),
        make(false),
        ("V", "bool"),
        "1",
        "1",
        str::to_string,
    );
}
