//! The edge-value cells every engine shares: one body per boundary, taking the engine's own export and type names as values.

use crate::common::*;

/// The 38-digit value `Decimal128` just holds.
const D38_MAX: &str = "99999999999999999999999999999999999999";
/// A 50-digit value only `Decimal256` holds.
const D50: &str = "1234567890123456789012345678901234567890.0123456789";
/// The instants each boundary column must read back as, in UTC.
const INSTANTS: [&str; 3] = [
    "1700-01-01 12:00:00.000000",
    "9999-12-31 23:59:59.999999",
    "2024-06-15 07:00:00.000000",
];

/// The cells of the one row `select` returns over the exported files `glob`.
fn one_row(glob: &str, select: &str) -> Vec<String> {
    let said = duckdb_run_sql_json(&format!(
        "SELECT {select} FROM read_parquet('{glob}') WHERE id = 1"
    ));
    said["rows"][0]
        .as_array()
        .unwrap_or_else(|| panic!("no row with id 1: {said}"))
        .iter()
        .map(|v| v.as_str().unwrap_or_else(|| panic!("{v}")).to_string())
        .collect()
}

/// `DECIMAL(38,0)` stays `Decimal128` and `DECIMAL(50,10)` escalates to `Decimal256`, both exact; `export(setup, query, label, overrides)` returns the glob. DuckDB reads precision over 38 as DOUBLE, so pyarrow reads that value.
pub fn decimal_boundaries_round_trip(
    export: impl Fn(&str, &str, &str, &str) -> String,
    label: &str,
    overrides: &str,
) {
    let glob = export(
        &format!(
            "CREATE TABLE {{table_name}} (id INT PRIMARY KEY, d38_0 DECIMAL(38, 0), d50_10 DECIMAL(50, 10));
             INSERT INTO {{table_name}} VALUES (1, {D38_MAX}, {D50})"
        ),
        "SELECT id, d38_0, d50_10 FROM {table_name} ORDER BY id",
        label,
        overrides,
    );
    let described = duckdb_run_sql_json(&format!("DESCRIBE SELECT * FROM read_parquet('{glob}')"));
    let actual = duckdb_parse_describe(&described);
    assert_eq!(actual["d38_0"], "DECIMAL(38,0)", "Decimal128 boundary");
    assert_eq!(
        actual["d50_10"], "DOUBLE",
        "DuckDB reads precision 50 as DOUBLE; a DECIMAL here means it grew Decimal256 support"
    );
    assert_eq!(one_row(&glob, "d38_0::VARCHAR"), [D38_MAX]);
    let stdout = duckdb_run_python(&format!(
        r#"
import pyarrow.parquet as pq, glob
paths = sorted(glob.glob('{glob}'))
t = pq.read_table(paths[0])
print(str(t.column('d50_10').to_pylist()[0]))
"#,
    ));
    assert_eq!(
        stdout.trim(),
        D50,
        "the Decimal256 value must round-trip exactly through pyarrow"
    );
}

/// A pre-epoch, a far-future and an ordinary instant written as `values` into columns of `types` read back as [`INSTANTS`].
pub fn instants_round_trip(
    export: impl Fn(&str, &str, &str, &str) -> String,
    label: &str,
    types: [&str; 3],
    values: [&str; 3],
) {
    let glob = export(
        &format!(
            "CREATE TABLE {{table_name}} (id INT PRIMARY KEY, t_pre {}, t_far {}, t_utc {});
             INSERT INTO {{table_name}} VALUES (1, '{}', '{}', '{}')",
            types[0], types[1], types[2], values[0], values[1], values[2]
        ),
        "SELECT id, t_pre, t_far, t_utc FROM {table_name} ORDER BY id",
        label,
        "",
    );
    let read: Vec<String> = ["t_pre", "t_far", "t_utc"]
        .iter()
        .zip(types)
        .map(|(column, ty)| {
            let zone = if ty.starts_with("DATETIME") {
                ""
            } else {
                " AT TIME ZONE 'UTC'"
            };
            format!("strftime({column}{zone}, '%Y-%m-%d %H:%M:%S.%f')")
        })
        .collect();
    assert_eq!(
        one_row(&glob, &read.join(", ")),
        INSTANTS,
        "pre-epoch, far-future and offset-normalised instants"
    );
}

/// Deep nesting, a unicode key, the `i64` maximum and a mixed-type array survive in a column of type `json`.
pub fn json_content_round_trips(
    export: impl Fn(&str, &str, &str, &str) -> String,
    label: &str,
    json: &str,
) {
    let glob = export(
        &format!(
            "CREATE TABLE {{table_name}} (id INT PRIMARY KEY, j_deep {json}, j_unicode {json}, j_bignum {json}, j_mixed {json});
             INSERT INTO {{table_name}} VALUES (1, {})",
            r#"'{"a":{"b":{"c":{"d":{"e":"deep"}}}}}', '{"日本":"value","emoji":"🚀"}',
               '{"n":9223372036854775807}', '[1,2,"three",true,null,{"k":"v"}]'"#
        ),
        "SELECT id, j_deep, j_unicode, j_bignum, j_mixed FROM {table_name} ORDER BY id",
        label,
        "",
    );
    let read = one_row(
        &glob,
        r#"json_extract_string(j_deep::JSON, '$.a.b.c.d.e'),
           json_extract_string(j_unicode::JSON, '$."日本"'),
           json_extract_string(j_bignum::JSON, '$.n'),
           json_array_length(j_mixed::JSON)"#,
    );
    assert_eq!(read, ["deep", "value", "9223372036854775807", "6"]);
}

/// An empty string, 8 characters of whitespace and a 100,000-character value of type `huge` keep their lengths.
pub fn string_extremes_round_trip(
    export: impl Fn(&str, &str, &str, &str) -> String,
    label: &str,
    huge: &str,
) {
    let glob = export(
        &format!(
            "CREATE TABLE {{table_name}} (id INT PRIMARY KEY, s_empty TEXT, s_ws TEXT, s_huge {huge});
             INSERT INTO {{table_name}} VALUES (1, '', '   \t\n   ', REPEAT('X', 100000))"
        ),
        "SELECT id, s_empty, s_ws, s_huge FROM {table_name} ORDER BY id",
        label,
        "",
    );
    let read = one_row(
        &glob,
        "length(s_empty), length(s_ws), length(s_huge), substr(s_huge, 1, 1)",
    );
    assert_eq!(read, ["0", "8", "100000", "X"]);
}
