//! Type edge cases of one engine at a time: values the canonical matrix avoids because every sum in `helpers.rs` would move with them.
//!
//! Each case makes a small table of its own, exports it and reads the parts with DuckDB (pyarrow for Decimal256). The
//! boundaries every engine shares are bodies in `edge_bodies.rs`:
//!
//!   * Decimal: 38 digits (Decimal128 max) and `(50,10)` (Decimal256). MySQL carries precision on the wire and needs no
//!     override; PostgreSQL gets one, since a query column carries none.
//!   * Instants: 1700, 9999 and a zone other than UTC.
//!   * JSON: deep nesting, unicode keys, i64-edge numbers, arrays of mixed types.
//!   * Strings: empty, whitespace, one 100 KB cell.
//!
//! The rest is what one engine alone has: PostgreSQL's negative scale and arrays, MySQL's `BIT`, `YEAR`, `SET` and `TINYINT(1)`.

use std::path::PathBuf;
use std::process::Output;

use arrow::array::{Array, AsArray};
use arrow::datatypes::DataType;

use crate::common::need::*;
use crate::common::*;

use crate::edge_bodies::*;

/// Make a table of `e` from the inline DDL `setup`, export `query` of it as zstd Parquet and drop it: the host folder, the DuckDB glob of the parts and the raw `Output`.
fn edge_export(
    e: SqlEngine,
    setup: &str,
    query: &str,
    label: &str,
    overrides_yaml: &str,
) -> (PathBuf, String, Output) {
    let table = unique_name(label);
    for statement in setup.replace("{table_name}", &table).split(';') {
        if !statement.trim().is_empty() {
            e.exec(statement.trim());
        }
    }
    let (host_dir, container_dir) = duckdb_shared_workdir(&format!("{label}_out"));
    let cfg_dir = tempfile::tempdir().unwrap();
    let export_name = format!("{label}_export");
    let yaml = format!(
        r#"
source:
  type: {source}
  url: "{url}"
exports:
  - name: {export_name}
    query: "{query}"
    mode: full
    format: parquet
    compression: zstd
{overrides_yaml}
    destination:
      type: local
      path: {out_dir}
"#,
        source = e.source_type().label(),
        url = e.url(),
        query = query.replace("{table_name}", &table),
        out_dir = host_dir.display(),
    );
    let cfg_path = write_config(&cfg_dir, &yaml);
    let out = run_rivet_export(&cfg_path, &export_name);
    e.drop_table(&table);
    (host_dir, format!("{container_dir}/*.parquet"), out)
}

/// The DuckDB glob of an [`edge_export`] that must succeed.
fn edge_export_ok(
    e: SqlEngine,
    setup: &str,
    query: &str,
    label: &str,
    overrides_yaml: &str,
) -> String {
    let (_host_dir, glob, out) = edge_export(e, setup, query, label, overrides_yaml);
    assert!(
        out.status.success(),
        "edge-case export `{label}`: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    glob
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_edge_decimal_boundaries_round_trip() {
    let (_postgres, _duckdb) = needs::<(Postgres, DuckDb)>();
    decimal_boundaries_round_trip(
        |s, q, l, o| edge_export_ok(SqlEngine::Pg, s, q, l, o),
        "pg_edge_dec",
        "    columns:\n      d38_0: decimal(38,0)\n      d50_10: decimal(50,10)\n",
    );
}

/// A `numeric(5,-2)` column declared `decimal(5,-2)` is refused by the override table, by code, naming the column and the declared type.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_edge_decimal_negative_scale_override_is_refused_by_the_override_table() {
    let _pg = needs::<Postgres>();

    let (_dir, _glob, out) = edge_export(
        SqlEngine::Pg,
        "CREATE TABLE {table_name} (id INT, d NUMERIC(5, -2));
         INSERT INTO {table_name} VALUES (1, 12345);",
        "SELECT id, d FROM {table_name} ORDER BY id",
        "pg_edge_negsc",
        "    columns:\n      d: decimal(5,-2)\n",
    );

    assert_refused(
        &out,
        Refused::by_code("RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH", 1),
    );
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("column `d`") && err.contains("decimal(5,-2)"),
        "the refusal must name the column and the declared type:\n{err}"
    );
}

/// A `numeric(5,-2)` column with no override is delivered as the server's text, its value rounded to the hundreds exactly as the server prints it.
#[test]
#[ignore = "live: requires docker compose postgres + duckdb"]
fn pg_edge_decimal_negative_scale_without_override_is_delivered_as_the_servers_text() {
    let _pg = needs::<Postgres>();

    let (host_dir, _glob, out) = edge_export(
        SqlEngine::Pg,
        "CREATE TABLE {table_name} (id INT, d NUMERIC(5, -2));
         INSERT INTO {table_name} VALUES (1, 12345), (2, -99999), (3, NULL);",
        "SELECT id, d FROM {table_name} ORDER BY id",
        "pg_edge_negsc_bare",
        "",
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let mut cells: Vec<Option<String>> = Vec::new();
    for entry in std::fs::read_dir(&host_dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|e| e != "parquet") {
            continue;
        }
        let (schema, batches) = crate::helpers::read_parquet_batches(&path);
        assert_eq!(
            schema.field_with_name("d").unwrap().data_type(),
            &DataType::Utf8
        );
        for b in &batches {
            let d = b.column_by_name("d").unwrap().as_string::<i32>();
            cells.extend((0..d.len()).map(|i| (!d.is_null(i)).then(|| d.value(i).to_string())));
        }
    }
    assert_eq!(
        cells,
        [Some("12300".to_string()), Some("-100000".to_string()), None]
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_edge_timestamp_boundaries_round_trip() {
    let (_postgres, _duckdb) = needs::<(Postgres, DuckDb)>();
    instants_round_trip(
        |s, q, l, o| edge_export_ok(SqlEngine::Pg, s, q, l, o),
        "pg_edge_ts",
        ["TIMESTAMPTZ"; 3],
        [
            "1700-01-01 12:00:00+00",
            "9999-12-31 23:59:59.999999+00",
            "2024-06-15 12:00:00+05",
        ],
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_edge_json_content_round_trip() {
    let (_postgres, _duckdb) = needs::<(Postgres, DuckDb)>();
    json_content_round_trips(
        |s, q, l, o| edge_export_ok(SqlEngine::Pg, s, q, l, o),
        "pg_edge_json",
        "JSONB",
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_edge_array_edge_shapes_round_trip() {
    let (_postgres, _duckdb) = needs::<(Postgres, DuckDb)>();
    let glob = edge_export_ok(
        SqlEngine::Pg,
        "CREATE TABLE {table_name} (
            id INT PRIMARY KEY,
            a_empty INT[],
            a_single INT[],
            a_with_null INT[]
         );
         INSERT INTO {table_name} VALUES
            (1, ARRAY[]::int[],
                ARRAY[42]::int[],
                ARRAY[1, NULL, 3]::int[])",
        "SELECT id, a_empty, a_single, a_with_null FROM {table_name} ORDER BY id",
        "pg_edge_arr",
        "",
    );
    let r = duckdb_run_sql_json(&format!(
        "SELECT len(a_empty) AS n_empty,
                len(a_single) AS n_single,
                len(a_with_null) AS n_wn,
                CASE WHEN list_contains(a_with_null, NULL) THEN 1 ELSE 0 END AS has_null
         FROM read_parquet('{glob}') WHERE id = 1"
    ));
    let row = r["rows"][0].as_array().unwrap();
    assert_eq!(row[0].as_str().unwrap(), "0", "empty array preserved");
    assert_eq!(row[1].as_str().unwrap(), "1");
    assert_eq!(
        row[2].as_str().unwrap(),
        "3",
        "ARRAY[1,NULL,3] retains length 3"
    );
    // DuckDB's list_contains may not match NULL; a more portable check is
    // counting non-null elements: should be 2 (1 and 3).
    let r2 = duckdb_run_sql_json(&format!(
        "SELECT len(list_filter(a_with_null, x -> x IS NOT NULL)) AS non_nulls
         FROM read_parquet('{glob}') WHERE id = 1"
    ));
    assert_eq!(
        r2["rows"][0][0].as_str().unwrap(),
        "2",
        "ARRAY[1,NULL,3] keeps 2 non-NULL elements"
    );
}

// A MULTI-dimensional array in an `int[]` column has no flat Arrow List mapping
// (the OID doesn't encode dimensionality, so a 2-D value routes to the 1-D list
// builder). The old `.ok().flatten()` swallowed the postgres decode Err and wrote
// a silent whole-cell NULL — silent data loss the value-checksum can't catch. It
// must now FAIL LOUD, naming the column and the declared-text remedy.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_edge_multidim_array_fails_loud_not_silent_null() {
    let _postgres = needs::<Postgres>();
    let (_dir, _glob, out) = edge_export(
        SqlEngine::Pg,
        "CREATE TABLE {table_name} (id INT PRIMARY KEY, grid INT[]);
         INSERT INTO {table_name} VALUES (1, ARRAY[ARRAY[1,2],ARRAY[3,4]])",
        "SELECT id, grid FROM {table_name}",
        "pg_edge_md_arr",
        "",
    );
    assert!(
        !out.status.success(),
        "a 2-D array export must FAIL, not silently NULL the cell"
    );
    let err = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(
        err.to_lowercase().contains("multi-dimensional") && err.contains("grid"),
        "the failure must name the column + the multi-dim cause; got:\n{err}"
    );
    assert!(
        says_text_remedy(&err, "grid"),
        "the failure must name the declared-text remedy; got:\n{err}"
    );
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_edge_string_extremes_round_trip() {
    let (_postgres, _duckdb) = needs::<(Postgres, DuckDb)>();
    string_extremes_round_trip(
        |s, q, l, o| edge_export_ok(SqlEngine::Pg, s, q, l, o),
        "pg_edge_str",
        "TEXT",
    );
}

#[test]
#[ignore = "live: requires docker compose mysql + duckdb"]
fn mysql_edge_decimal_boundaries_resolve_without_override() {
    let (_mysql, _duckdb) = needs::<(Mysql, DuckDb)>();
    decimal_boundaries_round_trip(
        |s, q, l, o| edge_export_ok(SqlEngine::Mysql, s, q, l, o),
        "my_edge_dec",
        "",
    );
}

#[test]
#[ignore = "live: requires docker compose mysql + duckdb"]
fn mysql_edge_datetime_boundaries_round_trip() {
    let (_mysql, _duckdb) = needs::<(Mysql, DuckDb)>();
    instants_round_trip(
        |s, q, l, o| edge_export_ok(SqlEngine::Mysql, s, q, l, o),
        "my_edge_dt",
        ["DATETIME(6)", "DATETIME(6)", "TIMESTAMP(6)"],
        [
            "1700-01-01 12:00:00.000000",
            "9999-12-31 23:59:59.999999",
            "2024-06-15 07:00:00.000000",
        ],
    );
}

#[test]
#[ignore = "live: requires docker compose mysql + duckdb"]
fn mysql_edge_json_content_round_trip() {
    let (_mysql, _duckdb) = needs::<(Mysql, DuckDb)>();
    json_content_round_trips(
        |s, q, l, o| edge_export_ok(SqlEngine::Mysql, s, q, l, o),
        "my_edge_json",
        "JSON",
    );
}

#[test]
#[ignore = "live: requires docker compose mysql + duckdb"]
fn mysql_edge_string_extremes_round_trip() {
    let (_mysql, _duckdb) = needs::<(Mysql, DuckDb)>();
    string_extremes_round_trip(
        |s, q, l, o| edge_export_ok(SqlEngine::Mysql, s, q, l, o),
        "my_edge_str",
        "LONGTEXT",
    );
}

#[test]
#[ignore = "live: requires docker compose mysql + duckdb"]
fn mysql_edge_native_types_round_trip() {
    let (_mysql, _duckdb) = needs::<(Mysql, DuckDb)>();
    let glob = edge_export_ok(
        SqlEngine::Mysql,
        "CREATE TABLE {table_name} (
            id INT PRIMARY KEY,
            c_bit8 BIT(8),
            year_min YEAR, year_max YEAR,
            set_col SET('x','y','z'),
            c_bool TINYINT(1),
            note_null VARCHAR(50)
         );
         INSERT INTO {table_name} VALUES
            (1, b'11111111', 1901, 2155, 'x,z', 1, NULL)",
        "SELECT id, c_bit8, year_min, year_max, set_col, c_bool, note_null FROM {table_name} ORDER BY id",
        "my_edge_native",
        "",
    );
    let r = duckdb_run_sql_json(&format!(
        "SELECT c_bit8::VARCHAR, year_min::VARCHAR, year_max::VARCHAR,
                set_col, c_bool::VARCHAR, CASE WHEN note_null IS NULL THEN 1 ELSE 0 END
         FROM read_parquet('{glob}') WHERE id = 1"
    ));
    let row = r["rows"][0].as_array().unwrap();
    assert_eq!(row[0].as_str().unwrap(), "255", "BIT(8) all-ones = 255");
    assert_eq!(row[1].as_str().unwrap(), "1901", "YEAR min");
    assert_eq!(row[2].as_str().unwrap(), "2155", "YEAR max");
    assert_eq!(
        row[3].as_str().unwrap(),
        "x,z",
        "SET preserves multi-value text"
    );
    assert_eq!(row[4].as_str().unwrap(), "true", "TINYINT(1) = bool true");
    assert_eq!(row[5].as_str().unwrap(), "1", "all-NULL column stays NULL");
}
