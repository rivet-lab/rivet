//! PostgreSQL type edge cases — values that the canonical matrix avoids on
//! purpose because they would force every assertion in `helpers.rs` to
//! re-pin the expected sums. Each edge case here is a self-contained PG
//! table that exercises one boundary, then verifies through DuckDB.
//!
//! Categories covered (ADR-0014 §4 extended):
//!
//!   * Decimal: `numeric(38,0)` (Decimal128 max precision); `numeric(50,10)`
//!     (escalates to Decimal256); `numeric(5,-2)` (negative scale).
//!   * Timestamp: pre-epoch (1700), far-future (9999), non-UTC offset
//!     normalised to UTC at the wire.
//!   * JSON: deep nesting, unicode keys, i64-edge numbers, mixed-type arrays.
//!   * Array: empty, single, `NULL`-inside (PG arrays can hold NULL elements).
//!   * String: empty, all-whitespace, 10 KB single-cell, embedded NUL is
//!     skipped (PG rejects NUL in TEXT).
//!
//! Each block creates a small table with one or two rows. If a block fails
//! the panic message identifies the case immediately — no cross-row
//! interference between unrelated edges.

use std::process::Output;

use arrow::array::{Array, AsArray};
use arrow::datatypes::DataType;

use postgres::Client as PgClient;
use postgres::NoTls;

use crate::common::need::*;
use crate::common::*;

use crate::edge_bodies::*;

/// Creates a PG table from inline DDL and runs a parquet export of it; returns the container-side glob and the raw `Output`, success not asserted.
fn pg_edge_export(
    setup_sql: &str,
    query: &str,
    label: &str,
    overrides_yaml: &str,
) -> (String, Output) {
    let (_host_dir, glob, out) = pg_edge_export_at(setup_sql, query, label, overrides_yaml);
    (glob, out)
}

/// Like `pg_edge_export`, also returning the host directory the parquet files were written to.
fn pg_edge_export_at(
    setup_sql: &str,
    query: &str,
    label: &str,
    overrides_yaml: &str,
) -> (std::path::PathBuf, String, Output) {
    let table = unique_name(label);
    let mut c = PgClient::connect(POSTGRES_URL, NoTls).expect("connect");
    c.batch_execute(&format!("DROP TABLE IF EXISTS {table} CASCADE;"))
        .unwrap();
    c.batch_execute(&setup_sql.replace("{table_name}", &table))
        .unwrap();

    let (host_dir, container_dir) = duckdb_shared_workdir(&format!("{label}_out"));
    let cfg_dir = tempfile::tempdir().unwrap();
    let export_name = format!("{label}_export");
    let yaml = format!(
        r#"
source:
  type: postgres
  url: "{POSTGRES_URL}"
exports:
  - name: {export_name}
    query: "{}"
    mode: full
    format: parquet
    compression: zstd
{overrides_yaml}
    destination:
      type: local
      path: {out_dir}
"#,
        query.replace("{table_name}", &table),
        out_dir = host_dir.display(),
    );
    let cfg_path = write_config(&cfg_dir, &yaml);
    let out = run_rivet_export(&cfg_path, &export_name);

    // Best-effort drop — RAII isn't great here since each block has a different
    // schema and PgCleanup expects a fixed shape with an enum type.
    let _ = c.batch_execute(&format!("DROP TABLE IF EXISTS {table} CASCADE;"));

    (host_dir, format!("{container_dir}/*.parquet"), out)
}

/// Caller helper: assert the export succeeded and return the glob to pass
/// to DuckDB. Every "success path" edge-case test uses this thin wrapper.
fn pg_edge_export_ok(setup_sql: &str, query: &str, label: &str, overrides_yaml: &str) -> String {
    let (glob, out) = pg_edge_export(setup_sql, query, label, overrides_yaml);
    assert!(
        out.status.success(),
        "edge-case export `{label}`: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    glob
}

// ─── Decimal boundaries ────────────────────────────────────────────────────

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_edge_decimal_boundaries_round_trip() {
    let (_postgres, _duckdb) = needs::<(Postgres, DuckDb)>();
    decimal_boundaries_round_trip(
        pg_edge_export_ok,
        "pg_edge_dec",
        "    columns:\n      d38_0: decimal(38,0)\n      d50_10: decimal(50,10)\n",
    );
}

/// A `numeric(5,-2)` column declared `decimal(5,-2)` is refused by the override table, by code, naming the column and the declared type.
#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_edge_decimal_negative_scale_override_is_refused_by_the_override_table() {
    let _pg = needs::<Postgres>();

    let (_glob, out) = pg_edge_export(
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

    let (host_dir, _glob, out) = pg_edge_export_at(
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

// ─── Timestamps: pre-epoch + far future + non-UTC normalisation ────────────

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_edge_timestamp_boundaries_round_trip() {
    let (_postgres, _duckdb) = needs::<(Postgres, DuckDb)>();
    instants_round_trip(
        pg_edge_export_ok,
        "pg_edge_ts",
        ["TIMESTAMPTZ"; 3],
        [
            "1700-01-01 12:00:00+00",
            "9999-12-31 23:59:59.999999+00",
            "2024-06-15 12:00:00+05",
        ],
    );
}

// ─── JSON edge content (deep nesting, unicode keys, i64 edge numbers) ──────

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_edge_json_content_round_trip() {
    let (_postgres, _duckdb) = needs::<(Postgres, DuckDb)>();
    json_content_round_trips(pg_edge_export_ok, "pg_edge_json", "JSONB");
}

// ─── Arrays: empty, single, with NULL element ──────────────────────────────

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_edge_array_edge_shapes_round_trip() {
    let (_postgres, _duckdb) = needs::<(Postgres, DuckDb)>();
    let glob = pg_edge_export_ok(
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
    let (_glob, out) = pg_edge_export(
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

// ─── String edge cases: empty, whitespace, large single cell ───────────────

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_edge_string_extremes_round_trip() {
    let (_postgres, _duckdb) = needs::<(Postgres, DuckDb)>();
    string_extremes_round_trip(pg_edge_export_ok, "pg_edge_str", "TEXT");
}
