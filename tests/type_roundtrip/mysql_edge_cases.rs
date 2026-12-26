//! MySQL type edge cases — parity with `pg_edge_cases.rs`. Each block is a
//! self-contained MySQL table that exercises one boundary, verified through
//! DuckDB (and pyarrow for Decimal256).
//!
//! Categories:
//!   * Decimal: `DECIMAL(38,0)` (Decimal128 max), `DECIMAL(50,10)` (Decimal256,
//!     50 significant digits — past the i128 ceiling, exercising the i256
//!     parse) — resolved **without an override** (MySQL carries precision/scale
//!     on the wire, unlike PostgreSQL's catalog-only path; this is the parity
//!     test).
//!   * Datetime: pre-1970 + far-future `DATETIME` (naive), `TIMESTAMP` (UTC).
//!   * JSON: deep nesting, unicode keys, i64-edge numbers, mixed-type arrays.
//!   * String: empty, whitespace, 100 KB single cell.
//!   * MySQL natives: `BIT(8)`, `YEAR` bounds, `SET`, `TINYINT(1)`, all-NULL.

use mysql::prelude::Queryable;

use crate::common::need::{DuckDb, Held, Mysql, needs};
use crate::common::*;

use crate::edge_bodies::*;

/// Create a MySQL table from inline DDL, export it as zstd Parquet into a shared DuckDB workdir, and return the container glob and the raw `Output`.
fn mysql_edge_export(
    mysql: &Held<Mysql>,
    setup_sql: &str,
    query: &str,
    label: &str,
    overrides_yaml: &str,
) -> (String, std::process::Output) {
    let table = unique_name(label);
    let pool = mysql::Pool::new(mysql.url().as_str()).expect("mysql pool");
    let mut conn = pool.get_conn().expect("mysql conn");
    conn.query_drop(format!("DROP TABLE IF EXISTS {table}"))
        .unwrap();
    for stmt in setup_sql.replace("{table_name}", &table).split(';') {
        let s = stmt.trim();
        if !s.is_empty() {
            conn.query_drop(s)
                .unwrap_or_else(|e| panic!("setup `{label}` failed on `{s}`: {e}"));
        }
    }

    let (host_dir, container_dir) = duckdb_shared_workdir(&format!("{label}_out"));
    let cfg_dir = tempfile::tempdir().unwrap();
    let export_name = format!("{label}_export");
    let yaml = format!(
        r#"
source:
  type: mysql
  url: "{mysql_url}"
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
        mysql_url = mysql.url(),
    );
    let cfg_path = write_config(&cfg_dir, &yaml);
    let out = run_rivet_export(&cfg_path, &export_name);
    let _ = conn.query_drop(format!("DROP TABLE IF EXISTS {table}"));
    (format!("{container_dir}/*.parquet"), out)
}

/// The container glob of a `mysql_edge_export` that must succeed.
fn mysql_edge_export_ok(
    mysql: &Held<Mysql>,
    setup_sql: &str,
    query: &str,
    label: &str,
    overrides_yaml: &str,
) -> String {
    let (glob, out) = mysql_edge_export(mysql, setup_sql, query, label, overrides_yaml);
    assert!(
        out.status.success(),
        "edge-case export `{label}`: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    glob
}

// ─── Decimal boundaries — resolved WITHOUT an override (the parity point) ────

#[test]
#[ignore = "live: requires docker compose mysql + duckdb"]
fn mysql_edge_decimal_boundaries_resolve_without_override() {
    let (mysql, _duckdb) = needs::<(Mysql, DuckDb)>();
    decimal_boundaries_round_trip(
        |s, q, l, o| mysql_edge_export_ok(&mysql, s, q, l, o),
        "my_edge_dec",
        "",
    );
}

// ─── Datetime boundaries: pre-1970 + far-future DATETIME, UTC TIMESTAMP ──────

#[test]
#[ignore = "live: requires docker compose mysql + duckdb"]
fn mysql_edge_datetime_boundaries_round_trip() {
    let (mysql, _duckdb) = needs::<(Mysql, DuckDb)>();
    instants_round_trip(
        |s, q, l, o| mysql_edge_export_ok(&mysql, s, q, l, o),
        "my_edge_dt",
        ["DATETIME(6)", "DATETIME(6)", "TIMESTAMP(6)"],
        [
            "1700-01-01 12:00:00.000000",
            "9999-12-31 23:59:59.999999",
            "2024-06-15 07:00:00.000000",
        ],
    );
}

// ─── JSON edge content ──────────────────────────────────────────────────────

#[test]
#[ignore = "live: requires docker compose mysql + duckdb"]
fn mysql_edge_json_content_round_trip() {
    let (mysql, _duckdb) = needs::<(Mysql, DuckDb)>();
    json_content_round_trips(
        |s, q, l, o| mysql_edge_export_ok(&mysql, s, q, l, o),
        "my_edge_json",
        "JSON",
    );
}

// ─── String extremes ────────────────────────────────────────────────────────

#[test]
#[ignore = "live: requires docker compose mysql + duckdb"]
fn mysql_edge_string_extremes_round_trip() {
    let (mysql, _duckdb) = needs::<(Mysql, DuckDb)>();
    string_extremes_round_trip(
        |s, q, l, o| mysql_edge_export_ok(&mysql, s, q, l, o),
        "my_edge_str",
        "LONGTEXT",
    );
}

// ─── MySQL-native types: BIT, YEAR bounds, SET, TINYINT(1), all-NULL ────────

#[test]
#[ignore = "live: requires docker compose mysql + duckdb"]
fn mysql_edge_native_types_round_trip() {
    let (mysql, _duckdb) = needs::<(Mysql, DuckDb)>();
    let glob = mysql_edge_export_ok(
        &mysql,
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
