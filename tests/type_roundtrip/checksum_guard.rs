//! Permanent regression guard for the value checksum (Form A).
//!
//! Each engine's FULL type matrix — exported through rivet (the checksum is
//! always-on) — must produce zero checksum mismatch. The matrix
//! carries the engine-specific types content_items lacks (unsigned widths, BIT,
//! ENUM/SET/YEAR, datetime2/datetimeoffset, uuid, json, decimals), so a side-A
//! dispatch arm that drifts from `build_array` (a missing sub-case, e.g. the PG
//! enum gap this test caught) surfaces here as a loud mismatch — instead of
//! silently shipping until a user enables the checksum on such a table.

use crate::common::need::*;
use crate::common::{run_rivet_export, unique_name, write_config};
use crate::helpers::{
    MATRIX_COLUMN_OVERRIDES_YAML, MSSQL_MATRIX_COLUMNS, MYSQL_MATRIX_COLUMNS, MssqlCleanup,
    MysqlCleanup, PG_MATRIX_COLUMNS, PgCleanup, setup_mssql_matrix_table, setup_mysql_matrix_table,
    setup_pg_matrix_table,
};

fn assert_mismatch_free(out: std::process::Output, engine: &str) {
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "{engine} type-matrix export failed \
         (a 'checksum mismatch' here = side A drifted from build_array):\n{err}"
    );
    assert!(
        !err.contains("checksum mismatch"),
        "{engine} type-matrix produced a value-checksum mismatch:\n{err}"
    );
}

/// The full type matrix `table` of the engine `kind`, its `columns` exported from `url`, shows no checksum mismatch; `source` holds further lines of the `source:` block.
fn matrix_is_mismatch_free(kind: &str, url: &str, source: &str, columns: &str, table: &str) {
    let out = tempfile::tempdir().unwrap();
    let cfg_dir = tempfile::tempdir().unwrap();
    let yaml = format!(
        r#"
source:
  type: {kind}
  url: "{url}"
{source}exports:
  - name: ck_guard
    query: >-
      SELECT {columns} FROM {table} ORDER BY id
    mode: full
    format: parquet
    compression: zstd
{MATRIX_COLUMN_OVERRIDES_YAML}
    destination:
      type: local
      path: {path}
"#,
        path = out.path().display()
    );
    let cfg = write_config(&cfg_dir, &yaml);
    assert_mismatch_free(run_rivet_export(&cfg, "ck_guard"), kind);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn pg_type_matrix_value_checksum_guard() {
    let pg = needs::<Postgres>();
    let table = unique_name("ck_guard_pg");
    let enum_type = setup_pg_matrix_table(&table);
    let _g = PgCleanup {
        table: table.clone(),
        enum_type,
    };
    matrix_is_mismatch_free("postgres", &pg.url(), "", PG_MATRIX_COLUMNS, &table);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mysql_type_matrix_value_checksum_guard() {
    let mysql = needs::<Mysql>();
    let table = unique_name("ck_guard_my");
    setup_mysql_matrix_table(&table);
    let _g = MysqlCleanup(table.clone());
    matrix_is_mismatch_free("mysql", &mysql.url(), "", MYSQL_MATRIX_COLUMNS, &table);
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn mssql_type_matrix_value_checksum_guard() {
    let mssql = needs::<Mssql>();
    let table = unique_name("ck_guard_ms");
    setup_mssql_matrix_table(&table);
    let _g = MssqlCleanup(table.clone());
    let tls = "  tls:\n    accept_invalid_certs: true\n";
    matrix_is_mismatch_free("mssql", &mssql.url(), tls, MSSQL_MATRIX_COLUMNS, &table);
}
