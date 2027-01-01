//! Type matrix to Parquet: the documented schema and values of each engine (live).

use crate::common::need::{Mysql, Postgres, needs};
use crate::common::*;

use crate::helpers::{
    MysqlCleanup, PgCleanup, assert_mysql_doc_parquet_schema, assert_mysql_doc_parquet_values,
    assert_pg_doc_parquet_schema, assert_pg_doc_parquet_values, read_parquet_batches,
    run_mysql_matrix_export, run_pg_matrix_export, setup_mysql_matrix_table, setup_pg_matrix_table,
};

#[test]
#[ignore = "live: requires docker compose stand"]
fn postgres_type_matrix_parquet_roundtrip() {
    let _pg = needs::<Postgres>();

    let table_name = unique_name("type_rt_pg");
    let enum_type = setup_pg_matrix_table(&table_name);
    let _guard = PgCleanup {
        table: table_name.clone(),
        enum_type,
    };

    let out_dir = tempfile::tempdir().unwrap();
    run_pg_matrix_export(&table_name, "parquet", out_dir.path());

    let files = files_with_extension(out_dir.path(), "parquet");
    assert_eq!(files.len(), 1, "single parquet part");
    let (schema, batches) = read_parquet_batches(&files[0]);
    assert_pg_doc_parquet_schema(&schema);
    assert_pg_doc_parquet_values(&batches);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn mysql_type_matrix_parquet_roundtrip() {
    let _mysql = needs::<Mysql>();

    let table_name = unique_name("type_rt_my");
    setup_mysql_matrix_table(&table_name);
    let _guard = MysqlCleanup(table_name.clone());

    let out_dir = tempfile::tempdir().unwrap();
    run_mysql_matrix_export(&table_name, "parquet", out_dir.path());

    let files = files_with_extension(out_dir.path(), "parquet");
    assert_eq!(files.len(), 1);
    let (schema, batches) = read_parquet_batches(&files[0]);
    assert_mysql_doc_parquet_schema(&schema);
    assert_mysql_doc_parquet_values(&batches);
}
