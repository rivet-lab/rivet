//! The PostgreSQL type matrix as an Iceberg table, read back by the rig oracle's DuckDB.

use crate::common::need::{Postgres, needs};
use crate::common::*;

use rivet::types::target::ExportTarget;

use crate::helpers::{PgCleanup, load_pg_matrix_as_iceberg, setup_pg_matrix_table};
use crate::kind_load::assert_every_kind_is_read_as_reported;

#[test]
#[ignore = "live: requires docker compose stand"]
fn iceberg_validates_postgres_type_matrix_parquet() {
    let _pg = needs::<Postgres>();

    let table_name = unique_name("ice_pg");
    let enum_type = setup_pg_matrix_table(&table_name);
    let _guard = PgCleanup {
        table: table_name.clone(),
        enum_type,
    };
    let dir = tempfile::tempdir().unwrap();
    load_pg_matrix_as_iceberg(&table_name, dir.path());

    let (types, apart) = Warehouse::table_types(dir.path());
    assert_every_kind_is_read_as_reported(&table_name, ExportTarget::Iceberg, &types);
    assert_eq!(
        apart, 0,
        "the table holds the rows of its files, value for value"
    );
}
