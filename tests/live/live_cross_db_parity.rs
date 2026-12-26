//! One seed exported from every SQL engine: the rows and the decimal types that reach Parquet do not depend on the engine.

use std::path::Path;

use crate::common::*;
use arrow::array::types::Decimal128Type;
use arrow::array::{Array, AsArray};
use arrow::datatypes::DataType;
use arrow::util::display::array_value_to_string;
use rivet::config::SourceType;

/// `(id, name, amount)` of every row under `dir` in canonical text, by id, a row delivered twice twice; the column names match in either case.
fn id_name_amount(dir: &Path) -> Vec<(i64, String, String)> {
    let mut rows = Vec::new();
    for b in read_all_parts(dir) {
        let schema = b.schema();
        let text = |name: &str, row: usize| {
            let at = schema
                .fields()
                .iter()
                .position(|f| f.name().eq_ignore_ascii_case(name))
                .unwrap_or_else(|| panic!("no `{name}` column in {:?}", schema.fields()));
            array_value_to_string(b.column(at), row).expect("a printable cell")
        };
        for i in 0..b.num_rows() {
            let id = canon_num(&text("id", i)).parse().expect("an integer id");
            rows.push((id, text("name", i), canon_num(&text("amount", i))));
        }
    }
    rows.sort();
    rows
}

/// Forty rows, the same on every engine, reach Parquet row for row in full and in range-chunked mode, so any two engines deliver equal exports; an empty table writes no file.
fn one_seed_exports_alike(e: SqlEngine) {
    e.alive();
    const ROWS: i64 = 40;
    let columns = format!(
        "id {} PRIMARY KEY, name VARCHAR(20) NOT NULL, amount {} NOT NULL",
        e.int64(),
        e.decimal(12, 2)
    );
    let (table, _guard) = e.create("parity", &columns);
    let amount = |i: i64| format!("{}.{}", i * 3 / 2, if i % 2 == 0 { "00" } else { "50" });
    e.insert_rows(&table, "id, name, amount", 0..=ROWS - 1, |i| {
        format!("({i}, 'row_{i}', {})", amount(i))
    });
    let seed: Vec<_> = (0..ROWS)
        .map(|i| (i, format!("row_{i}"), canon_num(&amount(i))))
        .collect();
    for (mode, lines, parts) in [
        ("full", &[][..], 1),
        ("chunked", &["chunk_column: id", "chunk_size: 7"][..], 6),
    ] {
        let query = format!("SELECT id, name, amount FROM {table}");
        let held = if e.folds_upper() { "AMOUNT" } else { "amount" };
        let declared = format!("columns: {{ {held}: \"decimal(12,2)\" }}");
        let rig = e
            .staged(e.rig(&table).query(&query), mode, lines)
            .export_line(&declared);
        rig.run_ok();
        assert_eq!(
            id_name_amount(&rig.out_dir()),
            seed,
            "{mode}: the rows of the seed"
        );
        assert_eq!(
            files_with_extension(&rig.out_dir(), "parquet").len(),
            parts,
            "{mode}: parts"
        );
    }
    let (empty, _guard) = e.create("parity_empty", &columns);
    let rig = e.rig(&empty).mode("full");
    rig.run_ok();
    assert!(
        files_with_extension(&rig.out_dir(), "parquet").is_empty(),
        "an empty table writes no part"
    );
}

/// The scaled values of Decimal128 column `col` over `batches`, in row order; the column must be `Decimal128(p, s)`.
fn decimal_values(
    batches: &[arrow::record_batch::RecordBatch],
    col: &str,
    p: u8,
    s: i8,
) -> Vec<i128> {
    let mut out = Vec::new();
    for b in batches {
        let arr = b
            .column_by_name(col)
            .unwrap_or_else(|| panic!("missing column {col}"));
        assert_eq!(
            arr.data_type(),
            &DataType::Decimal128(p, s),
            "{col} must reach Parquet as Decimal128({p}, {s}), the type its catalog declares, never a float or text"
        );
        let prim = arr.as_primitive::<Decimal128Type>();
        out.extend((0..prim.len()).map(|i| prim.value(i)));
    }
    out
}

/// A `decimal(18,2)` and a `decimal(18,6)` column reach Parquet as `Decimal128` at the precision and scale the engine's catalog declares, with no override, and the values sum exactly.
fn a_decimal_column_keeps_its_catalog_precision_and_scale(e: SqlEngine) {
    e.alive();
    let (id, amount, fee) = (e.col("id"), e.col("amount"), e.col("fee"));
    let (table, _guard) = e.create(
        "golden_dec",
        &format!(
            "{id} {} PRIMARY KEY, {amount} {}, {fee} {}",
            e.int64(),
            e.decimal(18, 2),
            e.decimal(18, 6)
        ),
    );
    for row in [
        "1, 0.10, 0.000001",
        "2, 0.20, 0.000002",
        "3, 999999999999.99, 10.123456",
        "4, -100.05, -0.123456",
    ] {
        e.exec(&format!(
            "INSERT INTO {table} ({id}, {amount}, {fee}) VALUES ({row})"
        ));
    }
    let rig = e.rig("golden_dec").query(&format!(
        "SELECT {id}, {amount}, {fee} FROM {table} ORDER BY {id}"
    ));
    rig.run_ok();
    let batches = read_all_parts(&rig.out_dir());
    let amounts = decimal_values(&batches, "amount", 18, 2);
    let fees = decimal_values(&batches, "fee", 18, 6);
    assert_eq!(
        amounts,
        vec![10, 20, 99_999_999_999_999, -10_005],
        "amount x 10^2, row by row"
    );
    assert_eq!(
        fees,
        vec![1, 2, 10_123_456, -123_456],
        "fee x 10^6, row by row"
    );
    assert_eq!(
        amounts.iter().sum::<i128>(),
        99_999_999_990_024,
        "SUM(amount) x 10^2 must equal the source's 999999999900.24 (decoding stays exact)"
    );
    assert_eq!(
        fees.iter().sum::<i128>(),
        10_000_003,
        "SUM(fee) x 10^6 must equal the source's 10.000003"
    );
}

#[test]
#[ignore = "live: requires docker compose postgres"]
fn a_decimal_column_keeps_its_catalog_precision_and_scale_postgres() {
    a_decimal_column_keeps_its_catalog_precision_and_scale(SqlEngine::Pg);
}

#[test]
#[ignore = "live: requires docker compose mysql"]
fn a_decimal_column_keeps_its_catalog_precision_and_scale_mysql() {
    a_decimal_column_keeps_its_catalog_precision_and_scale(SqlEngine::Mysql);
}

#[test]
#[ignore = "live: requires docker compose mssql"]
fn a_decimal_column_keeps_its_catalog_precision_and_scale_mssql() {
    a_decimal_column_keeps_its_catalog_precision_and_scale(SqlEngine::Mssql);
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose oracle"]
fn a_decimal_column_keeps_its_catalog_precision_and_scale_oracle() {
    a_decimal_column_keeps_its_catalog_precision_and_scale(SqlEngine::Oracle);
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn one_seed_exports_alike_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    one_seed_exports_alike(sql(SourceType::Postgres))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn one_seed_exports_alike_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    one_seed_exports_alike(sql(SourceType::Mysql))
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn one_seed_exports_alike_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    one_seed_exports_alike(sql(SourceType::Mssql))
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn one_seed_exports_alike_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    one_seed_exports_alike(sql(SourceType::Oracle))
}

// @generated end
