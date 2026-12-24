//! One common kind at a time on every engine: each column of the golden type table read as the kind is exported, its type read from the file and its values compared with the source by the rig's oracle.

use crate::common::need::DuckDb;
use crate::common::*;
use rivet::config::SourceType;
use rivet::types::kind::CommonKind;

/// The seeded table with a column of every native type an engine has.
const TYPE_TABLE: &str = "rivet_type_matrix";

/// How a kind is delivered: the `rivet_type` and the start of the `arrow_type` a type report prints, and the start of the column's type in the file, an extension by its name.
struct Delivered(&'static str, &'static str, &'static str);

/// The delivery of `kind`, the same on every engine.
const fn delivery_of(kind: CommonKind) -> Delivered {
    match kind {
        CommonKind::Bool => Delivered("bool", "Boolean", "Boolean"),
        CommonKind::I16 => Delivered("int2", "Int16", "Int16"),
        CommonKind::I32 => Delivered("int4", "Int32", "Int32"),
        CommonKind::I64 => Delivered("int8", "Int64", "Int64"),
        CommonKind::F32 => Delivered("float4", "Float32", "Float32"),
        CommonKind::F64 => Delivered("float8", "Float64", "Float64"),
        CommonKind::Dec => Delivered("decimal", "Decimal", "Decimal"),
        CommonKind::Date => Delivered("date", "Date32", "Date32"),
        CommonKind::Naive => {
            Delivered("timestamp", "Timestamp(Microsecond, None)", "Timestamp(µs)")
        }
        CommonKind::Utc => Delivered(
            "timestamp_tz",
            "Timestamp(Microsecond, Some(\"UTC\"))",
            "Timestamp(µs, \"UTC\")",
        ),
        CommonKind::Text => Delivered("text", "Utf8", "Utf8"),
        CommonKind::Binary => Delivered("binary", "Binary", "Binary"),
        CommonKind::Json => Delivered("json", "Utf8", "arrow.json"),
        CommonKind::Time => Delivered("time", "Time64(Microsecond)", "Time64(µs)"),
        CommonKind::Uuid => Delivered("uuid", "FixedSizeBinary(16)", "arrow.uuid"),
        CommonKind::Interval => Delivered("interval", "Utf8", "Utf8"),
    }
}

/// The columns of `table` that `rivet check` says are read as `kind`, each with the start of the type its file must hold; the key is left out.
fn columns_of(table: &Rig, kind: CommonKind) -> Vec<(String, &'static str)> {
    let Delivered(rivet_type, arrow_type, in_file) = delivery_of(kind);
    let out = table.cli(&["check", "--type-report", "--json"]);
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "rivet check --type-report:\n{said}");
    let report: serde_json::Value = serde_json::from_slice(&out.stdout).expect("a JSON report");
    let rows = report["columns"].as_array().expect("`columns`");
    let text = |row: &serde_json::Value, key: &str| row[key].as_str().expect(key).to_string();
    rows.iter()
        .filter(|row| !text(row, "column").eq_ignore_ascii_case("id"))
        .filter_map(|row| {
            let reported = text(row, "rivet_type");
            let named = reported.split('(').next() == Some(rivet_type);
            if named && text(row, "arrow_type").starts_with(arrow_type) {
                return Some((text(row, "column"), in_file));
            }
            let past_a_day = kind == CommonKind::Time && text(row, "source_type") == "time";
            past_a_day.then(|| (text(row, "column"), "Utf8"))
        })
        .collect()
}

/// Every column read as `common` lands with the kind's own type, one of them holds a value, and all equal the source by the rig's oracle.
fn every_column_of_a_kind_is_delivered_as_the_kind(kind: SourceType, common: CommonKind) {
    let e = sql(kind);
    let _duckdb = e.alive_with::<DuckDb>();
    let columns = columns_of(&e.rig(TYPE_TABLE).mode("full"), common);
    assert!(
        !columns.is_empty(),
        "fixture: no column of {TYPE_TABLE} is read as {common:?}"
    );
    let names: Vec<&str> = columns.iter().map(|(name, _)| name.as_str()).collect();
    let select = format!("SELECT id, {} FROM {TYPE_TABLE}", names.join(", "));
    let view = e.view("type_fidelity", &select);
    let batches = e.rig(view.name()).mode("full").run_and_read();
    let first = batches.first().expect("the export holds a row").schema();
    for (name, want) in &columns {
        let field = first.field_with_name(name).expect("the column is written");
        let extension = field.metadata().get("ARROW:extension:name").cloned();
        let got = extension.unwrap_or_else(|| field.data_type().to_string());
        assert!(got.starts_with(want), "{name}: {got}, want {want}");
    }
    let held = |b: &arrow::record_batch::RecordBatch| {
        let of_kind = b.columns().iter().skip(1);
        of_kind.map(|c| c.len() - c.null_count()).sum::<usize>()
    };
    assert!(
        batches.iter().map(held).sum::<usize>() > 0,
        "fixture: every {common:?} column is NULL in every row"
    );
}

// @generated begin: live cells of RIVET_SCENARIO_MATRIX_WRITE=1 cargo test --test offline_suite scenario_matrix

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_bool_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Postgres, CommonKind::Bool)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_bool_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mysql, CommonKind::Bool)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_bool_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mssql, CommonKind::Bool)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn type_bool_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Oracle, CommonKind::Bool)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_int16_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Postgres, CommonKind::I16)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_int16_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mysql, CommonKind::I16)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_int16_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mssql, CommonKind::I16)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_int32_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Postgres, CommonKind::I32)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_int32_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mysql, CommonKind::I32)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_int32_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mssql, CommonKind::I32)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn type_int32_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Oracle, CommonKind::I32)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_int64_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Postgres, CommonKind::I64)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_int64_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mysql, CommonKind::I64)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_int64_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mssql, CommonKind::I64)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn type_int64_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Oracle, CommonKind::I64)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_float32_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Postgres, CommonKind::F32)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_float32_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mysql, CommonKind::F32)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_float32_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mssql, CommonKind::F32)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn type_float32_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Oracle, CommonKind::F32)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_float64_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Postgres, CommonKind::F64)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_float64_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mysql, CommonKind::F64)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_float64_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mssql, CommonKind::F64)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn type_float64_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Oracle, CommonKind::F64)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_decimal_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Postgres, CommonKind::Dec)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_decimal_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mysql, CommonKind::Dec)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_decimal_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mssql, CommonKind::Dec)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn type_decimal_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Oracle, CommonKind::Dec)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_date_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Postgres, CommonKind::Date)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_date_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mysql, CommonKind::Date)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_date_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mssql, CommonKind::Date)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_timestamp_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Postgres, CommonKind::Naive)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_timestamp_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mysql, CommonKind::Naive)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_timestamp_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mssql, CommonKind::Naive)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn type_timestamp_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Oracle, CommonKind::Naive)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_timestamp_tz_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Postgres, CommonKind::Utc)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_timestamp_tz_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mysql, CommonKind::Utc)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_timestamp_tz_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mssql, CommonKind::Utc)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn type_timestamp_tz_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Oracle, CommonKind::Utc)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_text_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Postgres, CommonKind::Text)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_text_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mysql, CommonKind::Text)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_text_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mssql, CommonKind::Text)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn type_text_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Oracle, CommonKind::Text)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_binary_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Postgres, CommonKind::Binary)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_binary_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mysql, CommonKind::Binary)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_binary_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mssql, CommonKind::Binary)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn type_binary_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Oracle, CommonKind::Binary)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_json_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Postgres, CommonKind::Json)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_json_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mysql, CommonKind::Json)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn type_json_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Oracle, CommonKind::Json)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_time_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Postgres, CommonKind::Time)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_time_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mysql, CommonKind::Time)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_time_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mssql, CommonKind::Time)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_uuid_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Postgres, CommonKind::Uuid)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_uuid_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Mssql, CommonKind::Uuid)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn type_interval_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Postgres, CommonKind::Interval)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn type_interval_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    every_column_of_a_kind_is_delivered_as_the_kind(SourceType::Oracle, CommonKind::Interval)
}

// @generated end
