//! One common kind at a time on every engine: each column of the golden type table read as the kind is exported, its type read from the file and its values compared with the source by the rig's oracle.

use crate::common::need::DuckDb;
use crate::common::*;
use rivet::config::SourceType;
use rivet::types::kind::CommonKind;

/// The seeded table with a column of every native type an engine has.
const TYPE_TABLE: &str = "rivet_type_matrix";

/// How a kind is delivered: the `rivet_type` and the start of the `arrow_type` a type report prints, and the start of the column's type in the file, an extension by its name.
pub(crate) struct Delivered(&'static str, &'static str, pub(crate) &'static str);

/// The delivery of `kind`, the same on every engine.
pub(crate) const fn delivery_of(kind: CommonKind) -> Delivered {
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

/// The columns `rivet check` reports of `table`.
fn reported(table: &Rig) -> Vec<serde_json::Value> {
    let out = table.cli(&["check", "--type-report", "--json"]);
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "rivet check --type-report:\n{said}");
    let report: serde_json::Value = serde_json::from_slice(&out.stdout).expect("a JSON report");
    report["columns"].as_array().expect("`columns`").clone()
}

/// The columns of `table` that `rivet check` says are read as `kind`, each with the start of the type its file must hold; the key is left out.
fn columns_of(table: &Rig, kind: CommonKind) -> Vec<(String, &'static str)> {
    let Delivered(rivet_type, arrow_type, in_file) = delivery_of(kind);
    let text = |row: &serde_json::Value, key: &str| row[key].as_str().expect(key).to_string();
    reported(table)
        .iter()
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

/// The generated seed of `engine`.
fn seed(engine: SourceType) -> String {
    let seed = format!(
        "{}/seeds/generated/{}.sql",
        env!("CARGO_MANIFEST_DIR"),
        engine.label()
    );
    std::fs::read_to_string(&seed).unwrap_or_else(|e| panic!("{seed}: {e}"))
}

/// The tables the seed creates: the golden type table, and its twin where a type has to stand alone.
fn seeded_tables(engine: SourceType) -> Vec<String> {
    seed(engine)
        .lines()
        .filter_map(|line| line.strip_suffix(" (")?.rsplit(' ').next())
        .map(str::to_string)
        .collect()
}

/// The columns of the golden type table declared NOT NULL, a declaration SQL Server sends some types of under another wire type.
fn not_null_columns(engine: SourceType) -> String {
    seed(engine)
        .lines()
        .skip_while(|line| !line.ends_with(" ("))
        .skip(1)
        .take_while(|line| line.starts_with("    "))
        .map(|line| line.trim_end_matches(','))
        .map(|line| {
            if line.contains("NOT NULL") {
                line.to_string()
            } else {
                format!("{line} NOT NULL")
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}

/// The native types `rivet check` names of the delivered columns of `table`, each with and without its declared size.
fn delivered_natives(table: &Rig) -> Vec<String> {
    reported(table)
        .iter()
        .filter(|row| !row["arrow_type"].is_null())
        .map(|row| row["source_type"].as_str().expect("source_type"))
        .flat_map(|native| [native, native.split('(').next().unwrap_or(native)])
        .map(str::to_string)
        .collect()
}

/// The golden type tables, generated from the type ledger, have a column of every native type the engine says it delivers; MongoDB has no typed column and names none.
fn the_type_ledger_has_every_native_type_the_engine_delivers(kind: SourceType) {
    let seeded: Vec<String> = match LiveSource::of(kind) {
        LiveSource::Mongo => Vec::new(),
        LiveSource::Sql(engine) => {
            engine.alive();
            let mut tables = seeded_tables(kind);
            let not_null =
                (kind == SourceType::Mssql).then(|| engine.create("nn", &not_null_columns(kind)));
            tables.extend(not_null.iter().map(|(name, _)| name.clone()));
            tables
                .iter()
                .flat_map(|table| delivered_natives(&engine.rig(table).mode("full")))
                .collect()
        }
    };
    let said = rivet::engines::of(kind).types().native_types();
    let without_a_row: Vec<String> = said.into_iter().filter(|t| !seeded.contains(t)).collect();
    assert_eq!(
        without_a_row,
        Vec::<String>::new(),
        "{kind:?} delivers native types docs/type-capability-matrix.yaml has no row for: add the \
         rows with samples and an expected delivery, then `python3 -m dev.release_oracle.typed_seed --write`"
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

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_type_ledger_holds_every_native_type_postgres() {
    let _driven = Driven::stack(SourceType::Postgres);
    the_type_ledger_has_every_native_type_the_engine_delivers(SourceType::Postgres)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_type_ledger_holds_every_native_type_mysql() {
    let _driven = Driven::stack(SourceType::Mysql);
    the_type_ledger_has_every_native_type_the_engine_delivers(SourceType::Mysql)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_type_ledger_holds_every_native_type_mssql() {
    let _driven = Driven::stack(SourceType::Mssql);
    the_type_ledger_has_every_native_type_the_engine_delivers(SourceType::Mssql)
}

#[cfg(feature = "oracle")]
#[test]
#[ignore = "live: requires docker compose stand"]
fn the_type_ledger_holds_every_native_type_oracle() {
    let _driven = Driven::stack(SourceType::Oracle);
    the_type_ledger_has_every_native_type_the_engine_delivers(SourceType::Oracle)
}

#[test]
#[ignore = "live: requires docker compose stand"]
fn the_type_ledger_holds_every_native_type_mongo() {
    let _driven = Driven::stack(SourceType::Mongo);
    the_type_ledger_has_every_native_type_the_engine_delivers(SourceType::Mongo)
}

// @generated end
