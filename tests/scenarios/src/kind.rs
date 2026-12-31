//! The `type_*` rows of the type matrices, derived: a row per `CommonKind`, a cell per engine that reads a column as the kind or captures one, or per warehouse that holds it.

use rivet::config::SourceType;
use rivet::types::kind::CommonKind;
use rivet::types::target::ExportTarget;
use rivet::types::{RivetType, SourceColumn, TargetOutcome, TypeMapping};

/// The file of the one body every derived cell runs.
pub const FILE: &str = "tests/live/live_type_fidelity.rs";

/// The one body every derived cell runs, over the engine and the kind.
pub const BODY: &str = "every_column_of_a_kind_is_delivered_as_the_kind";

/// The row of `kind`: `CommonKind::Uuid` is `type_uuid`.
pub fn row_id(kind: CommonKind) -> String {
    format!("type_{}", kind.label())
}

/// What a column of `kind` must keep, in the row's words.
pub const fn what(kind: CommonKind) -> &'static str {
    match kind {
        CommonKind::Bool => "a boolean is a Parquet BOOLEAN, true, false and NULL told apart",
        CommonKind::I16 => "a 16-bit integer keeps its width and its extremes",
        CommonKind::I32 => "a 32-bit integer keeps its width and its extremes",
        CommonKind::I64 => "a 64-bit integer keeps its extremes and is never read as a double",
        CommonKind::F32 => "a 32-bit float keeps its width and every digit",
        CommonKind::F64 => "a 64-bit float keeps every digit",
        CommonKind::Dec => "a decimal keeps its precision and scale and is never floated",
        CommonKind::Date => "a date is a Parquet DATE",
        CommonKind::Naive => "a timestamp without a zone keeps its wall clock and gains no zone",
        CommonKind::Utc => "a timestamp with a zone is delivered as its UTC instant",
        CommonKind::Text => {
            "text of every width keeps its characters, empty and blank values included"
        }
        CommonKind::Binary => "binary stays bytes and is never read as text",
        CommonKind::Json => "a JSON document is delivered as JSON text of the same document",
        CommonKind::Time => {
            "a time of day keeps its microseconds; a MySQL TIME, which runs past a day, is text"
        }
        CommonKind::Uuid => "a uuid is a Parquet UUID of the same value",
        CommonKind::Interval => "an interval is an ISO 8601 duration of the same length",
    }
}

/// The engines that read some column as `kind`, asked of each engine's own type table.
pub fn engines(kind: CommonKind) -> Vec<SourceType> {
    SourceType::ALL
        .iter()
        .copied()
        .filter(|&e| rivet::engines::of(e).types().common_kinds().contains(&kind))
        .collect()
}

/// The generated test of the cell of `kind` on `engine`.
pub fn test(kind: CommonKind, engine: SourceType) -> String {
    format!("{}_{}", row_id(kind), engine.label())
}

/// What a warehouse must make of a column of `kind`, in the row's words.
pub fn what_a_target_reads(kind: CommonKind) -> String {
    let kind = kind.label();
    format!(
        "a column read as `{kind}` is read off the Parquet file as the type `rivet check --target` prints for a plain load"
    )
}

/// The warehouses that hold a column of `kind`: each one whose `TargetOutcome` is not `Refused`, a decimal taken at 18 digits.
pub fn targets(kind: CommonKind) -> Vec<ExportTarget> {
    let read = kind.rivet_type().unwrap_or(RivetType::Decimal {
        precision: 18,
        scale: 2,
    });
    let column = TypeMapping::from_source(&SourceColumn::simple("c", kind.label(), true), read);
    ExportTarget::ALL
        .into_iter()
        .filter(|&t| column.deliver_to(t).outcome != TargetOutcome::Refused)
        .collect()
}

/// The test that loads a column of every kind into `target`.
pub const fn load_test(target: ExportTarget) -> &'static str {
    match target {
        ExportTarget::DuckDb => "duckdb_validates_postgres_type_matrix_parquet",
        ExportTarget::BigQuery => "bigquery_validates_postgres_type_matrix_parquet",
        ExportTarget::Snowflake => "snowflake_validates_postgres_type_matrix_parquet",
        ExportTarget::ClickHouse => "clickhouse_validates_postgres_type_matrix_parquet",
        ExportTarget::Iceberg => "iceberg_validates_postgres_type_matrix_parquet",
    }
}

/// What a captured column of `kind` must keep, in the row's words.
pub fn what_a_stream_delivers(kind: CommonKind) -> String {
    let kind = kind.label();
    format!(
        "a column read as `{kind}` is delivered by the change stream with the type and values of the source, as batch delivers it"
    )
}

/// The engines whose change stream captures some column read as `kind`, asked of each engine.
pub fn cdc_engines(kind: CommonKind) -> Vec<SourceType> {
    SourceType::ALL
        .iter()
        .copied()
        .filter(|&e| {
            rivet::engines::of(e)
                .types()
                .cdc_common_kinds()
                .contains(&kind)
        })
        .collect()
}

/// The test that captures a column of every kind from `engine`.
pub fn cdc_test(engine: SourceType) -> String {
    format!("{}_cdc_delivers_values_as_batch_does", engine.label())
}

/// What the CSV text of a value of `kind` must be, in the row's words.
pub fn what_a_csv_cell_holds(kind: CommonKind) -> String {
    let kind = kind.label();
    format!(
        "a value read as `{kind}` is its exact text in its own field, and a NULL is the bare empty field"
    )
}
