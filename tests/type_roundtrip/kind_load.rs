//! Each common kind in each warehouse: the type the warehouse reads off a Parquet file is the one `rivet check --target` says it reads.

use std::collections::HashMap;

use rivet::types::kind::CommonKind;
use rivet::types::target::ExportTarget;
use rivet::types::{RivetType, parse_type_str};

use crate::common::{Autoload, autoload_type, clickhouse_server_version};

use crate::helpers::pg_matrix_report;

/// Whether a column reported as `rivet_type` is read as `kind`; a decimal's digits are the column's own, an interval is no type an override can name.
fn is_of(kind: CommonKind, rivet_type: &str) -> bool {
    match (parse_type_str(rivet_type), kind.rivet_type()) {
        (Ok(RivetType::Decimal { .. }), None) => true,
        (Ok(reported), Some(of_kind)) => reported == of_kind,
        (Ok(_), None) => false,
        (Err(_), _) => rivet_type == kind.label(),
    }
}

/// The type of a `kind` column `got` from ClickHouse, spelled as the 24.8 server the report was measured on where a newer server reads it natively.
fn clickhouse_spelling(kind: CommonKind, got: &str, said: &str) -> String {
    let moved = match kind {
        CommonKind::Naive => Some(Autoload::NaiveTimestamp(6)),
        CommonKind::Time => Some(Autoload::TimeOfDay(6)),
        CommonKind::Uuid => Some(Autoload::Uuid),
        CommonKind::Json => Some(Autoload::Json),
        CommonKind::Bool
        | CommonKind::I16
        | CommonKind::I32
        | CommonKind::I64
        | CommonKind::F32
        | CommonKind::F64
        | CommonKind::Dec
        | CommonKind::Date
        | CommonKind::Utc
        | CommonKind::Text
        | CommonKind::Binary
        | CommonKind::Interval => None,
    };
    if moved.is_some_and(|a| autoload_type(a, clickhouse_server_version()) == got) {
        return said.to_string();
    }
    let inner = got.strip_prefix("Nullable(");
    inner
        .and_then(|t| t.strip_suffix(')'))
        .unwrap_or(got)
        .to_string()
}

/// The Iceberg type DuckDB reads as `got`.
fn iceberg_words(got: &str) -> String {
    if let Some(item) = got.strip_suffix("[]") {
        return format!("list<{}>", iceberg_words(item));
    }
    match got {
        "INTEGER" => "int".into(),
        "BIGINT" => "long".into(),
        "BLOB" => "binary".into(),
        "VARCHAR" => "string".into(),
        "TIMESTAMP WITH TIME ZONE" => "timestamptz".into(),
        _ => got.to_lowercase().replace(',', ", "),
    }
}

/// `got`, the type `target` names in its own schema listing, in the words of the report.
fn in_report_words(target: ExportTarget, kind: CommonKind, got: &str, said: &str) -> String {
    match (target, got) {
        (ExportTarget::ClickHouse, _) => clickhouse_spelling(kind, got, said),
        (ExportTarget::DuckDb, "TIMESTAMP WITH TIME ZONE") => "TIMESTAMPTZ".into(),
        (ExportTarget::BigQuery, "INTEGER") => "INT64".into(),
        (ExportTarget::BigQuery, "FLOAT") => "FLOAT64".into(),
        (ExportTarget::BigQuery, "BOOLEAN") => "BOOL".into(),
        (ExportTarget::Iceberg, _) => iceberg_words(got),
        (ExportTarget::Snowflake, "REAL") => "FLOAT".into(),
        (ExportTarget::Snowflake, _) if got.starts_with("NUMBER(") && said == "NUMBER(38,0)" => {
            said.into()
        }
        (ExportTarget::Snowflake, _) => got.replace(", ", ","),
        _ => got.to_string(),
    }
}

/// Every common kind `target` holds has a column in the PostgreSQL matrix `table`, and `read`, the schema the warehouse gave its Parquet file, names the type the report says a plain load reads.
pub fn assert_every_kind_is_read_as_reported(
    table: &str,
    target: ExportTarget,
    read: &HashMap<String, String>,
) {
    let report = pg_matrix_report(table, target);
    let text = |row: &serde_json::Value, key: &str| row[key].as_str().map(str::to_string);
    let mut wrong = Vec::new();
    for kind in CommonKind::ALL {
        if !rivet_scenarios::kind::targets(kind).contains(&target) {
            continue;
        }
        let of_kind = report
            .iter()
            .filter(|row| is_of(kind, &text(row, "rivet_type").expect("rivet_type")));
        let mut graded = 0;
        for row in of_kind {
            let column = text(row, "column").expect("column");
            let said = text(row, "autoload_type")
                .or_else(|| text(row, "target_type"))
                .expect("target_type");
            let got = read.get(&column).map_or("absent", String::as_str);
            if in_report_words(target, kind, got, &said) != said {
                wrong.push(format!(
                    "{column} ({kind:?}): read as {got}, reported {said}"
                ));
            }
            graded += 1;
        }
        if graded == 0 {
            wrong.push(format!("fixture: no column of {table} is read as {kind:?}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "{}:\n{}",
        target.label(),
        wrong.join("\n")
    );
}
