//! Every partition form over every kind of column, graded under each warehouse against SQL written by hand.

use crate::config::load::{Granularity, LoadSection, LoadTargetKind, PartitionForm};
use crate::types::kind::CommonKind;
use crate::types::target::{ExportTarget, TargetColumnSpec};
use crate::types::{RivetType, SourceColumn, TypeMapping};
use rivet_load::facade::load::plan::{SpecFit, resolve_partition};
use rivet_load::facade::load_settings::LoadMode;

/// A `load:` section for `target` that partitions by `block`.
fn section(target: LoadTargetKind, block: &serde_json::Value) -> LoadSection {
    let load = match target {
        LoadTargetKind::Bigquery => serde_json::json!({
            "target": "bigquery", "project": "p", "dataset": "d", "partition": block
        }),
        LoadTargetKind::Snowflake => serde_json::json!({
            "target": "snowflake", "account": "a", "user": "u", "private_key_path": "/k.p8",
            "warehouse": "w", "database": "d", "schema": "s", "storage_integration": "i",
            "partition": block
        }),
        LoadTargetKind::Clickhouse => serde_json::json!({
            "target": "clickhouse", "url": "https://ch:8443", "database": "d", "user": "u",
            "password_env": "P", "partition": block
        }),
        LoadTargetKind::Iceberg => serde_json::json!({ "target": "iceberg", "partition": block }),
    };
    serde_json::from_value(load).unwrap()
}

/// The column `c` of `kind` as `rivet load` declares it in `target`.
fn column(kind: CommonKind, target: LoadTargetKind) -> TargetColumnSpec {
    let warehouse = match target {
        LoadTargetKind::Bigquery => ExportTarget::BigQuery,
        LoadTargetKind::Snowflake => ExportTarget::Snowflake,
        LoadTargetKind::Clickhouse => ExportTarget::ClickHouse,
        LoadTargetKind::Iceberg => ExportTarget::Iceberg,
    };
    let read = kind.rivet_type().unwrap_or(RivetType::Decimal {
        precision: 18,
        scale: 2,
    });
    let source = SourceColumn::simple("c", kind.label(), true);
    TypeMapping::from_source(&source, read)
        .deliver_to(warehouse)
        .spec
}

/// The `partition:` blocks of `form`: one per granularity, or the one integer range.
fn blocks(form: &PartitionForm) -> Vec<(Option<Granularity>, serde_json::Value)> {
    let each = |block: fn(&str) -> serde_json::Value| {
        Granularity::ALL
            .map(|g| (Some(g), block(g.as_str())))
            .to_vec()
    };
    match form {
        PartitionForm::Column { .. } => {
            each(|g| serde_json::json!({ "column": "c", "granularity": g }))
        }
        PartitionForm::Ingestion(_) => each(|g| serde_json::json!({ "ingestion": g })),
        PartitionForm::Range { .. } => vec![(
            None,
            serde_json::json!({ "range": { "column": "c", "start": 0, "end": 10, "interval": 5 } }),
        )],
    }
}

/// What BigQuery partitions a column of `kind` by.
fn bigquery(
    form: &PartitionForm,
    kind: CommonKind,
    by: Option<Granularity>,
) -> Option<&'static str> {
    use Granularity::{Day, Hour, Month, Year};
    let by = match (form, by) {
        (PartitionForm::Range { .. }, _) | (_, None) => {
            let integer = matches!(kind, CommonKind::I16 | CommonKind::I32 | CommonKind::I64);
            return integer.then_some("RANGE_BUCKET(`c`, GENERATE_ARRAY(0, 10, 5))");
        }
        (PartitionForm::Ingestion(_), Some(by)) => {
            return Some(match by {
                Hour => "TIMESTAMP_TRUNC(_PARTITIONTIME, HOUR)",
                Day => "_PARTITIONDATE",
                Month => "TIMESTAMP_TRUNC(_PARTITIONTIME, MONTH)",
                Year => "TIMESTAMP_TRUNC(_PARTITIONTIME, YEAR)",
            });
        }
        (PartitionForm::Column { .. }, Some(by)) => by,
    };
    let [hour, day, month, year] = match class(kind)? {
        Temporal::Instant => [
            Some("TIMESTAMP_TRUNC(`c`, HOUR)"),
            Some("TIMESTAMP_TRUNC(`c`, DAY)"),
            Some("TIMESTAMP_TRUNC(`c`, MONTH)"),
            Some("TIMESTAMP_TRUNC(`c`, YEAR)"),
        ],
        Temporal::Naive => [
            Some("DATETIME_TRUNC(`c`, HOUR)"),
            Some("DATETIME_TRUNC(`c`, DAY)"),
            Some("DATETIME_TRUNC(`c`, MONTH)"),
            Some("DATETIME_TRUNC(`c`, YEAR)"),
        ],
        Temporal::Date => [
            None,
            Some("`c`"),
            Some("DATE_TRUNC(`c`, MONTH)"),
            Some("DATE_TRUNC(`c`, YEAR)"),
        ],
    };
    match by {
        Hour => hour,
        Day => day,
        Month => month,
        Year => year,
    }
}

/// What Snowflake clusters a column of `kind` by; it has the column form only.
fn snowflake(
    form: &PartitionForm,
    kind: CommonKind,
    by: Option<Granularity>,
) -> Option<&'static str> {
    if !matches!(form, PartitionForm::Column { .. }) {
        return None;
    }
    class(kind)?;
    Some(match by? {
        Granularity::Hour => "DATE_TRUNC('HOUR', \"C\")",
        Granularity::Day => "DATE_TRUNC('DAY', \"C\")",
        Granularity::Month => "DATE_TRUNC('MONTH', \"C\")",
        Granularity::Year => "DATE_TRUNC('YEAR', \"C\")",
    })
}

/// What ClickHouse partitions a column of `kind` by; it has the column form only.
fn clickhouse(
    form: &PartitionForm,
    kind: CommonKind,
    by: Option<Granularity>,
) -> Option<&'static str> {
    if !matches!(form, PartitionForm::Column { .. }) {
        return None;
    }
    let has_hours = !matches!(class(kind)?, Temporal::Date);
    match by? {
        Granularity::Hour => has_hours.then_some("intDiv(toYYYYMMDDhhmmss(`c`), 10000)"),
        Granularity::Day => Some("toYYYYMMDD(`c`)"),
        Granularity::Month => Some("toYYYYMM(`c`)"),
        Granularity::Year => Some("toYear(`c`)"),
    }
}

/// A kind of column a table can be partitioned by time on.
enum Temporal {
    Instant,
    Naive,
    Date,
}

/// The time a column of `kind` holds; `None` for a kind no warehouse partitions by time.
fn class(kind: CommonKind) -> Option<Temporal> {
    match kind {
        CommonKind::Utc => Some(Temporal::Instant),
        CommonKind::Naive => Some(Temporal::Naive),
        CommonKind::Date => Some(Temporal::Date),
        CommonKind::Bool
        | CommonKind::I16
        | CommonKind::I32
        | CommonKind::I64
        | CommonKind::F32
        | CommonKind::F64
        | CommonKind::Dec
        | CommonKind::Text
        | CommonKind::Binary
        | CommonKind::Json
        | CommonKind::Time
        | CommonKind::Uuid
        | CommonKind::Interval => None,
    }
}

/// The expression `target` partitions a column of `kind` by; `None` for what it must refuse.
fn expected(
    target: LoadTargetKind,
    form: &PartitionForm,
    kind: CommonKind,
    by: Option<Granularity>,
) -> Option<&'static str> {
    match target {
        LoadTargetKind::Bigquery => bigquery(form, kind, by),
        LoadTargetKind::Snowflake => snowflake(form, kind, by),
        LoadTargetKind::Clickhouse => clickhouse(form, kind, by),
        LoadTargetKind::Iceberg => None,
    }
}

/// The three forms of a `partition:` block as `target` reads them.
fn forms(target: LoadTargetKind) -> [PartitionForm; PartitionForm::VARIANT_NAMES.len()] {
    [
        serde_json::json!({ "column": "c" }),
        serde_json::json!({ "range": { "column": "c", "start": 0, "end": 10, "interval": 5 } }),
        serde_json::json!({ "ingestion": "day" }),
    ]
    .map(|block| section(target, &block).partition.unwrap().form)
}

/// Every warehouse gives every form its hand-written expression or the coded refusal, over every kind, granularity and load mode.
#[test]
fn every_partition_form_has_its_expression_or_a_coded_refusal() {
    for target in LoadTargetKind::ALL {
        for (form, kind) in forms(target)
            .iter()
            .flat_map(|f| CommonKind::ALL.map(|kind| (f, kind)))
        {
            let specs = [column(kind, target)];
            for ((by, block), mode) in blocks(form)
                .iter()
                .flat_map(|b| LoadMode::ALL.map(|mode| (b, mode)))
            {
                let targets = crate::targets::targets();
                let load = section(target, block);
                let got =
                    resolve_partition("e", &load, mode, &specs, SpecFit::Strict, targets.as_ref())
                        .map(|p| p.unwrap().expr);
                let at = format!("{target:?} {kind:?} {block} {mode:?}");
                match expected(target, form, kind, *by) {
                    Some(sql) => assert_eq!(got.expect(&at), sql, "{at}"),
                    None => crate::error::assert_coded(
                        &got.expect_err(&at),
                        "RIVET_CONFIG_LOAD_PARTITION_UNSUPPORTED",
                        1,
                    ),
                }
            }
        }
    }
}
