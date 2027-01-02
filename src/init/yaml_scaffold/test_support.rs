//! Tables and columns the tests of the scaffold share.

use crate::config::SourceType;
use crate::init::yaml_scaffold::generate_config;
use crate::init::{ColumnInfo, InitYamlDestination, TableInfo};

pub(super) fn make_table(cols: Vec<ColumnInfo>) -> TableInfo {
    TableInfo {
        cdc_capture_instance: None,
        hidden: false,
        cdc_unmineable: None,
        density: None,
        schema: "public".into(),
        table: "payments".into(),
        row_estimate: 100,
        total_bytes: None,
        columns: cols,
    }
}

pub(super) fn col(name: &str, ty: &str) -> ColumnInfo {
    ColumnInfo {
        name: name.into(),
        data_type: ty.into(),
        is_primary_key: false,
        is_nullable: true,
        numeric_precision: None,
        numeric_scale: None,
        is_indexed: false,
        ..Default::default()
    }
}

pub(super) fn pk(name: &str, ty: &str) -> ColumnInfo {
    ColumnInfo {
        is_primary_key: true,
        is_nullable: false,
        ..col(name, ty)
    }
}

pub(super) fn scaffold(
    mode: &str,
    dest: &InitYamlDestination,
    cols: Vec<ColumnInfo>,
) -> crate::config::Config {
    let yaml = generate_config(
        &make_table(cols),
        "postgresql://localhost/db",
        &crate::init::SourceProvenance::Inline,
        dest,
        Some(mode),
        None,
    )
    .expect("scaffold");
    crate::config::Config::from_yaml(&yaml)
        .unwrap_or_else(|e| panic!("the generated config must load: {e:#}\n{yaml}"))
}

pub(super) fn decimal_col(name: &str, p: u32, s: i32) -> ColumnInfo {
    ColumnInfo {
        numeric_precision: Some(p),
        numeric_scale: Some(s),
        is_indexed: false,
        ..col(name, "numeric")
    }
}

pub(super) fn chunked_table(rows: i64, cols: Vec<ColumnInfo>) -> TableInfo {
    TableInfo {
        cdc_capture_instance: None,
        hidden: false,
        cdc_unmineable: None,
        density: None,
        schema: "public".into(),
        table: "events".into(),
        row_estimate: rows,
        total_bytes: None,
        columns: cols,
    }
}

/// The label, a URL and a schema of every engine with SQL identifiers to quote.
pub(super) fn hostile_engines() -> Vec<(&'static str, &'static str, &'static str)> {
    let answer = |engine| match engine {
        SourceType::Postgres => Some(("postgres", "postgresql://u:p@h/d", "audit")),
        SourceType::Mysql => Some(("mysql", "mysql://u:p@h/d", "db")),
        SourceType::Mssql => Some(("mssql", "sqlserver://u:p@h/d", "dbo")),
        SourceType::Oracle => Some(("oracle", "oracle://u:p@h/d", "OWNER")),
        SourceType::Mongo => None,
    };
    SourceType::ALL.into_iter().filter_map(answer).collect()
}

const HOSTILE_COLUMN: &str = "c\nd: \"x\" #y";

pub(super) const HOSTILE_DECIMAL: &str = "amt\n  \"q\": 1";

const HOSTILE_STAMP: &str = "upd\nevil: 1\nated_at";

pub(super) fn hostile_table(table: &str, schema: &str, hostile_columns: bool) -> TableInfo {
    if !hostile_columns {
        let mut info = make_table(vec![
            ColumnInfo {
                is_primary_key: true,
                ..col("id", "bigint")
            },
            col("name", "text"),
            ColumnInfo {
                numeric_precision: Some(10),
                numeric_scale: Some(2),
                ..col("amt", "numeric")
            },
            col("updated_at", "timestamp"),
        ]);
        info.schema = schema.into();
        info.table = table.into();
        info.row_estimate = 200_000;
        return info;
    }
    let mut info = make_table(vec![
        ColumnInfo {
            is_primary_key: true,
            ..col("id", "bigint")
        },
        col(HOSTILE_COLUMN, "text"),
        ColumnInfo {
            numeric_precision: Some(10),
            numeric_scale: Some(2),
            ..col(HOSTILE_DECIMAL, "numeric")
        },
        col(HOSTILE_STAMP, "timestamp"),
    ]);
    info.schema = schema.into();
    info.table = table.into();
    info.row_estimate = 200_000;
    info
}

pub(super) fn top_level_keys(doc: &serde_yaml_ng::Value) -> Vec<String> {
    let mut keys: Vec<String> = doc
        .as_mapping()
        .expect("the scaffold is a mapping")
        .keys()
        .map(|k| k.as_str().unwrap_or("?").to_string())
        .collect();
    keys.sort();
    keys
}

/// The table every case below varies: one key column and an update stamp.
pub(super) fn keyed_table(schema: &str, table: &str, rows: i64) -> TableInfo {
    TableInfo {
        schema: schema.into(),
        table: table.into(),
        row_estimate: rows,
        ..make_table(vec![
            ColumnInfo {
                key_position: Some(1),
                ..pk("id", "bigint")
            },
            col("updated_at", "timestamp"),
        ])
    }
}

/// A BigQuery load target, so the scaffold carries a top-level `load:` block.
pub(super) fn warehouse() -> InitYamlDestination {
    InitYamlDestination {
        load: crate::targets::tests::drafted(&[
            ("--bigquery-project", "p"),
            ("--bigquery-dataset", "d"),
        ]),
        ..Default::default()
    }
}

/// The scaffold of one table in `mode` against `url`, loaded through the config loader.
pub(super) fn one_table(
    url: &str,
    info: &TableInfo,
    mode: &str,
    dest: &InitYamlDestination,
) -> (String, crate::config::Config) {
    let yaml = generate_config(
        info,
        url,
        &crate::init::SourceProvenance::Inline,
        dest,
        Some(mode),
        None,
    )
    .unwrap();
    let cfg = crate::config::Config::from_yaml(&yaml)
        .unwrap_or_else(|e| panic!("the scaffold must load: {e:#}\n{yaml}"));
    (yaml, cfg)
}
