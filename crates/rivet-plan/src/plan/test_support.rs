//! The one `ResolvedRunPlan` every test module builds from; a test overrides only what it asserts on.

use crate::config::{
    CompressionType, DestinationConfig, DestinationType, FormatType, SourceConfig, SourceType,
};
use crate::plan::{ExtractionStrategy, ResolvedRunPlan};
use crate::tuning::SourceTuning;

/// A snapshot plan to a local path, built from a source URL that is never dialled.
pub fn test_plan() -> ResolvedRunPlan {
    ResolvedRunPlan {
        split_window: None,
        bytes_read: Default::default(),
        parts_landed: Default::default(),
        nulled_cells: Default::default(),
        window_day: Default::default(),
        single_pass_of: None,
        collection_incarnation: None,
        found_tables: Vec::new(),
        days_not_checked: None,
        export_name: "orders".into(),
        partition_rollover: None,
        source_table: None,
        base_query: crate::sql::Statement::in_test("SELECT 1"),
        query_template: None,
        catalog_query: None,
        destination_written: None,
        is_split_unit: false,
        strategy: ExtractionStrategy::Snapshot,
        format: FormatType::Parquet,
        compression: CompressionType::None,
        compression_level: None,
        max_file_size_bytes: None,
        upload_parallelism: None,
        skip_empty: false,
        meta_columns: Default::default(),
        destination: DestinationConfig {
            destination_type: DestinationType::Local,
            path: Some("/tmp".into()),
            ..Default::default()
        },
        quality: None,
        tuning: SourceTuning::from_config(None),
        validate: false,
        reconcile: false,
        resume: false,
        source: SourceConfig {
            source_type: SourceType::Postgres,
            url: Some("postgresql://nobody@127.0.0.1:9999/nonexistent".into()),
            url_env: None,
            url_file: None,
            url_secret: None,
            host: None,
            port: None,
            user: None,
            password: None,
            password_env: None,
            password_secret: None,
            database: None,
            environment: None,
            tuning: None,
            tls: None,
            mongo: None,
            columns_from: None,
        },
        column_overrides: Default::default(),
        verify: crate::config::VerifyMode::Size,
        schema_drift_policy: Default::default(),
        shape_drift_warn_factor: 0.0,
        parquet: None,
    }
}

/// A source describing the one column `k` as `rivet_type`, nullable as `nullable`, reading no rows.
#[cfg(test)]
pub(crate) fn describing(
    rivet_type: crate::types::RivetType,
    nullable: Option<bool>,
) -> crate::source::catalog::scripted::ScriptedSource {
    use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
    let catalog =
        ScriptedCatalog::default().mapping(vec![crate::source::keyset_key::samples::mapping_of(
            rivet_type,
        )]);
    let catalog = match nullable {
        Some(n) => catalog.nullable(n),
        None => catalog,
    };
    ScriptedSource::over(catalog).exports_nothing()
}

/// The engines of a unit test that holds no probe: an engine that answers its identity and refuses every read.
#[cfg(test)]
pub(crate) fn engines(
    source_type: crate::config::SourceType,
) -> &'static dyn crate::source::engine_interface::EngineInterface {
    Box::leak(Box::new(crate::source::engine_interface::ReadsNothing(
        crate::types::UnreadTypes(source_type),
    )))
}
