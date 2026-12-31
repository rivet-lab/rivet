//! docs/config-validation-matrix.yaml: one generated cell per rule and property, each calling one body.

use crate::config::{Config, ConfigRule};
use crate::error::{error_code, rule_of};

/// Every wrong form of `rule` is refused with that variant and its code.
fn refused_by_its_rule(rule: ConfigRule) {
    for yaml in rule.forms().wrong {
        let err = Config::from_yaml(yaml).expect_err(yaml);
        assert_eq!(rule_of::<ConfigRule>(&err), Some(rule), "{err:#}\n{yaml}");
        assert_eq!(error_code(&err), Some(rule.code().id), "{err:#}\n{yaml}");
    }
}

/// Every legit form of `rule` loads.
fn legit_form_loads(rule: ConfigRule) {
    for yaml in rule.forms().legit {
        if let Err(err) = Config::from_yaml(yaml) {
            panic!("{rule:?}: {err:#}\n{yaml}");
        }
    }
}

// @generated begin: RIVET_RULE_MATRIX_WRITE=1 cargo test --test offline_suite rule_matrix

#[test]
fn chunk_column_outside_chunked_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::ChunkColumnOutsideChunked)
}

#[test]
fn chunk_column_outside_chunked_legit_form_loads() {
    legit_form_loads(ConfigRule::ChunkColumnOutsideChunked)
}

#[test]
fn nondefault_chunk_size_outside_chunked_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::NondefaultChunkSizeOutsideChunked)
}

#[test]
fn nondefault_chunk_size_outside_chunked_legit_form_loads() {
    legit_form_loads(ConfigRule::NondefaultChunkSizeOutsideChunked)
}

#[test]
fn chunk_size_vs_memory_mb_conflict_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::ChunkSizeVsMemoryMbConflict)
}

#[test]
fn chunk_size_vs_memory_mb_conflict_legit_form_loads() {
    legit_form_loads(ConfigRule::ChunkSizeVsMemoryMbConflict)
}

#[test]
fn partition_by_incompatible_mode_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::PartitionByIncompatibleMode)
}

#[test]
fn partition_by_incompatible_mode_legit_form_loads() {
    legit_form_loads(ConfigRule::PartitionByIncompatibleMode)
}

#[test]
fn partition_by_missing_token_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::PartitionByMissingToken)
}

#[test]
fn partition_by_missing_token_legit_form_loads() {
    legit_form_loads(ConfigRule::PartitionByMissingToken)
}

#[test]
fn partition_by_unsafe_column_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::PartitionByUnsafeColumn)
}

#[test]
fn partition_by_unsafe_column_legit_form_loads() {
    legit_form_loads(ConfigRule::PartitionByUnsafeColumn)
}

#[test]
fn cdc_tables_unsafe_entry_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::CdcTablesUnsafeEntry)
}

#[test]
fn cdc_tables_unsafe_entry_legit_form_loads() {
    legit_form_loads(ConfigRule::CdcTablesUnsafeEntry)
}

#[test]
fn partition_by_top_level_load_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::PartitionByTopLevelLoad)
}

#[test]
fn partition_by_top_level_load_legit_form_loads() {
    legit_form_loads(ConfigRule::PartitionByTopLevelLoad)
}

#[test]
fn max_file_size_invalid_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::MaxFileSizeInvalid)
}

#[test]
fn max_file_size_invalid_legit_form_loads() {
    legit_form_loads(ConfigRule::MaxFileSizeInvalid)
}

#[test]
fn cross_warehouse_load_field_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::CrossWarehouseLoadField)
}

#[test]
fn cross_warehouse_load_field_legit_form_loads() {
    legit_form_loads(ConfigRule::CrossWarehouseLoadField)
}

#[test]
fn chunked_needs_a_strategy_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::ChunkedNeedsAStrategy)
}

#[test]
fn chunked_needs_a_strategy_legit_form_loads() {
    legit_form_loads(ConfigRule::ChunkedNeedsAStrategy)
}

#[test]
fn keyset_incremental_outside_chunked_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::KeysetIncrementalOutsideChunked)
}

#[test]
fn keyset_incremental_outside_chunked_legit_form_loads() {
    legit_form_loads(ConfigRule::KeysetIncrementalOutsideChunked)
}

#[test]
fn keyset_incremental_needs_key_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::KeysetIncrementalNeedsKey)
}

#[test]
fn keyset_incremental_needs_key_legit_form_loads() {
    legit_form_loads(ConfigRule::KeysetIncrementalNeedsKey)
}

#[test]
fn settle_outside_incremental_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::SettleOutsideIncremental)
}

#[test]
fn settle_outside_incremental_legit_form_loads() {
    legit_form_loads(ConfigRule::SettleOutsideIncremental)
}

#[test]
fn settle_after_malformed_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::SettleAfterMalformed)
}

#[test]
fn settle_after_malformed_legit_form_loads() {
    legit_form_loads(ConfigRule::SettleAfterMalformed)
}

#[test]
fn source_resume_without_page_size_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::SourceResumeWithoutPageSize)
}

#[test]
fn source_resume_without_page_size_legit_form_loads() {
    legit_form_loads(ConfigRule::SourceResumeWithoutPageSize)
}

#[test]
fn gzip_level_above_9_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::GzipLevelAbove9)
}

#[test]
fn gzip_level_above_9_legit_form_loads() {
    legit_form_loads(ConfigRule::GzipLevelAbove9)
}

#[test]
fn cdc_block_malformed_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::CdcBlockMalformed)
}

#[test]
fn cdc_block_malformed_legit_form_loads() {
    legit_form_loads(ConfigRule::CdcBlockMalformed)
}

#[test]
fn cdc_backfill_mongo_recipe_literal_name_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::CdcBackfillMongoRecipeLiteralName)
}

#[test]
fn cdc_backfill_mongo_recipe_literal_name_legit_form_loads() {
    legit_form_loads(ConfigRule::CdcBackfillMongoRecipeLiteralName)
}

#[test]
fn cdc_backfill_same_leaf_typed_recipes_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::CdcBackfillSameLeafTypedRecipes)
}

#[test]
fn cdc_backfill_same_leaf_typed_recipes_legit_form_loads() {
    legit_form_loads(ConfigRule::CdcBackfillSameLeafTypedRecipes)
}

#[test]
fn load_tables_names_captured_tables_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::LoadTablesNamesCapturedTables)
}

#[test]
fn load_tables_names_captured_tables_legit_form_loads() {
    legit_form_loads(ConfigRule::LoadTablesNamesCapturedTables)
}

#[test]
fn layout_base_buffer_needs_a_compacting_warehouse_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::LayoutBaseBufferNeedsACompactingWarehouse)
}

#[test]
fn layout_base_buffer_needs_a_compacting_warehouse_legit_form_loads() {
    legit_form_loads(ConfigRule::LayoutBaseBufferNeedsACompactingWarehouse)
}

#[test]
fn table_of_the_exported_files_takes_no_such_setting_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::TableOfTheExportedFilesTakesNoSuchSetting)
}

#[test]
fn table_of_the_exported_files_takes_no_such_setting_legit_form_loads() {
    legit_form_loads(ConfigRule::TableOfTheExportedFilesTakesNoSuchSetting)
}

#[test]
fn snowflake_cdc_base_needs_a_baseline_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::SnowflakeCdcBaseNeedsABaseline)
}

#[test]
fn snowflake_cdc_base_needs_a_baseline_legit_form_loads() {
    legit_form_loads(ConfigRule::SnowflakeCdcBaseNeedsABaseline)
}

#[test]
fn snowflake_connection_names_a_cli_login_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::SnowflakeConnectionNamesACliLogin)
}

#[test]
fn snowflake_connection_names_a_cli_login_legit_form_loads() {
    legit_form_loads(ConfigRule::SnowflakeConnectionNamesACliLogin)
}

#[test]
fn chunk_size_past_i64_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::ChunkSizePastI64)
}

#[test]
fn chunk_size_past_i64_legit_form_loads() {
    legit_form_loads(ConfigRule::ChunkSizePastI64)
}

#[test]
fn cdc_rollover_zero_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::CdcRolloverZero)
}

#[test]
fn cdc_rollover_zero_legit_form_loads() {
    legit_form_loads(ConfigRule::CdcRolloverZero)
}

#[test]
fn source_page_size_zero_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::SourcePageSizeZero)
}

#[test]
fn source_page_size_zero_legit_form_loads() {
    legit_form_loads(ConfigRule::SourcePageSizeZero)
}

#[test]
fn quality_null_ratio_outside_unit_interval_is_refused_by_its_rule() {
    refused_by_its_rule(ConfigRule::QualityNullRatioOutsideUnitInterval)
}

#[test]
fn quality_null_ratio_outside_unit_interval_legit_form_loads() {
    legit_form_loads(ConfigRule::QualityNullRatioOutsideUnitInterval)
}

// @generated end
