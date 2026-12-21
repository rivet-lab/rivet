//! The one body of the generated fail-loud cells of docs/fail-loud-matrix.yaml (`dev/pytools/fail_loud_matrix.py`).

use rivet::config::SourceType;
use rivet_core::facade::error::{ErrorKind, ExitClass, classify_exit, code_of, coded, codes};

/// The exit class a stop of `kind` takes when its code owes a fail-loud row, `None` for a kind that owes none.
pub(super) fn owed_exit_class(kind: ErrorKind) -> Option<ExitClass> {
    match kind {
        ErrorKind::Refusal => Some(ExitClass::Refusal),
        ErrorKind::Integrity => Some(ExitClass::DataIntegrity),
        ErrorKind::Internal => Some(ExitClass::Internal),
        ErrorKind::Usage | ErrorKind::Environment(_) | ErrorKind::Busy | ErrorKind::Transient => {
            None
        }
    }
}

/// A stop carrying `id`, wrapped by the export context of `engine`, reads back as `id` and exits by the class its kind names, never 0.
fn fail_loud(id: &str, engine: SourceType) {
    let code = codes::ALL
        .iter()
        .copied()
        .find(|c| c.id == id)
        .expect("the row names a registered code");
    let want = owed_exit_class(code.kind).expect("the row's kind owes a fail-loud row");
    let err = coded(code, "fail-loud cell probe")
        .context(format!("export 't' on a {} source", engine.key_name()));
    assert_eq!(code_of(&err), Some(code), "{id} on {engine:?}");
    assert_eq!(classify_exit(&err), want.code(), "{id} on {engine:?}");
    assert_ne!(want.code(), 0, "{id} on {engine:?}");
    assert!(!code.action.trim().is_empty(), "{id} names no action");
}

// @generated begin: RIVET_FAIL_LOUD_MATRIX_WRITE=1 cargo test --test offline_suite fail_loud_matrix

#[test]
fn source_cursor_finer_than_microsecond_is_loud_on_postgres() {
    fail_loud(
        "RIVET_SOURCE_CURSOR_FINER_THAN_MICROSECOND",
        SourceType::Postgres,
    )
}

#[test]
fn source_cursor_finer_than_microsecond_is_loud_on_mysql() {
    fail_loud(
        "RIVET_SOURCE_CURSOR_FINER_THAN_MICROSECOND",
        SourceType::Mysql,
    )
}

#[test]
fn source_cursor_finer_than_microsecond_is_loud_on_mssql() {
    fail_loud(
        "RIVET_SOURCE_CURSOR_FINER_THAN_MICROSECOND",
        SourceType::Mssql,
    )
}

#[test]
fn source_cursor_finer_than_microsecond_is_loud_on_oracle() {
    fail_loud(
        "RIVET_SOURCE_CURSOR_FINER_THAN_MICROSECOND",
        SourceType::Oracle,
    )
}

#[test]
fn source_cursor_finer_than_microsecond_is_loud_on_mongo() {
    fail_loud(
        "RIVET_SOURCE_CURSOR_FINER_THAN_MICROSECOND",
        SourceType::Mongo,
    )
}

#[test]
fn source_cdc_foreign_checkpoint_is_loud_on_postgres() {
    fail_loud("RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT", SourceType::Postgres)
}

#[test]
fn source_cdc_foreign_checkpoint_is_loud_on_mysql() {
    fail_loud("RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT", SourceType::Mysql)
}

#[test]
fn source_cdc_foreign_checkpoint_is_loud_on_mssql() {
    fail_loud("RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT", SourceType::Mssql)
}

#[test]
fn source_cdc_foreign_checkpoint_is_loud_on_oracle() {
    fail_loud("RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT", SourceType::Oracle)
}

#[test]
fn source_cdc_foreign_checkpoint_is_loud_on_mongo() {
    fail_loud("RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT", SourceType::Mongo)
}

#[test]
fn source_cdc_checkpoint_shared_is_loud_on_postgres() {
    fail_loud("RIVET_SOURCE_CDC_CHECKPOINT_SHARED", SourceType::Postgres)
}

#[test]
fn source_cdc_checkpoint_shared_is_loud_on_mysql() {
    fail_loud("RIVET_SOURCE_CDC_CHECKPOINT_SHARED", SourceType::Mysql)
}

#[test]
fn source_cdc_checkpoint_shared_is_loud_on_mssql() {
    fail_loud("RIVET_SOURCE_CDC_CHECKPOINT_SHARED", SourceType::Mssql)
}

#[test]
fn source_cdc_checkpoint_shared_is_loud_on_oracle() {
    fail_loud("RIVET_SOURCE_CDC_CHECKPOINT_SHARED", SourceType::Oracle)
}

#[test]
fn source_cdc_checkpoint_shared_is_loud_on_mongo() {
    fail_loud("RIVET_SOURCE_CDC_CHECKPOINT_SHARED", SourceType::Mongo)
}

#[test]
fn source_cdc_checkpoint_invalid_is_loud_on_postgres() {
    fail_loud("RIVET_SOURCE_CDC_CHECKPOINT_INVALID", SourceType::Postgres)
}

#[test]
fn source_cdc_checkpoint_invalid_is_loud_on_mysql() {
    fail_loud("RIVET_SOURCE_CDC_CHECKPOINT_INVALID", SourceType::Mysql)
}

#[test]
fn source_cdc_checkpoint_invalid_is_loud_on_mssql() {
    fail_loud("RIVET_SOURCE_CDC_CHECKPOINT_INVALID", SourceType::Mssql)
}

#[test]
fn source_cdc_checkpoint_invalid_is_loud_on_oracle() {
    fail_loud("RIVET_SOURCE_CDC_CHECKPOINT_INVALID", SourceType::Oracle)
}

#[test]
fn source_cdc_checkpoint_invalid_is_loud_on_mongo() {
    fail_loud("RIVET_SOURCE_CDC_CHECKPOINT_INVALID", SourceType::Mongo)
}

#[test]
fn source_cdc_log_gap_is_loud_on_postgres() {
    fail_loud("RIVET_SOURCE_CDC_LOG_GAP", SourceType::Postgres)
}

#[test]
fn source_cdc_log_gap_is_loud_on_mysql() {
    fail_loud("RIVET_SOURCE_CDC_LOG_GAP", SourceType::Mysql)
}

#[test]
fn source_cdc_log_gap_is_loud_on_mssql() {
    fail_loud("RIVET_SOURCE_CDC_LOG_GAP", SourceType::Mssql)
}

#[test]
fn source_cdc_log_gap_is_loud_on_oracle() {
    fail_loud("RIVET_SOURCE_CDC_LOG_GAP", SourceType::Oracle)
}

#[test]
fn source_cdc_log_gap_is_loud_on_mongo() {
    fail_loud("RIVET_SOURCE_CDC_LOG_GAP", SourceType::Mongo)
}

#[test]
fn source_cdc_truncated_is_loud_on_postgres() {
    fail_loud("RIVET_SOURCE_CDC_TRUNCATED", SourceType::Postgres)
}

#[test]
fn source_cdc_truncated_is_loud_on_mysql() {
    fail_loud("RIVET_SOURCE_CDC_TRUNCATED", SourceType::Mysql)
}

#[test]
fn source_cdc_truncated_is_loud_on_mssql() {
    fail_loud("RIVET_SOURCE_CDC_TRUNCATED", SourceType::Mssql)
}

#[test]
fn source_cdc_truncated_is_loud_on_oracle() {
    fail_loud("RIVET_SOURCE_CDC_TRUNCATED", SourceType::Oracle)
}

#[test]
fn source_cdc_truncated_is_loud_on_mongo() {
    fail_loud("RIVET_SOURCE_CDC_TRUNCATED", SourceType::Mongo)
}

#[test]
fn source_cdc_undecodable_is_loud_on_postgres() {
    fail_loud("RIVET_SOURCE_CDC_UNDECODABLE", SourceType::Postgres)
}

#[test]
fn source_cdc_undecodable_is_loud_on_mysql() {
    fail_loud("RIVET_SOURCE_CDC_UNDECODABLE", SourceType::Mysql)
}

#[test]
fn source_cdc_undecodable_is_loud_on_mssql() {
    fail_loud("RIVET_SOURCE_CDC_UNDECODABLE", SourceType::Mssql)
}

#[test]
fn source_cdc_undecodable_is_loud_on_oracle() {
    fail_loud("RIVET_SOURCE_CDC_UNDECODABLE", SourceType::Oracle)
}

#[test]
fn source_cdc_undecodable_is_loud_on_mongo() {
    fail_loud("RIVET_SOURCE_CDC_UNDECODABLE", SourceType::Mongo)
}

#[test]
fn source_cdc_cell_unsupported_is_loud_on_postgres() {
    fail_loud("RIVET_SOURCE_CDC_CELL_UNSUPPORTED", SourceType::Postgres)
}

#[test]
fn source_cdc_cell_unsupported_is_loud_on_mysql() {
    fail_loud("RIVET_SOURCE_CDC_CELL_UNSUPPORTED", SourceType::Mysql)
}

#[test]
fn source_cdc_cell_unsupported_is_loud_on_mssql() {
    fail_loud("RIVET_SOURCE_CDC_CELL_UNSUPPORTED", SourceType::Mssql)
}

#[test]
fn source_cdc_cell_unsupported_is_loud_on_oracle() {
    fail_loud("RIVET_SOURCE_CDC_CELL_UNSUPPORTED", SourceType::Oracle)
}

#[test]
fn source_cdc_cell_unsupported_is_loud_on_mongo() {
    fail_loud("RIVET_SOURCE_CDC_CELL_UNSUPPORTED", SourceType::Mongo)
}

#[test]
fn source_value_unrepresentable_is_loud_on_postgres() {
    fail_loud("RIVET_SOURCE_VALUE_UNREPRESENTABLE", SourceType::Postgres)
}

#[test]
fn source_value_unrepresentable_is_loud_on_mysql() {
    fail_loud("RIVET_SOURCE_VALUE_UNREPRESENTABLE", SourceType::Mysql)
}

#[test]
fn source_value_unrepresentable_is_loud_on_mssql() {
    fail_loud("RIVET_SOURCE_VALUE_UNREPRESENTABLE", SourceType::Mssql)
}

#[test]
fn source_value_unrepresentable_is_loud_on_oracle() {
    fail_loud("RIVET_SOURCE_VALUE_UNREPRESENTABLE", SourceType::Oracle)
}

#[test]
fn source_value_unrepresentable_is_loud_on_mongo() {
    fail_loud("RIVET_SOURCE_VALUE_UNREPRESENTABLE", SourceType::Mongo)
}

#[test]
fn source_probe_unreadable_is_loud_on_postgres() {
    fail_loud("RIVET_SOURCE_PROBE_UNREADABLE", SourceType::Postgres)
}

#[test]
fn source_probe_unreadable_is_loud_on_mysql() {
    fail_loud("RIVET_SOURCE_PROBE_UNREADABLE", SourceType::Mysql)
}

#[test]
fn source_probe_unreadable_is_loud_on_mssql() {
    fail_loud("RIVET_SOURCE_PROBE_UNREADABLE", SourceType::Mssql)
}

#[test]
fn source_probe_unreadable_is_loud_on_oracle() {
    fail_loud("RIVET_SOURCE_PROBE_UNREADABLE", SourceType::Oracle)
}

#[test]
fn source_probe_unreadable_is_loud_on_mongo() {
    fail_loud("RIVET_SOURCE_PROBE_UNREADABLE", SourceType::Mongo)
}

#[test]
fn state_url_leaves_state_behind_is_loud_on_postgres() {
    fail_loud("RIVET_STATE_URL_LEAVES_STATE_BEHIND", SourceType::Postgres)
}

#[test]
fn state_url_leaves_state_behind_is_loud_on_mysql() {
    fail_loud("RIVET_STATE_URL_LEAVES_STATE_BEHIND", SourceType::Mysql)
}

#[test]
fn state_url_leaves_state_behind_is_loud_on_mssql() {
    fail_loud("RIVET_STATE_URL_LEAVES_STATE_BEHIND", SourceType::Mssql)
}

#[test]
fn state_url_leaves_state_behind_is_loud_on_oracle() {
    fail_loud("RIVET_STATE_URL_LEAVES_STATE_BEHIND", SourceType::Oracle)
}

#[test]
fn state_url_leaves_state_behind_is_loud_on_mongo() {
    fail_loud("RIVET_STATE_URL_LEAVES_STATE_BEHIND", SourceType::Mongo)
}

#[test]
fn source_session_time_zone_not_applied_is_loud_on_postgres() {
    fail_loud(
        "RIVET_SOURCE_SESSION_TIME_ZONE_NOT_APPLIED",
        SourceType::Postgres,
    )
}

#[test]
fn source_session_time_zone_not_applied_is_loud_on_mysql() {
    fail_loud(
        "RIVET_SOURCE_SESSION_TIME_ZONE_NOT_APPLIED",
        SourceType::Mysql,
    )
}

#[test]
fn source_session_time_zone_not_applied_is_loud_on_mssql() {
    fail_loud(
        "RIVET_SOURCE_SESSION_TIME_ZONE_NOT_APPLIED",
        SourceType::Mssql,
    )
}

#[test]
fn source_session_time_zone_not_applied_is_loud_on_oracle() {
    fail_loud(
        "RIVET_SOURCE_SESSION_TIME_ZONE_NOT_APPLIED",
        SourceType::Oracle,
    )
}

#[test]
fn source_session_time_zone_not_applied_is_loud_on_mongo() {
    fail_loud(
        "RIVET_SOURCE_SESSION_TIME_ZONE_NOT_APPLIED",
        SourceType::Mongo,
    )
}

#[test]
fn state_url_tls_required_is_loud_on_postgres() {
    fail_loud("RIVET_STATE_URL_TLS_REQUIRED", SourceType::Postgres)
}

#[test]
fn state_url_tls_required_is_loud_on_mysql() {
    fail_loud("RIVET_STATE_URL_TLS_REQUIRED", SourceType::Mysql)
}

#[test]
fn state_url_tls_required_is_loud_on_mssql() {
    fail_loud("RIVET_STATE_URL_TLS_REQUIRED", SourceType::Mssql)
}

#[test]
fn state_url_tls_required_is_loud_on_oracle() {
    fail_loud("RIVET_STATE_URL_TLS_REQUIRED", SourceType::Oracle)
}

#[test]
fn state_url_tls_required_is_loud_on_mongo() {
    fail_loud("RIVET_STATE_URL_TLS_REQUIRED", SourceType::Mongo)
}

#[test]
fn state_schema_newer_is_loud_on_postgres() {
    fail_loud("RIVET_STATE_SCHEMA_NEWER", SourceType::Postgres)
}

#[test]
fn state_schema_newer_is_loud_on_mysql() {
    fail_loud("RIVET_STATE_SCHEMA_NEWER", SourceType::Mysql)
}

#[test]
fn state_schema_newer_is_loud_on_mssql() {
    fail_loud("RIVET_STATE_SCHEMA_NEWER", SourceType::Mssql)
}

#[test]
fn state_schema_newer_is_loud_on_oracle() {
    fail_loud("RIVET_STATE_SCHEMA_NEWER", SourceType::Oracle)
}

#[test]
fn state_schema_newer_is_loud_on_mongo() {
    fail_loud("RIVET_STATE_SCHEMA_NEWER", SourceType::Mongo)
}

#[test]
fn state_cursor_owner_mismatch_is_loud_on_postgres() {
    fail_loud("RIVET_STATE_CURSOR_OWNER_MISMATCH", SourceType::Postgres)
}

#[test]
fn state_cursor_owner_mismatch_is_loud_on_mysql() {
    fail_loud("RIVET_STATE_CURSOR_OWNER_MISMATCH", SourceType::Mysql)
}

#[test]
fn state_cursor_owner_mismatch_is_loud_on_mssql() {
    fail_loud("RIVET_STATE_CURSOR_OWNER_MISMATCH", SourceType::Mssql)
}

#[test]
fn state_cursor_owner_mismatch_is_loud_on_oracle() {
    fail_loud("RIVET_STATE_CURSOR_OWNER_MISMATCH", SourceType::Oracle)
}

#[test]
fn state_cursor_owner_mismatch_is_loud_on_mongo() {
    fail_loud("RIVET_STATE_CURSOR_OWNER_MISMATCH", SourceType::Mongo)
}

#[test]
fn state_cursor_incomparable_is_loud_on_postgres() {
    fail_loud("RIVET_STATE_CURSOR_INCOMPARABLE", SourceType::Postgres)
}

#[test]
fn state_cursor_incomparable_is_loud_on_mysql() {
    fail_loud("RIVET_STATE_CURSOR_INCOMPARABLE", SourceType::Mysql)
}

#[test]
fn state_cursor_incomparable_is_loud_on_mssql() {
    fail_loud("RIVET_STATE_CURSOR_INCOMPARABLE", SourceType::Mssql)
}

#[test]
fn state_cursor_incomparable_is_loud_on_oracle() {
    fail_loud("RIVET_STATE_CURSOR_INCOMPARABLE", SourceType::Oracle)
}

#[test]
fn state_cursor_incomparable_is_loud_on_mongo() {
    fail_loud("RIVET_STATE_CURSOR_INCOMPARABLE", SourceType::Mongo)
}

#[test]
fn state_cursor_past_manifest_is_loud_on_postgres() {
    fail_loud("RIVET_STATE_CURSOR_PAST_MANIFEST", SourceType::Postgres)
}

#[test]
fn state_cursor_past_manifest_is_loud_on_mysql() {
    fail_loud("RIVET_STATE_CURSOR_PAST_MANIFEST", SourceType::Mysql)
}

#[test]
fn state_cursor_past_manifest_is_loud_on_mssql() {
    fail_loud("RIVET_STATE_CURSOR_PAST_MANIFEST", SourceType::Mssql)
}

#[test]
fn state_cursor_past_manifest_is_loud_on_oracle() {
    fail_loud("RIVET_STATE_CURSOR_PAST_MANIFEST", SourceType::Oracle)
}

#[test]
fn state_cursor_past_manifest_is_loud_on_mongo() {
    fail_loud("RIVET_STATE_CURSOR_PAST_MANIFEST", SourceType::Mongo)
}

#[test]
fn state_cursor_stream_mismatch_is_loud_on_postgres() {
    fail_loud("RIVET_STATE_CURSOR_STREAM_MISMATCH", SourceType::Postgres)
}

#[test]
fn state_cursor_stream_mismatch_is_loud_on_mysql() {
    fail_loud("RIVET_STATE_CURSOR_STREAM_MISMATCH", SourceType::Mysql)
}

#[test]
fn state_cursor_stream_mismatch_is_loud_on_mssql() {
    fail_loud("RIVET_STATE_CURSOR_STREAM_MISMATCH", SourceType::Mssql)
}

#[test]
fn state_cursor_stream_mismatch_is_loud_on_oracle() {
    fail_loud("RIVET_STATE_CURSOR_STREAM_MISMATCH", SourceType::Oracle)
}

#[test]
fn state_cursor_stream_mismatch_is_loud_on_mongo() {
    fail_loud("RIVET_STATE_CURSOR_STREAM_MISMATCH", SourceType::Mongo)
}

#[test]
fn state_cursor_destination_mismatch_is_loud_on_postgres() {
    fail_loud(
        "RIVET_STATE_CURSOR_DESTINATION_MISMATCH",
        SourceType::Postgres,
    )
}

#[test]
fn state_cursor_destination_mismatch_is_loud_on_mysql() {
    fail_loud("RIVET_STATE_CURSOR_DESTINATION_MISMATCH", SourceType::Mysql)
}

#[test]
fn state_cursor_destination_mismatch_is_loud_on_mssql() {
    fail_loud("RIVET_STATE_CURSOR_DESTINATION_MISMATCH", SourceType::Mssql)
}

#[test]
fn state_cursor_destination_mismatch_is_loud_on_oracle() {
    fail_loud(
        "RIVET_STATE_CURSOR_DESTINATION_MISMATCH",
        SourceType::Oracle,
    )
}

#[test]
fn state_cursor_destination_mismatch_is_loud_on_mongo() {
    fail_loud("RIVET_STATE_CURSOR_DESTINATION_MISMATCH", SourceType::Mongo)
}

#[test]
fn state_cursor_source_respelled_is_loud_on_postgres() {
    fail_loud("RIVET_STATE_CURSOR_SOURCE_RESPELLED", SourceType::Postgres)
}

#[test]
fn state_cursor_source_respelled_is_loud_on_mysql() {
    fail_loud("RIVET_STATE_CURSOR_SOURCE_RESPELLED", SourceType::Mysql)
}

#[test]
fn state_cursor_source_respelled_is_loud_on_mssql() {
    fail_loud("RIVET_STATE_CURSOR_SOURCE_RESPELLED", SourceType::Mssql)
}

#[test]
fn state_cursor_source_respelled_is_loud_on_oracle() {
    fail_loud("RIVET_STATE_CURSOR_SOURCE_RESPELLED", SourceType::Oracle)
}

#[test]
fn state_cursor_source_respelled_is_loud_on_mongo() {
    fail_loud("RIVET_STATE_CURSOR_SOURCE_RESPELLED", SourceType::Mongo)
}

#[test]
fn state_interrupted_run_owner_mismatch_is_loud_on_postgres() {
    fail_loud(
        "RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH",
        SourceType::Postgres,
    )
}

#[test]
fn state_interrupted_run_owner_mismatch_is_loud_on_mysql() {
    fail_loud(
        "RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH",
        SourceType::Mysql,
    )
}

#[test]
fn state_interrupted_run_owner_mismatch_is_loud_on_mssql() {
    fail_loud(
        "RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH",
        SourceType::Mssql,
    )
}

#[test]
fn state_interrupted_run_owner_mismatch_is_loud_on_oracle() {
    fail_loud(
        "RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH",
        SourceType::Oracle,
    )
}

#[test]
fn state_interrupted_run_owner_mismatch_is_loud_on_mongo() {
    fail_loud(
        "RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH",
        SourceType::Mongo,
    )
}

#[test]
fn state_cdc_table_rejoined_is_loud_on_postgres() {
    fail_loud("RIVET_STATE_CDC_TABLE_REJOINED", SourceType::Postgres)
}

#[test]
fn state_cdc_table_rejoined_is_loud_on_mysql() {
    fail_loud("RIVET_STATE_CDC_TABLE_REJOINED", SourceType::Mysql)
}

#[test]
fn state_cdc_table_rejoined_is_loud_on_mssql() {
    fail_loud("RIVET_STATE_CDC_TABLE_REJOINED", SourceType::Mssql)
}

#[test]
fn state_cdc_table_rejoined_is_loud_on_oracle() {
    fail_loud("RIVET_STATE_CDC_TABLE_REJOINED", SourceType::Oracle)
}

#[test]
fn state_cdc_table_rejoined_is_loud_on_mongo() {
    fail_loud("RIVET_STATE_CDC_TABLE_REJOINED", SourceType::Mongo)
}

#[test]
fn state_chunk_run_owner_unknown_is_loud_on_postgres() {
    fail_loud("RIVET_STATE_CHUNK_RUN_OWNER_UNKNOWN", SourceType::Postgres)
}

#[test]
fn state_chunk_run_owner_unknown_is_loud_on_mysql() {
    fail_loud("RIVET_STATE_CHUNK_RUN_OWNER_UNKNOWN", SourceType::Mysql)
}

#[test]
fn state_chunk_run_owner_unknown_is_loud_on_mssql() {
    fail_loud("RIVET_STATE_CHUNK_RUN_OWNER_UNKNOWN", SourceType::Mssql)
}

#[test]
fn state_chunk_run_owner_unknown_is_loud_on_oracle() {
    fail_loud("RIVET_STATE_CHUNK_RUN_OWNER_UNKNOWN", SourceType::Oracle)
}

#[test]
fn state_chunk_run_owner_unknown_is_loud_on_mongo() {
    fail_loud("RIVET_STATE_CHUNK_RUN_OWNER_UNKNOWN", SourceType::Mongo)
}

#[test]
fn state_chunk_run_superseded_is_loud_on_postgres() {
    fail_loud("RIVET_STATE_CHUNK_RUN_SUPERSEDED", SourceType::Postgres)
}

#[test]
fn state_chunk_run_superseded_is_loud_on_mysql() {
    fail_loud("RIVET_STATE_CHUNK_RUN_SUPERSEDED", SourceType::Mysql)
}

#[test]
fn state_chunk_run_superseded_is_loud_on_mssql() {
    fail_loud("RIVET_STATE_CHUNK_RUN_SUPERSEDED", SourceType::Mssql)
}

#[test]
fn state_chunk_run_superseded_is_loud_on_oracle() {
    fail_loud("RIVET_STATE_CHUNK_RUN_SUPERSEDED", SourceType::Oracle)
}

#[test]
fn state_chunk_run_superseded_is_loud_on_mongo() {
    fail_loud("RIVET_STATE_CHUNK_RUN_SUPERSEDED", SourceType::Mongo)
}

#[test]
fn state_keyset_sequential_anchor_unfinished_is_loud_on_postgres() {
    fail_loud(
        "RIVET_STATE_KEYSET_SEQUENTIAL_ANCHOR_UNFINISHED",
        SourceType::Postgres,
    )
}

#[test]
fn state_keyset_sequential_anchor_unfinished_is_loud_on_mysql() {
    fail_loud(
        "RIVET_STATE_KEYSET_SEQUENTIAL_ANCHOR_UNFINISHED",
        SourceType::Mysql,
    )
}

#[test]
fn state_keyset_sequential_anchor_unfinished_is_loud_on_mssql() {
    fail_loud(
        "RIVET_STATE_KEYSET_SEQUENTIAL_ANCHOR_UNFINISHED",
        SourceType::Mssql,
    )
}

#[test]
fn state_keyset_sequential_anchor_unfinished_is_loud_on_oracle() {
    fail_loud(
        "RIVET_STATE_KEYSET_SEQUENTIAL_ANCHOR_UNFINISHED",
        SourceType::Oracle,
    )
}

#[test]
fn state_keyset_sequential_anchor_unfinished_is_loud_on_mongo() {
    fail_loud(
        "RIVET_STATE_KEYSET_SEQUENTIAL_ANCHOR_UNFINISHED",
        SourceType::Mongo,
    )
}

#[test]
fn state_chunk_checkpoint_gone_is_loud_on_postgres() {
    fail_loud("RIVET_STATE_CHUNK_CHECKPOINT_GONE", SourceType::Postgres)
}

#[test]
fn state_chunk_checkpoint_gone_is_loud_on_mysql() {
    fail_loud("RIVET_STATE_CHUNK_CHECKPOINT_GONE", SourceType::Mysql)
}

#[test]
fn state_chunk_checkpoint_gone_is_loud_on_mssql() {
    fail_loud("RIVET_STATE_CHUNK_CHECKPOINT_GONE", SourceType::Mssql)
}

#[test]
fn state_chunk_checkpoint_gone_is_loud_on_oracle() {
    fail_loud("RIVET_STATE_CHUNK_CHECKPOINT_GONE", SourceType::Oracle)
}

#[test]
fn state_chunk_checkpoint_gone_is_loud_on_mongo() {
    fail_loud("RIVET_STATE_CHUNK_CHECKPOINT_GONE", SourceType::Mongo)
}

#[test]
fn state_chunk_plan_changed_is_loud_on_postgres() {
    fail_loud("RIVET_STATE_CHUNK_PLAN_CHANGED", SourceType::Postgres)
}

#[test]
fn state_chunk_plan_changed_is_loud_on_mysql() {
    fail_loud("RIVET_STATE_CHUNK_PLAN_CHANGED", SourceType::Mysql)
}

#[test]
fn state_chunk_plan_changed_is_loud_on_mssql() {
    fail_loud("RIVET_STATE_CHUNK_PLAN_CHANGED", SourceType::Mssql)
}

#[test]
fn state_chunk_plan_changed_is_loud_on_oracle() {
    fail_loud("RIVET_STATE_CHUNK_PLAN_CHANGED", SourceType::Oracle)
}

#[test]
fn state_chunk_plan_changed_is_loud_on_mongo() {
    fail_loud("RIVET_STATE_CHUNK_PLAN_CHANGED", SourceType::Mongo)
}

#[test]
fn state_run_shape_changed_is_loud_on_postgres() {
    fail_loud("RIVET_STATE_RUN_SHAPE_CHANGED", SourceType::Postgres)
}

#[test]
fn state_run_shape_changed_is_loud_on_mysql() {
    fail_loud("RIVET_STATE_RUN_SHAPE_CHANGED", SourceType::Mysql)
}

#[test]
fn state_run_shape_changed_is_loud_on_mssql() {
    fail_loud("RIVET_STATE_RUN_SHAPE_CHANGED", SourceType::Mssql)
}

#[test]
fn state_run_shape_changed_is_loud_on_oracle() {
    fail_loud("RIVET_STATE_RUN_SHAPE_CHANGED", SourceType::Oracle)
}

#[test]
fn state_run_shape_changed_is_loud_on_mongo() {
    fail_loud("RIVET_STATE_RUN_SHAPE_CHANGED", SourceType::Mongo)
}

#[test]
fn state_chunk_windows_broken_is_loud_on_postgres() {
    fail_loud("RIVET_STATE_CHUNK_WINDOWS_BROKEN", SourceType::Postgres)
}

#[test]
fn state_chunk_windows_broken_is_loud_on_mysql() {
    fail_loud("RIVET_STATE_CHUNK_WINDOWS_BROKEN", SourceType::Mysql)
}

#[test]
fn state_chunk_windows_broken_is_loud_on_mssql() {
    fail_loud("RIVET_STATE_CHUNK_WINDOWS_BROKEN", SourceType::Mssql)
}

#[test]
fn state_chunk_windows_broken_is_loud_on_oracle() {
    fail_loud("RIVET_STATE_CHUNK_WINDOWS_BROKEN", SourceType::Oracle)
}

#[test]
fn state_chunk_windows_broken_is_loud_on_mongo() {
    fail_loud("RIVET_STATE_CHUNK_WINDOWS_BROKEN", SourceType::Mongo)
}

#[test]
fn dest_relative_path_moved_is_loud_on_postgres() {
    fail_loud("RIVET_DEST_RELATIVE_PATH_MOVED", SourceType::Postgres)
}

#[test]
fn dest_relative_path_moved_is_loud_on_mysql() {
    fail_loud("RIVET_DEST_RELATIVE_PATH_MOVED", SourceType::Mysql)
}

#[test]
fn dest_relative_path_moved_is_loud_on_mssql() {
    fail_loud("RIVET_DEST_RELATIVE_PATH_MOVED", SourceType::Mssql)
}

#[test]
fn dest_relative_path_moved_is_loud_on_oracle() {
    fail_loud("RIVET_DEST_RELATIVE_PATH_MOVED", SourceType::Oracle)
}

#[test]
fn dest_relative_path_moved_is_loud_on_mongo() {
    fail_loud("RIVET_DEST_RELATIVE_PATH_MOVED", SourceType::Mongo)
}

#[test]
fn dest_already_complete_is_loud_on_postgres() {
    fail_loud("RIVET_DEST_ALREADY_COMPLETE", SourceType::Postgres)
}

#[test]
fn dest_already_complete_is_loud_on_mysql() {
    fail_loud("RIVET_DEST_ALREADY_COMPLETE", SourceType::Mysql)
}

#[test]
fn dest_already_complete_is_loud_on_mssql() {
    fail_loud("RIVET_DEST_ALREADY_COMPLETE", SourceType::Mssql)
}

#[test]
fn dest_already_complete_is_loud_on_oracle() {
    fail_loud("RIVET_DEST_ALREADY_COMPLETE", SourceType::Oracle)
}

#[test]
fn dest_already_complete_is_loud_on_mongo() {
    fail_loud("RIVET_DEST_ALREADY_COMPLETE", SourceType::Mongo)
}

#[test]
fn load_value_out_of_target_range_is_loud_on_postgres() {
    fail_loud("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE", SourceType::Postgres)
}

#[test]
fn load_value_out_of_target_range_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE", SourceType::Mysql)
}

#[test]
fn load_value_out_of_target_range_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE", SourceType::Mssql)
}

#[test]
fn load_value_out_of_target_range_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE", SourceType::Oracle)
}

#[test]
fn load_value_out_of_target_range_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE", SourceType::Mongo)
}

#[test]
fn load_count_mismatch_is_loud_on_postgres() {
    fail_loud("RIVET_LOAD_COUNT_MISMATCH", SourceType::Postgres)
}

#[test]
fn load_count_mismatch_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_COUNT_MISMATCH", SourceType::Mysql)
}

#[test]
fn load_count_mismatch_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_COUNT_MISMATCH", SourceType::Mssql)
}

#[test]
fn load_count_mismatch_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_COUNT_MISMATCH", SourceType::Oracle)
}

#[test]
fn load_count_mismatch_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_COUNT_MISMATCH", SourceType::Mongo)
}

#[test]
fn load_lease_lost_during_write_is_loud_on_postgres() {
    fail_loud("RIVET_LOAD_LEASE_LOST_DURING_WRITE", SourceType::Postgres)
}

#[test]
fn load_lease_lost_during_write_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_LEASE_LOST_DURING_WRITE", SourceType::Mysql)
}

#[test]
fn load_lease_lost_during_write_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_LEASE_LOST_DURING_WRITE", SourceType::Mssql)
}

#[test]
fn load_lease_lost_during_write_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_LEASE_LOST_DURING_WRITE", SourceType::Oracle)
}

#[test]
fn load_lease_lost_during_write_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_LEASE_LOST_DURING_WRITE", SourceType::Mongo)
}

#[test]
fn load_adoption_column_mismatch_is_loud_on_postgres() {
    fail_loud("RIVET_LOAD_ADOPTION_COLUMN_MISMATCH", SourceType::Postgres)
}

#[test]
fn load_adoption_column_mismatch_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_ADOPTION_COLUMN_MISMATCH", SourceType::Mysql)
}

#[test]
fn load_adoption_column_mismatch_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_ADOPTION_COLUMN_MISMATCH", SourceType::Mssql)
}

#[test]
fn load_adoption_column_mismatch_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_ADOPTION_COLUMN_MISMATCH", SourceType::Oracle)
}

#[test]
fn load_adoption_column_mismatch_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_ADOPTION_COLUMN_MISMATCH", SourceType::Mongo)
}

#[test]
fn load_target_not_rivets_is_loud_on_postgres() {
    fail_loud("RIVET_LOAD_TARGET_NOT_RIVETS", SourceType::Postgres)
}

#[test]
fn load_target_not_rivets_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_TARGET_NOT_RIVETS", SourceType::Mysql)
}

#[test]
fn load_target_not_rivets_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_TARGET_NOT_RIVETS", SourceType::Mssql)
}

#[test]
fn load_target_not_rivets_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_TARGET_NOT_RIVETS", SourceType::Oracle)
}

#[test]
fn load_target_not_rivets_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_TARGET_NOT_RIVETS", SourceType::Mongo)
}

#[test]
fn load_key_column_lands_inexact_is_loud_on_postgres() {
    fail_loud("RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT", SourceType::Postgres)
}

#[test]
fn load_key_column_lands_inexact_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT", SourceType::Mysql)
}

#[test]
fn load_key_column_lands_inexact_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT", SourceType::Mssql)
}

#[test]
fn load_key_column_lands_inexact_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT", SourceType::Oracle)
}

#[test]
fn load_key_column_lands_inexact_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT", SourceType::Mongo)
}

#[test]
fn load_empty_run_unsupported_is_loud_on_postgres() {
    fail_loud("RIVET_LOAD_EMPTY_RUN_UNSUPPORTED", SourceType::Postgres)
}

#[test]
fn load_empty_run_unsupported_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_EMPTY_RUN_UNSUPPORTED", SourceType::Mysql)
}

#[test]
fn load_empty_run_unsupported_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_EMPTY_RUN_UNSUPPORTED", SourceType::Mssql)
}

#[test]
fn load_empty_run_unsupported_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_EMPTY_RUN_UNSUPPORTED", SourceType::Oracle)
}

#[test]
fn load_empty_run_unsupported_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_EMPTY_RUN_UNSUPPORTED", SourceType::Mongo)
}

#[test]
fn load_run_not_loadable_is_loud_on_postgres() {
    fail_loud("RIVET_LOAD_RUN_NOT_LOADABLE", SourceType::Postgres)
}

#[test]
fn load_run_not_loadable_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_RUN_NOT_LOADABLE", SourceType::Mysql)
}

#[test]
fn load_run_not_loadable_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_RUN_NOT_LOADABLE", SourceType::Mssql)
}

#[test]
fn load_run_not_loadable_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_RUN_NOT_LOADABLE", SourceType::Oracle)
}

#[test]
fn load_run_not_loadable_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_RUN_NOT_LOADABLE", SourceType::Mongo)
}

#[test]
fn load_staging_object_unsafe_is_loud_on_postgres() {
    fail_loud("RIVET_LOAD_STAGING_OBJECT_UNSAFE", SourceType::Postgres)
}

#[test]
fn load_staging_object_unsafe_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_STAGING_OBJECT_UNSAFE", SourceType::Mysql)
}

#[test]
fn load_staging_object_unsafe_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_STAGING_OBJECT_UNSAFE", SourceType::Mssql)
}

#[test]
fn load_staging_object_unsafe_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_STAGING_OBJECT_UNSAFE", SourceType::Oracle)
}

#[test]
fn load_staging_object_unsafe_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_STAGING_OBJECT_UNSAFE", SourceType::Mongo)
}

#[test]
fn load_sources_shared_is_loud_on_postgres() {
    fail_loud("RIVET_LOAD_SOURCES_SHARED", SourceType::Postgres)
}

#[test]
fn load_sources_shared_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_SOURCES_SHARED", SourceType::Mysql)
}

#[test]
fn load_sources_shared_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_SOURCES_SHARED", SourceType::Mssql)
}

#[test]
fn load_sources_shared_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_SOURCES_SHARED", SourceType::Oracle)
}

#[test]
fn load_sources_shared_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_SOURCES_SHARED", SourceType::Mongo)
}

#[test]
fn load_column_respelled_is_loud_on_postgres() {
    fail_loud("RIVET_LOAD_COLUMN_RESPELLED", SourceType::Postgres)
}

#[test]
fn load_column_respelled_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_COLUMN_RESPELLED", SourceType::Mysql)
}

#[test]
fn load_column_respelled_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_COLUMN_RESPELLED", SourceType::Mssql)
}

#[test]
fn load_column_respelled_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_COLUMN_RESPELLED", SourceType::Oracle)
}

#[test]
fn load_column_respelled_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_COLUMN_RESPELLED", SourceType::Mongo)
}

#[test]
fn load_column_unit_changed_is_loud_on_postgres() {
    fail_loud("RIVET_LOAD_COLUMN_UNIT_CHANGED", SourceType::Postgres)
}

#[test]
fn load_column_unit_changed_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_COLUMN_UNIT_CHANGED", SourceType::Mysql)
}

#[test]
fn load_column_unit_changed_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_COLUMN_UNIT_CHANGED", SourceType::Mssql)
}

#[test]
fn load_column_unit_changed_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_COLUMN_UNIT_CHANGED", SourceType::Oracle)
}

#[test]
fn load_column_unit_changed_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_COLUMN_UNIT_CHANGED", SourceType::Mongo)
}

#[test]
fn load_target_object_conflict_is_loud_on_postgres() {
    fail_loud("RIVET_LOAD_TARGET_OBJECT_CONFLICT", SourceType::Postgres)
}

#[test]
fn load_target_object_conflict_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_TARGET_OBJECT_CONFLICT", SourceType::Mysql)
}

#[test]
fn load_target_object_conflict_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_TARGET_OBJECT_CONFLICT", SourceType::Mssql)
}

#[test]
fn load_target_object_conflict_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_TARGET_OBJECT_CONFLICT", SourceType::Oracle)
}

#[test]
fn load_target_object_conflict_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_TARGET_OBJECT_CONFLICT", SourceType::Mongo)
}

#[test]
fn load_compact_base_missing_is_loud_on_postgres() {
    fail_loud("RIVET_LOAD_COMPACT_BASE_MISSING", SourceType::Postgres)
}

#[test]
fn load_compact_base_missing_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_COMPACT_BASE_MISSING", SourceType::Mysql)
}

#[test]
fn load_compact_base_missing_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_COMPACT_BASE_MISSING", SourceType::Mssql)
}

#[test]
fn load_compact_base_missing_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_COMPACT_BASE_MISSING", SourceType::Oracle)
}

#[test]
fn load_compact_base_missing_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_COMPACT_BASE_MISSING", SourceType::Mongo)
}

#[test]
fn load_changelog_partition_changed_is_loud_on_postgres() {
    fail_loud(
        "RIVET_LOAD_CHANGELOG_PARTITION_CHANGED",
        SourceType::Postgres,
    )
}

#[test]
fn load_changelog_partition_changed_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_CHANGELOG_PARTITION_CHANGED", SourceType::Mysql)
}

#[test]
fn load_changelog_partition_changed_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_CHANGELOG_PARTITION_CHANGED", SourceType::Mssql)
}

#[test]
fn load_changelog_partition_changed_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_CHANGELOG_PARTITION_CHANGED", SourceType::Oracle)
}

#[test]
fn load_changelog_partition_changed_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_CHANGELOG_PARTITION_CHANGED", SourceType::Mongo)
}

#[test]
fn load_buffer_not_compacted_is_loud_on_postgres() {
    fail_loud("RIVET_LOAD_BUFFER_NOT_COMPACTED", SourceType::Postgres)
}

#[test]
fn load_buffer_not_compacted_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_BUFFER_NOT_COMPACTED", SourceType::Mysql)
}

#[test]
fn load_buffer_not_compacted_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_BUFFER_NOT_COMPACTED", SourceType::Mssql)
}

#[test]
fn load_buffer_not_compacted_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_BUFFER_NOT_COMPACTED", SourceType::Oracle)
}

#[test]
fn load_buffer_not_compacted_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_BUFFER_NOT_COMPACTED", SourceType::Mongo)
}

#[test]
fn load_rebaseline_over_changes_is_loud_on_postgres() {
    fail_loud("RIVET_LOAD_REBASELINE_OVER_CHANGES", SourceType::Postgres)
}

#[test]
fn load_rebaseline_over_changes_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_REBASELINE_OVER_CHANGES", SourceType::Mysql)
}

#[test]
fn load_rebaseline_over_changes_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_REBASELINE_OVER_CHANGES", SourceType::Mssql)
}

#[test]
fn load_rebaseline_over_changes_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_REBASELINE_OVER_CHANGES", SourceType::Oracle)
}

#[test]
fn load_rebaseline_over_changes_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_REBASELINE_OVER_CHANGES", SourceType::Mongo)
}

#[test]
fn load_cdc_position_unorderable_is_loud_on_postgres() {
    fail_loud("RIVET_LOAD_CDC_POSITION_UNORDERABLE", SourceType::Postgres)
}

#[test]
fn load_cdc_position_unorderable_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_CDC_POSITION_UNORDERABLE", SourceType::Mysql)
}

#[test]
fn load_cdc_position_unorderable_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_CDC_POSITION_UNORDERABLE", SourceType::Mssql)
}

#[test]
fn load_cdc_position_unorderable_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_CDC_POSITION_UNORDERABLE", SourceType::Oracle)
}

#[test]
fn load_cdc_position_unorderable_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_CDC_POSITION_UNORDERABLE", SourceType::Mongo)
}

#[test]
fn load_manifest_inconsistent_is_loud_on_postgres() {
    fail_loud("RIVET_LOAD_MANIFEST_INCONSISTENT", SourceType::Postgres)
}

#[test]
fn load_manifest_inconsistent_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_MANIFEST_INCONSISTENT", SourceType::Mysql)
}

#[test]
fn load_manifest_inconsistent_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_MANIFEST_INCONSISTENT", SourceType::Mssql)
}

#[test]
fn load_manifest_inconsistent_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_MANIFEST_INCONSISTENT", SourceType::Oracle)
}

#[test]
fn load_manifest_inconsistent_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_MANIFEST_INCONSISTENT", SourceType::Mongo)
}

#[test]
fn load_source_file_mismatch_is_loud_on_postgres() {
    fail_loud("RIVET_LOAD_SOURCE_FILE_MISMATCH", SourceType::Postgres)
}

#[test]
fn load_source_file_mismatch_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_SOURCE_FILE_MISMATCH", SourceType::Mysql)
}

#[test]
fn load_source_file_mismatch_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_SOURCE_FILE_MISMATCH", SourceType::Mssql)
}

#[test]
fn load_source_file_mismatch_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_SOURCE_FILE_MISMATCH", SourceType::Oracle)
}

#[test]
fn load_source_file_mismatch_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_SOURCE_FILE_MISMATCH", SourceType::Mongo)
}

#[test]
fn load_copy_count_mismatch_is_loud_on_postgres() {
    fail_loud("RIVET_LOAD_COPY_COUNT_MISMATCH", SourceType::Postgres)
}

#[test]
fn load_copy_count_mismatch_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_COPY_COUNT_MISMATCH", SourceType::Mysql)
}

#[test]
fn load_copy_count_mismatch_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_COPY_COUNT_MISMATCH", SourceType::Mssql)
}

#[test]
fn load_copy_count_mismatch_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_COPY_COUNT_MISMATCH", SourceType::Oracle)
}

#[test]
fn load_copy_count_mismatch_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_COPY_COUNT_MISMATCH", SourceType::Mongo)
}

#[test]
fn load_warehouse_answer_unreadable_is_loud_on_postgres() {
    fail_loud(
        "RIVET_LOAD_WAREHOUSE_ANSWER_UNREADABLE",
        SourceType::Postgres,
    )
}

#[test]
fn load_warehouse_answer_unreadable_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_WAREHOUSE_ANSWER_UNREADABLE", SourceType::Mysql)
}

#[test]
fn load_warehouse_answer_unreadable_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_WAREHOUSE_ANSWER_UNREADABLE", SourceType::Mssql)
}

#[test]
fn load_warehouse_answer_unreadable_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_WAREHOUSE_ANSWER_UNREADABLE", SourceType::Oracle)
}

#[test]
fn load_warehouse_answer_unreadable_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_WAREHOUSE_ANSWER_UNREADABLE", SourceType::Mongo)
}

#[test]
fn internal_load_invariant_is_loud_on_postgres() {
    fail_loud("RIVET_INTERNAL_LOAD_INVARIANT", SourceType::Postgres)
}

#[test]
fn internal_load_invariant_is_loud_on_mysql() {
    fail_loud("RIVET_INTERNAL_LOAD_INVARIANT", SourceType::Mysql)
}

#[test]
fn internal_load_invariant_is_loud_on_mssql() {
    fail_loud("RIVET_INTERNAL_LOAD_INVARIANT", SourceType::Mssql)
}

#[test]
fn internal_load_invariant_is_loud_on_oracle() {
    fail_loud("RIVET_INTERNAL_LOAD_INVARIANT", SourceType::Oracle)
}

#[test]
fn internal_load_invariant_is_loud_on_mongo() {
    fail_loud("RIVET_INTERNAL_LOAD_INVARIANT", SourceType::Mongo)
}

#[test]
fn validate_failed_is_loud_on_postgres() {
    fail_loud("RIVET_VALIDATE_FAILED", SourceType::Postgres)
}

#[test]
fn validate_failed_is_loud_on_mysql() {
    fail_loud("RIVET_VALIDATE_FAILED", SourceType::Mysql)
}

#[test]
fn validate_failed_is_loud_on_mssql() {
    fail_loud("RIVET_VALIDATE_FAILED", SourceType::Mssql)
}

#[test]
fn validate_failed_is_loud_on_oracle() {
    fail_loud("RIVET_VALIDATE_FAILED", SourceType::Oracle)
}

#[test]
fn validate_failed_is_loud_on_mongo() {
    fail_loud("RIVET_VALIDATE_FAILED", SourceType::Mongo)
}

#[test]
fn internal_value_converter_is_loud_on_postgres() {
    fail_loud("RIVET_INTERNAL_VALUE_CONVERTER", SourceType::Postgres)
}

#[test]
fn internal_value_converter_is_loud_on_mysql() {
    fail_loud("RIVET_INTERNAL_VALUE_CONVERTER", SourceType::Mysql)
}

#[test]
fn internal_value_converter_is_loud_on_mssql() {
    fail_loud("RIVET_INTERNAL_VALUE_CONVERTER", SourceType::Mssql)
}

#[test]
fn internal_value_converter_is_loud_on_oracle() {
    fail_loud("RIVET_INTERNAL_VALUE_CONVERTER", SourceType::Oracle)
}

#[test]
fn internal_value_converter_is_loud_on_mongo() {
    fail_loud("RIVET_INTERNAL_VALUE_CONVERTER", SourceType::Mongo)
}

#[test]
fn internal_spill_is_loud_on_postgres() {
    fail_loud("RIVET_INTERNAL_SPILL", SourceType::Postgres)
}

#[test]
fn internal_spill_is_loud_on_mysql() {
    fail_loud("RIVET_INTERNAL_SPILL", SourceType::Mysql)
}

#[test]
fn internal_spill_is_loud_on_mssql() {
    fail_loud("RIVET_INTERNAL_SPILL", SourceType::Mssql)
}

#[test]
fn internal_spill_is_loud_on_oracle() {
    fail_loud("RIVET_INTERNAL_SPILL", SourceType::Oracle)
}

#[test]
fn internal_spill_is_loud_on_mongo() {
    fail_loud("RIVET_INTERNAL_SPILL", SourceType::Mongo)
}

#[test]
fn internal_type_builder_is_loud_on_postgres() {
    fail_loud("RIVET_INTERNAL_TYPE_BUILDER", SourceType::Postgres)
}

#[test]
fn internal_type_builder_is_loud_on_mysql() {
    fail_loud("RIVET_INTERNAL_TYPE_BUILDER", SourceType::Mysql)
}

#[test]
fn internal_type_builder_is_loud_on_mssql() {
    fail_loud("RIVET_INTERNAL_TYPE_BUILDER", SourceType::Mssql)
}

#[test]
fn internal_type_builder_is_loud_on_oracle() {
    fail_loud("RIVET_INTERNAL_TYPE_BUILDER", SourceType::Oracle)
}

#[test]
fn internal_type_builder_is_loud_on_mongo() {
    fail_loud("RIVET_INTERNAL_TYPE_BUILDER", SourceType::Mongo)
}

#[test]
fn plan_artifact_stale_is_loud_on_postgres() {
    fail_loud("RIVET_PLAN_ARTIFACT_STALE", SourceType::Postgres)
}

#[test]
fn plan_artifact_stale_is_loud_on_mysql() {
    fail_loud("RIVET_PLAN_ARTIFACT_STALE", SourceType::Mysql)
}

#[test]
fn plan_artifact_stale_is_loud_on_mssql() {
    fail_loud("RIVET_PLAN_ARTIFACT_STALE", SourceType::Mssql)
}

#[test]
fn plan_artifact_stale_is_loud_on_oracle() {
    fail_loud("RIVET_PLAN_ARTIFACT_STALE", SourceType::Oracle)
}

#[test]
fn plan_artifact_stale_is_loud_on_mongo() {
    fail_loud("RIVET_PLAN_ARTIFACT_STALE", SourceType::Mongo)
}

#[test]
fn plan_chunk_key_null_is_loud_on_postgres() {
    fail_loud("RIVET_PLAN_CHUNK_KEY_NULL", SourceType::Postgres)
}

#[test]
fn plan_chunk_key_null_is_loud_on_mysql() {
    fail_loud("RIVET_PLAN_CHUNK_KEY_NULL", SourceType::Mysql)
}

#[test]
fn plan_chunk_key_null_is_loud_on_mssql() {
    fail_loud("RIVET_PLAN_CHUNK_KEY_NULL", SourceType::Mssql)
}

#[test]
fn plan_chunk_key_null_is_loud_on_oracle() {
    fail_loud("RIVET_PLAN_CHUNK_KEY_NULL", SourceType::Oracle)
}

#[test]
fn plan_chunk_key_null_is_loud_on_mongo() {
    fail_loud("RIVET_PLAN_CHUNK_KEY_NULL", SourceType::Mongo)
}

#[test]
fn plan_cursor_nullable_is_loud_on_postgres() {
    fail_loud("RIVET_PLAN_CURSOR_NULLABLE", SourceType::Postgres)
}

#[test]
fn plan_cursor_nullable_is_loud_on_mysql() {
    fail_loud("RIVET_PLAN_CURSOR_NULLABLE", SourceType::Mysql)
}

#[test]
fn plan_cursor_nullable_is_loud_on_mssql() {
    fail_loud("RIVET_PLAN_CURSOR_NULLABLE", SourceType::Mssql)
}

#[test]
fn plan_cursor_nullable_is_loud_on_oracle() {
    fail_loud("RIVET_PLAN_CURSOR_NULLABLE", SourceType::Oracle)
}

#[test]
fn plan_cursor_nullable_is_loud_on_mongo() {
    fail_loud("RIVET_PLAN_CURSOR_NULLABLE", SourceType::Mongo)
}

#[test]
fn plan_cursor_type_unsupported_is_loud_on_postgres() {
    fail_loud("RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED", SourceType::Postgres)
}

#[test]
fn plan_cursor_type_unsupported_is_loud_on_mysql() {
    fail_loud("RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED", SourceType::Mysql)
}

#[test]
fn plan_cursor_type_unsupported_is_loud_on_mssql() {
    fail_loud("RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED", SourceType::Mssql)
}

#[test]
fn plan_cursor_type_unsupported_is_loud_on_oracle() {
    fail_loud("RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED", SourceType::Oracle)
}

#[test]
fn plan_cursor_type_unsupported_is_loud_on_mongo() {
    fail_loud("RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED", SourceType::Mongo)
}

#[test]
fn source_keyset_key_coarse_is_loud_on_postgres() {
    fail_loud("RIVET_SOURCE_KEYSET_KEY_COARSE", SourceType::Postgres)
}

#[test]
fn source_keyset_key_coarse_is_loud_on_mysql() {
    fail_loud("RIVET_SOURCE_KEYSET_KEY_COARSE", SourceType::Mysql)
}

#[test]
fn source_keyset_key_coarse_is_loud_on_mssql() {
    fail_loud("RIVET_SOURCE_KEYSET_KEY_COARSE", SourceType::Mssql)
}

#[test]
fn source_keyset_key_coarse_is_loud_on_oracle() {
    fail_loud("RIVET_SOURCE_KEYSET_KEY_COARSE", SourceType::Oracle)
}

#[test]
fn source_keyset_key_coarse_is_loud_on_mongo() {
    fail_loud("RIVET_SOURCE_KEYSET_KEY_COARSE", SourceType::Mongo)
}

#[test]
fn state_chunk_run_unfinished_is_loud_on_postgres() {
    fail_loud("RIVET_STATE_CHUNK_RUN_UNFINISHED", SourceType::Postgres)
}

#[test]
fn state_chunk_run_unfinished_is_loud_on_mysql() {
    fail_loud("RIVET_STATE_CHUNK_RUN_UNFINISHED", SourceType::Mysql)
}

#[test]
fn state_chunk_run_unfinished_is_loud_on_mssql() {
    fail_loud("RIVET_STATE_CHUNK_RUN_UNFINISHED", SourceType::Mssql)
}

#[test]
fn state_chunk_run_unfinished_is_loud_on_oracle() {
    fail_loud("RIVET_STATE_CHUNK_RUN_UNFINISHED", SourceType::Oracle)
}

#[test]
fn state_chunk_run_unfinished_is_loud_on_mongo() {
    fail_loud("RIVET_STATE_CHUNK_RUN_UNFINISHED", SourceType::Mongo)
}

#[test]
fn dest_committed_part_gone_is_loud_on_postgres() {
    fail_loud("RIVET_DEST_COMMITTED_PART_GONE", SourceType::Postgres)
}

#[test]
fn dest_committed_part_gone_is_loud_on_mysql() {
    fail_loud("RIVET_DEST_COMMITTED_PART_GONE", SourceType::Mysql)
}

#[test]
fn dest_committed_part_gone_is_loud_on_mssql() {
    fail_loud("RIVET_DEST_COMMITTED_PART_GONE", SourceType::Mssql)
}

#[test]
fn dest_committed_part_gone_is_loud_on_oracle() {
    fail_loud("RIVET_DEST_COMMITTED_PART_GONE", SourceType::Oracle)
}

#[test]
fn dest_committed_part_gone_is_loud_on_mongo() {
    fail_loud("RIVET_DEST_COMMITTED_PART_GONE", SourceType::Mongo)
}

#[test]
fn dest_control_artifact_invalid_is_loud_on_postgres() {
    fail_loud("RIVET_DEST_CONTROL_ARTIFACT_INVALID", SourceType::Postgres)
}

#[test]
fn dest_control_artifact_invalid_is_loud_on_mysql() {
    fail_loud("RIVET_DEST_CONTROL_ARTIFACT_INVALID", SourceType::Mysql)
}

#[test]
fn dest_control_artifact_invalid_is_loud_on_mssql() {
    fail_loud("RIVET_DEST_CONTROL_ARTIFACT_INVALID", SourceType::Mssql)
}

#[test]
fn dest_control_artifact_invalid_is_loud_on_oracle() {
    fail_loud("RIVET_DEST_CONTROL_ARTIFACT_INVALID", SourceType::Oracle)
}

#[test]
fn dest_control_artifact_invalid_is_loud_on_mongo() {
    fail_loud("RIVET_DEST_CONTROL_ARTIFACT_INVALID", SourceType::Mongo)
}

#[test]
fn dest_part_rows_mismatch_is_loud_on_postgres() {
    fail_loud("RIVET_DEST_PART_ROWS_MISMATCH", SourceType::Postgres)
}

#[test]
fn dest_part_rows_mismatch_is_loud_on_mysql() {
    fail_loud("RIVET_DEST_PART_ROWS_MISMATCH", SourceType::Mysql)
}

#[test]
fn dest_part_rows_mismatch_is_loud_on_mssql() {
    fail_loud("RIVET_DEST_PART_ROWS_MISMATCH", SourceType::Mssql)
}

#[test]
fn dest_part_rows_mismatch_is_loud_on_oracle() {
    fail_loud("RIVET_DEST_PART_ROWS_MISMATCH", SourceType::Oracle)
}

#[test]
fn dest_part_rows_mismatch_is_loud_on_mongo() {
    fail_loud("RIVET_DEST_PART_ROWS_MISMATCH", SourceType::Mongo)
}

#[test]
fn internal_run_invariant_is_loud_on_postgres() {
    fail_loud("RIVET_INTERNAL_RUN_INVARIANT", SourceType::Postgres)
}

#[test]
fn internal_run_invariant_is_loud_on_mysql() {
    fail_loud("RIVET_INTERNAL_RUN_INVARIANT", SourceType::Mysql)
}

#[test]
fn internal_run_invariant_is_loud_on_mssql() {
    fail_loud("RIVET_INTERNAL_RUN_INVARIANT", SourceType::Mssql)
}

#[test]
fn internal_run_invariant_is_loud_on_oracle() {
    fail_loud("RIVET_INTERNAL_RUN_INVARIANT", SourceType::Oracle)
}

#[test]
fn internal_run_invariant_is_loud_on_mongo() {
    fail_loud("RIVET_INTERNAL_RUN_INVARIANT", SourceType::Mongo)
}

#[test]
fn internal_source_invariant_is_loud_on_postgres() {
    fail_loud("RIVET_INTERNAL_SOURCE_INVARIANT", SourceType::Postgres)
}

#[test]
fn internal_source_invariant_is_loud_on_mysql() {
    fail_loud("RIVET_INTERNAL_SOURCE_INVARIANT", SourceType::Mysql)
}

#[test]
fn internal_source_invariant_is_loud_on_mssql() {
    fail_loud("RIVET_INTERNAL_SOURCE_INVARIANT", SourceType::Mssql)
}

#[test]
fn internal_source_invariant_is_loud_on_oracle() {
    fail_loud("RIVET_INTERNAL_SOURCE_INVARIANT", SourceType::Oracle)
}

#[test]
fn internal_source_invariant_is_loud_on_mongo() {
    fail_loud("RIVET_INTERNAL_SOURCE_INVARIANT", SourceType::Mongo)
}

#[test]
fn source_keyset_key_unordered_is_loud_on_postgres() {
    fail_loud("RIVET_SOURCE_KEYSET_KEY_UNORDERED", SourceType::Postgres)
}

#[test]
fn source_keyset_key_unordered_is_loud_on_mysql() {
    fail_loud("RIVET_SOURCE_KEYSET_KEY_UNORDERED", SourceType::Mysql)
}

#[test]
fn source_keyset_key_unordered_is_loud_on_mssql() {
    fail_loud("RIVET_SOURCE_KEYSET_KEY_UNORDERED", SourceType::Mssql)
}

#[test]
fn source_keyset_key_unordered_is_loud_on_oracle() {
    fail_loud("RIVET_SOURCE_KEYSET_KEY_UNORDERED", SourceType::Oracle)
}

#[test]
fn source_keyset_key_unordered_is_loud_on_mongo() {
    fail_loud("RIVET_SOURCE_KEYSET_KEY_UNORDERED", SourceType::Mongo)
}

#[test]
fn source_id_types_mixed_is_loud_on_postgres() {
    fail_loud("RIVET_SOURCE_ID_TYPES_MIXED", SourceType::Postgres)
}

#[test]
fn source_id_types_mixed_is_loud_on_mysql() {
    fail_loud("RIVET_SOURCE_ID_TYPES_MIXED", SourceType::Mysql)
}

#[test]
fn source_id_types_mixed_is_loud_on_mssql() {
    fail_loud("RIVET_SOURCE_ID_TYPES_MIXED", SourceType::Mssql)
}

#[test]
fn source_id_types_mixed_is_loud_on_oracle() {
    fail_loud("RIVET_SOURCE_ID_TYPES_MIXED", SourceType::Oracle)
}

#[test]
fn source_id_types_mixed_is_loud_on_mongo() {
    fail_loud("RIVET_SOURCE_ID_TYPES_MIXED", SourceType::Mongo)
}

#[test]
fn dest_prefix_mode_mismatch_is_loud_on_postgres() {
    fail_loud("RIVET_DEST_PREFIX_MODE_MISMATCH", SourceType::Postgres)
}

#[test]
fn dest_prefix_mode_mismatch_is_loud_on_mysql() {
    fail_loud("RIVET_DEST_PREFIX_MODE_MISMATCH", SourceType::Mysql)
}

#[test]
fn dest_prefix_mode_mismatch_is_loud_on_mssql() {
    fail_loud("RIVET_DEST_PREFIX_MODE_MISMATCH", SourceType::Mssql)
}

#[test]
fn dest_prefix_mode_mismatch_is_loud_on_oracle() {
    fail_loud("RIVET_DEST_PREFIX_MODE_MISMATCH", SourceType::Oracle)
}

#[test]
fn dest_prefix_mode_mismatch_is_loud_on_mongo() {
    fail_loud("RIVET_DEST_PREFIX_MODE_MISMATCH", SourceType::Mongo)
}

#[test]
fn dest_prefix_foreign_export_is_loud_on_postgres() {
    fail_loud("RIVET_DEST_PREFIX_FOREIGN_EXPORT", SourceType::Postgres)
}

#[test]
fn dest_prefix_foreign_export_is_loud_on_mysql() {
    fail_loud("RIVET_DEST_PREFIX_FOREIGN_EXPORT", SourceType::Mysql)
}

#[test]
fn dest_prefix_foreign_export_is_loud_on_mssql() {
    fail_loud("RIVET_DEST_PREFIX_FOREIGN_EXPORT", SourceType::Mssql)
}

#[test]
fn dest_prefix_foreign_export_is_loud_on_oracle() {
    fail_loud("RIVET_DEST_PREFIX_FOREIGN_EXPORT", SourceType::Oracle)
}

#[test]
fn dest_prefix_foreign_export_is_loud_on_mongo() {
    fail_loud("RIVET_DEST_PREFIX_FOREIGN_EXPORT", SourceType::Mongo)
}

#[test]
fn init_cdc_name_taken_is_loud_on_postgres() {
    fail_loud("RIVET_INIT_CDC_NAME_TAKEN", SourceType::Postgres)
}

#[test]
fn init_cdc_name_taken_is_loud_on_mysql() {
    fail_loud("RIVET_INIT_CDC_NAME_TAKEN", SourceType::Mysql)
}

#[test]
fn init_cdc_name_taken_is_loud_on_mssql() {
    fail_loud("RIVET_INIT_CDC_NAME_TAKEN", SourceType::Mssql)
}

#[test]
fn init_cdc_name_taken_is_loud_on_oracle() {
    fail_loud("RIVET_INIT_CDC_NAME_TAKEN", SourceType::Oracle)
}

#[test]
fn init_cdc_name_taken_is_loud_on_mongo() {
    fail_loud("RIVET_INIT_CDC_NAME_TAKEN", SourceType::Mongo)
}

#[test]
fn init_config_exists_is_loud_on_postgres() {
    fail_loud("RIVET_INIT_CONFIG_EXISTS", SourceType::Postgres)
}

#[test]
fn init_config_exists_is_loud_on_mysql() {
    fail_loud("RIVET_INIT_CONFIG_EXISTS", SourceType::Mysql)
}

#[test]
fn init_config_exists_is_loud_on_mssql() {
    fail_loud("RIVET_INIT_CONFIG_EXISTS", SourceType::Mssql)
}

#[test]
fn init_config_exists_is_loud_on_oracle() {
    fail_loud("RIVET_INIT_CONFIG_EXISTS", SourceType::Oracle)
}

#[test]
fn init_config_exists_is_loud_on_mongo() {
    fail_loud("RIVET_INIT_CONFIG_EXISTS", SourceType::Mongo)
}

#[test]
fn init_nothing_exportable_is_loud_on_postgres() {
    fail_loud("RIVET_INIT_NOTHING_EXPORTABLE", SourceType::Postgres)
}

#[test]
fn init_nothing_exportable_is_loud_on_mysql() {
    fail_loud("RIVET_INIT_NOTHING_EXPORTABLE", SourceType::Mysql)
}

#[test]
fn init_nothing_exportable_is_loud_on_mssql() {
    fail_loud("RIVET_INIT_NOTHING_EXPORTABLE", SourceType::Mssql)
}

#[test]
fn init_nothing_exportable_is_loud_on_oracle() {
    fail_loud("RIVET_INIT_NOTHING_EXPORTABLE", SourceType::Oracle)
}

#[test]
fn init_nothing_exportable_is_loud_on_mongo() {
    fail_loud("RIVET_INIT_NOTHING_EXPORTABLE", SourceType::Mongo)
}

#[test]
fn load_split_generations_mixed_is_loud_on_postgres() {
    fail_loud("RIVET_LOAD_SPLIT_GENERATIONS_MIXED", SourceType::Postgres)
}

#[test]
fn load_split_generations_mixed_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_SPLIT_GENERATIONS_MIXED", SourceType::Mysql)
}

#[test]
fn load_split_generations_mixed_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_SPLIT_GENERATIONS_MIXED", SourceType::Mssql)
}

#[test]
fn load_split_generations_mixed_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_SPLIT_GENERATIONS_MIXED", SourceType::Oracle)
}

#[test]
fn load_split_generations_mixed_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_SPLIT_GENERATIONS_MIXED", SourceType::Mongo)
}

#[test]
fn load_spec_missing_is_loud_on_postgres() {
    fail_loud("RIVET_LOAD_SPEC_MISSING", SourceType::Postgres)
}

#[test]
fn load_spec_missing_is_loud_on_mysql() {
    fail_loud("RIVET_LOAD_SPEC_MISSING", SourceType::Mysql)
}

#[test]
fn load_spec_missing_is_loud_on_mssql() {
    fail_loud("RIVET_LOAD_SPEC_MISSING", SourceType::Mssql)
}

#[test]
fn load_spec_missing_is_loud_on_oracle() {
    fail_loud("RIVET_LOAD_SPEC_MISSING", SourceType::Oracle)
}

#[test]
fn load_spec_missing_is_loud_on_mongo() {
    fail_loud("RIVET_LOAD_SPEC_MISSING", SourceType::Mongo)
}

#[test]
fn state_copy_target_not_empty_is_loud_on_postgres() {
    fail_loud("RIVET_STATE_COPY_TARGET_NOT_EMPTY", SourceType::Postgres)
}

#[test]
fn state_copy_target_not_empty_is_loud_on_mysql() {
    fail_loud("RIVET_STATE_COPY_TARGET_NOT_EMPTY", SourceType::Mysql)
}

#[test]
fn state_copy_target_not_empty_is_loud_on_mssql() {
    fail_loud("RIVET_STATE_COPY_TARGET_NOT_EMPTY", SourceType::Mssql)
}

#[test]
fn state_copy_target_not_empty_is_loud_on_oracle() {
    fail_loud("RIVET_STATE_COPY_TARGET_NOT_EMPTY", SourceType::Oracle)
}

#[test]
fn state_copy_target_not_empty_is_loud_on_mongo() {
    fail_loud("RIVET_STATE_COPY_TARGET_NOT_EMPTY", SourceType::Mongo)
}

#[test]
fn state_copy_count_mismatch_is_loud_on_postgres() {
    fail_loud("RIVET_STATE_COPY_COUNT_MISMATCH", SourceType::Postgres)
}

#[test]
fn state_copy_count_mismatch_is_loud_on_mysql() {
    fail_loud("RIVET_STATE_COPY_COUNT_MISMATCH", SourceType::Mysql)
}

#[test]
fn state_copy_count_mismatch_is_loud_on_mssql() {
    fail_loud("RIVET_STATE_COPY_COUNT_MISMATCH", SourceType::Mssql)
}

#[test]
fn state_copy_count_mismatch_is_loud_on_oracle() {
    fail_loud("RIVET_STATE_COPY_COUNT_MISMATCH", SourceType::Oracle)
}

#[test]
fn state_copy_count_mismatch_is_loud_on_mongo() {
    fail_loud("RIVET_STATE_COPY_COUNT_MISMATCH", SourceType::Mongo)
}

#[test]
fn internal_dest_invariant_is_loud_on_postgres() {
    fail_loud("RIVET_INTERNAL_DEST_INVARIANT", SourceType::Postgres)
}

#[test]
fn internal_dest_invariant_is_loud_on_mysql() {
    fail_loud("RIVET_INTERNAL_DEST_INVARIANT", SourceType::Mysql)
}

#[test]
fn internal_dest_invariant_is_loud_on_mssql() {
    fail_loud("RIVET_INTERNAL_DEST_INVARIANT", SourceType::Mssql)
}

#[test]
fn internal_dest_invariant_is_loud_on_oracle() {
    fail_loud("RIVET_INTERNAL_DEST_INVARIANT", SourceType::Oracle)
}

#[test]
fn internal_dest_invariant_is_loud_on_mongo() {
    fail_loud("RIVET_INTERNAL_DEST_INVARIANT", SourceType::Mongo)
}

#[test]
fn internal_state_invariant_is_loud_on_postgres() {
    fail_loud("RIVET_INTERNAL_STATE_INVARIANT", SourceType::Postgres)
}

#[test]
fn internal_state_invariant_is_loud_on_mysql() {
    fail_loud("RIVET_INTERNAL_STATE_INVARIANT", SourceType::Mysql)
}

#[test]
fn internal_state_invariant_is_loud_on_mssql() {
    fail_loud("RIVET_INTERNAL_STATE_INVARIANT", SourceType::Mssql)
}

#[test]
fn internal_state_invariant_is_loud_on_oracle() {
    fail_loud("RIVET_INTERNAL_STATE_INVARIANT", SourceType::Oracle)
}

#[test]
fn internal_state_invariant_is_loud_on_mongo() {
    fail_loud("RIVET_INTERNAL_STATE_INVARIANT", SourceType::Mongo)
}

// @generated end
