//! The public surface of rivet-core: every item named outside the crate, by module path.

pub mod answer {
    pub use crate::answer::{Answer, Evidence, No, Proven, Why};
}
pub mod seeded {
    #[cfg(feature = "seeded")]
    pub use crate::seeded::{money_through_f64, on, through_shared_probe, uncoded};
}
pub mod console {
    pub use crate::console::{err, finish, out, report, stdout};
}
pub mod change_order {
    pub use crate::change_order::{
        Dialect, Key, MONGO, MYSQL, ORACLE, POSTGRES, Row, SQL_SERVER, Val, binlog_ordinal,
        clickhouse_legacy_refusal, clickhouse_version_expr, key,
    };
}
pub mod durable {
    #[cfg(any(test, feature = "testkit"))]
    pub use crate::durable::steps_of;
    pub use crate::durable::{create_dir_all, publish, publish_new};
}
pub mod egress {
    pub use crate::egress::{
        host_is_loopback, is_loopback_host, request_host, require_https_or_loopback,
    };
}
pub mod engine {
    pub use crate::engine::SourceType;
    pub use crate::{enum_with_all, enum_with_variant_names};
}
pub mod error {
    pub use crate::error::{
        AbsentObject, CARRIED, Code, Coded, CodedError, ConnectCause, ConnectFailed, ConnectHints,
        Driver, ErrorKind, ExitClass, FailureGroup, Finding, JobLeft, JobWaitTimeout,
        ManifestInconsistency, NO_DRIVER, PreclassifiedExit, Refused, Result, Retry, Said,
        StatementDurationTimeout, Surface, absent_object, best_effort, classify_exit, code_of,
        coded, coded_driver, coded_flat, coded_from, coded_io, coded_over, codes_markdown,
        connect_failure, error_code, failed_connect_of, failure_group, findings, is_config_fault,
        named_code, recoded, registered_code, representative_failure_idx, rule_of, states_code,
        store_connect_failure, values_unread_note, worst_typed_failure_idx,
    };
    #[cfg(any(test, feature = "testkit"))]
    pub use crate::error::{assert_coded, server_said, test_error};
    pub use anyhow::{Context, OrCode};
    pub mod codes {
        pub use crate::error::codes::{
            ALL, CLI_CHECK_REPORTED_ERRORS, CLI_EXECUTABLE_UNRESOLVED, CLI_EXPORT_UNKNOWN,
            CLI_INPUT_UNREADABLE, CLI_OPTION_UNSUPPORTED, CLI_OUTPUT_UNWRITABLE,
            CLI_PREFLIGHT_FAILED, CLI_PREFLIGHT_UNVERIFIED, CLI_REPORT_INVALID,
            CLI_RUN_ID_EXPORT_MISMATCH, CLI_RUN_ID_UNKNOWN, CLI_TABLE_UNKNOWN,
            CLI_TEST_FAULT_INJECTED, CLI_VALUE_INVALID, CONFIG_CANON_TYPE_UNSUPPORTED,
            CONFIG_CDC_CAPTURE_INSTANCE_MISMATCH, CONFIG_CDC_CONTINUOUS_UNSUPPORTED,
            CONFIG_CDC_RESOURCE_CONFLICT, CONFIG_CDC_ROLLOVER_INVALID, CONFIG_CDC_SHAPE_INVALID,
            CONFIG_CHUNK_BY_DAYS_INVALID, CONFIG_CHUNK_COLUMN_NOT_INTEGER,
            CONFIG_CHUNK_COUNT_INVALID, CONFIG_COLUMN_OVERRIDE_CASE,
            CONFIG_COLUMN_OVERRIDE_TABLE_UNKNOWN, CONFIG_COLUMN_OVERRIDE_TYPE_INVALID,
            CONFIG_COLUMN_OVERRIDE_UNKNOWN, CONFIG_CSV_COMPRESSION_UNSUPPORTED,
            CONFIG_CSV_LOAD_UNSUPPORTED, CONFIG_CURSOR_COLUMN_CASE,
            CONFIG_DESTINATION_AUTH_INVALID, CONFIG_DESTINATION_ENDPOINT_UNSAFE,
            CONFIG_DESTINATION_SETTING_MISSING, CONFIG_DUPLICATE_EXPORT,
            CONFIG_EXPORT_NAME_RESERVED, CONFIG_EXPORT_SOURCE_INVALID, CONFIG_FILE_UNREADABLE,
            CONFIG_FORMAT_COLUMN_UNSUPPORTED, CONFIG_GCP_SECRET_UNREADABLE,
            CONFIG_KEYSET_KEY_UUID_OVERRIDE, CONFIG_LOAD_BLOCK_INVALID,
            CONFIG_LOAD_PARTITION_UNSUPPORTED, CONFIG_META_COLUMN_COLLISION,
            CONFIG_MODE_SETTING_INVALID, CONFIG_NO_EXPORTS, CONFIG_PATH_UNSAFE,
            CONFIG_QUALITY_COLUMN_UNKNOWN, CONFIG_REMOTE_PLAINTEXT, CONFIG_ROW_HASH_INVALID,
            CONFIG_SECRET_UNSET, CONFIG_SETTLE_COLUMN_NOT_TEMPORAL,
            CONFIG_SOURCE_CONNECTION_INVALID, CONFIG_SOURCE_FEATURE_MISSING,
            CONFIG_SOURCE_MODE_UNSUPPORTED, CONFIG_SOURCE_OPTION_UNSUPPORTED,
            CONFIG_SOURCE_TLS_REQUIRED, CONFIG_SOURCE_URL_INVALID,
            CONFIG_SOURCE_URL_SCHEME_MISMATCH, CONFIG_SPLIT_PREFIX_UNSTABLE, CONFIG_TARGET_UNKNOWN,
            CONFIG_TLS_CA_INVALID, CONFIG_TLS_VERIFICATION_DOWNGRADE, CONFIG_VALUE_OUT_OF_RANGE,
            CONFIG_VERIFY_CONTENT_UNAVAILABLE, CONFIG_YAML_INVALID, DEST_ALREADY_COMPLETE,
            DEST_COMMITTED_PART_GONE, DEST_CONTAINER_NOT_FOUND, DEST_CONTROL_ARTIFACT_INVALID,
            DEST_CREDENTIALS_INVALID, DEST_DEAD_RUN_PART_UNREMOVABLE, DEST_IO_RUNTIME_UNAVAILABLE,
            DEST_MANIFEST_MISSING, DEST_MANIFEST_NOT_WRITTEN, DEST_OBJECT_NOT_FOUND,
            DEST_PART_ROWS_MISMATCH, DEST_PREFIX_FOREIGN_EXPORT, DEST_PREFIX_MODE_MISMATCH,
            DEST_PREFIX_UNLISTABLE, DEST_RELATIVE_PATH_MOVED, DEST_REQUEST_FAILED,
            DEST_SUCCESS_MARKER_NOT_WRITTEN, DEST_TOKEN_ENDPOINT_UNAVAILABLE,
            DEST_UPLOAD_CORRUPTED, INIT_CDC_NAME_TAKEN, INIT_CONFIG_EXISTS, INIT_NO_TABLES,
            INIT_NOTHING_EXPORTABLE, INIT_TABLE_NOT_FOUND, INIT_TABLE_UNREADABLE,
            INTERNAL_DEST_INVARIANT, INTERNAL_LOAD_INVARIANT, INTERNAL_RUN_INVARIANT,
            INTERNAL_SOURCE_INVARIANT, INTERNAL_SPILL, INTERNAL_STATE_INVARIANT,
            INTERNAL_TYPE_BUILDER, INTERNAL_VALUE_CONVERTER, LOAD_ADOPTION_COLUMN_MISMATCH,
            LOAD_BLOCK_MISSING, LOAD_BUFFER_NOT_COMPACTED, LOAD_CDC_POSITION_UNORDERABLE,
            LOAD_CHANGELOG_PARTITION_CHANGED, LOAD_COLUMN_RESPELLED, LOAD_COLUMN_TYPE_CHANGED,
            LOAD_COLUMN_TYPE_UNSUPPORTED, LOAD_COLUMN_UNIT_CHANGED, LOAD_COMPACT_BASE_MISSING,
            LOAD_COPY_COUNT_MISMATCH, LOAD_COUNT_MISMATCH, LOAD_DESTINATION_TYPE_UNSUPPORTED,
            LOAD_EMPTY_RUN_UNSUPPORTED, LOAD_FILE_LIMIT_EXCEEDED, LOAD_IDENTIFIER_UNSAFE,
            LOAD_KEY_COLUMN_INVALID, LOAD_KEY_COLUMN_LANDS_INEXACT, LOAD_LEASE_LOST_DURING_WRITE,
            LOAD_LEDGER_UNREADABLE, LOAD_LOOKALIKE_COLUMN, LOAD_MANIFEST_INCONSISTENT,
            LOAD_PARTITION_BUDGET_EXCEEDED, LOAD_PRIMARY_KEY_MISSING, LOAD_REBASELINE_OVER_CHANGES,
            LOAD_RESERVED_COLUMN, LOAD_RUN_LANDED_DURING_LOAD, LOAD_RUN_NOT_LOADABLE,
            LOAD_SOURCE_FILE_MISMATCH, LOAD_SOURCES_SHARED, LOAD_SPEC_MISSING,
            LOAD_SPEC_SOURCE_UNRESOLVED, LOAD_SPLIT_GENERATIONS_MIXED, LOAD_STAGING_OBJECT_UNSAFE,
            LOAD_STAGING_PREFIX_INVALID, LOAD_TABLE_BUSY, LOAD_TARGET_COLLISION,
            LOAD_TARGET_MISSING, LOAD_TARGET_NOT_RIVETS, LOAD_TARGET_OBJECT_CONFLICT,
            LOAD_TLS_CA_INVALID, LOAD_VALUE_OUT_OF_TARGET_RANGE, LOAD_WAREHOUSE_ACCESS_DENIED,
            LOAD_WAREHOUSE_ANSWER_UNREADABLE, LOAD_WAREHOUSE_AUTH_FAILED,
            LOAD_WAREHOUSE_OBJECT_NOT_FOUND, LOAD_WAREHOUSE_REJECTED, LOAD_WAREHOUSE_UNAVAILABLE,
            LOAD_WAREHOUSE_WAIT_EXPIRED, MCP_REQUEST_INVALID, PLAN_ARTIFACT_INVALID,
            PLAN_ARTIFACT_NO_CREDENTIALS, PLAN_ARTIFACT_STALE, PLAN_CHUNK_KEY_NULL,
            PLAN_CHUNK_KEY_SPARSE, PLAN_CHUNK_KEY_UNUSABLE, PLAN_CURSOR_NULLABLE,
            PLAN_CURSOR_TYPE_UNSUPPORTED, PLAN_NOTHING_TO_PLAN, PLAN_PARTITION_TOKEN_UNEXPANDED,
            PLAN_REJECTED, PLAN_SOURCE_UNREADABLE, RUN_COLUMN_REPLACED, RUN_PART_NOT_WRITTEN,
            RUN_QUALITY_FAILED, RUN_QUALITY_UNVERIFIED, RUN_RECONCILE_MISMATCH,
            RUN_RECONCILE_UNVERIFIED, RUN_RETRY_WOULD_DUPLICATE, RUN_SCHEMA_DRIFT,
            RUN_UNITS_FAILED, SOURCE_CDC_ANCHOR_NOT_RELEASED, SOURCE_CDC_CELL_UNSUPPORTED,
            SOURCE_CDC_CHECKPOINT_INVALID, SOURCE_CDC_CHECKPOINT_NOT_STORED,
            SOURCE_CDC_CHECKPOINT_SHARED, SOURCE_CDC_COLUMN_NOT_LOGGED,
            SOURCE_CDC_FOREIGN_CHECKPOINT, SOURCE_CDC_GRANTS_CHANGED, SOURCE_CDC_LOG_GAP,
            SOURCE_CDC_LOG_SET_CHANGED, SOURCE_CDC_PREREQUISITE, SOURCE_CDC_SPILL_UNLOCKABLE,
            SOURCE_CDC_SPILL_UNWRITABLE, SOURCE_CDC_TABLE_UNRESOLVED, SOURCE_CDC_TABLE_UNSUPPORTED,
            SOURCE_CDC_TRANSACTION_TOO_LARGE, SOURCE_CDC_TRUNCATED, SOURCE_CDC_UNDECODABLE,
            SOURCE_COLLECTION_NOT_FOUND, SOURCE_COLUMNS_CHANGED_UNDER_READ,
            SOURCE_COLUMNS_UNREADABLE, SOURCE_CURSOR_FINER_THAN_MICROSECOND, SOURCE_ID_TYPES_MIXED,
            SOURCE_KEYSET_KEY_COARSE, SOURCE_KEYSET_KEY_UNORDERED, SOURCE_OVERRIDE_WIRE_MISMATCH,
            SOURCE_PROBE_UNREADABLE, SOURCE_QUERY_COLUMN_UNREFERENCEABLE, SOURCE_QUERY_FAILED,
            SOURCE_RUNTIME_UNAVAILABLE, SOURCE_SESSION_TIME_ZONE_NOT_APPLIED,
            SOURCE_STATEMENT_TIMEOUT, SOURCE_TABLE_NOT_FOUND, SOURCE_VALUE_TOO_LARGE,
            SOURCE_VALUE_UNREPRESENTABLE, STATE_ACCEPT_PARTITIONED, STATE_BACKEND_FAILED,
            STATE_BACKUP_FAILED, STATE_CDC_TABLE_REJOINED, STATE_CHUNK_CHECKPOINT_GONE,
            STATE_CHUNK_PLAN_CHANGED, STATE_CHUNK_RUN_MISSING, STATE_CHUNK_RUN_OWNER_UNKNOWN,
            STATE_CHUNK_RUN_SUPERSEDED, STATE_CHUNK_RUN_UNFINISHED, STATE_CHUNK_WINDOWS_BROKEN,
            STATE_COPIED_AWAY, STATE_COPY_BESIDE_LIVE_RUN, STATE_COPY_COUNT_MISMATCH,
            STATE_COPY_SOURCE_EMPTY, STATE_COPY_TARGET_MISSING, STATE_COPY_TARGET_NOT_EMPTY,
            STATE_CURSOR_DESTINATION_MISMATCH, STATE_CURSOR_INCOMPARABLE, STATE_CURSOR_NOT_STORED,
            STATE_CURSOR_OWNER_MISMATCH, STATE_CURSOR_PAST_MANIFEST, STATE_CURSOR_PAST_SOURCE,
            STATE_CURSOR_SOURCE_RESPELLED, STATE_CURSOR_STREAM_MISMATCH, STATE_EXPORT_RENAMED,
            STATE_FILE_CORRUPT, STATE_INTERRUPTED_RUN_OWNER_MISMATCH,
            STATE_KEYSET_SEQUENTIAL_ANCHOR_UNFINISHED, STATE_LEASE_KEEPER_UNAVAILABLE,
            STATE_LEASE_LOST, STATE_LOCK_TIMEOUT, STATE_MIGRATION_LOCKED, STATE_NOT_WRITABLE,
            STATE_PROGRESS_LOST, STATE_RECORD_UNREADABLE, STATE_RUN_IN_PROGRESS,
            STATE_RUN_LEASE_LOST, STATE_RUN_SHAPE_CHANGED, STATE_SCHEMA_NEWER,
            STATE_UPGRADE_BESIDE_LIVE_RUN, STATE_URL_LEAVES_STATE_BEHIND,
            STATE_URL_SCHEME_UNSUPPORTED, STATE_URL_TLS_REQUIRED, TYPE_UNSAFE_MAPPING,
            VALIDATE_FAILED, VALIDATE_UNVERIFIED,
        };
    }
    pub mod retry {
        pub use crate::error::retry::{
            Attempt, MAX_TRANSIENT_RETRIES, PERMANENT, RetryClass, StoreVerdict,
            TRANSIENT_RECONNECT, TRANSIENT_SAME_CONN, classify_driver, classify_error,
            classify_io_kind, classify_wire_io, final_number, is_transient, is_transient_status,
            is_value_conversion, opendal_error, should_back_off, should_retry, spent,
            store_verdict, transient, wait_before,
        };
    }
}
pub mod gcp_auth {
    pub use crate::gcp_auth::{
        AdcCredentials, AdcUserTokenLoader, BlockingAdcTokenSource, load_adc_credentials,
        parse_adc_file, require_private_endpoints, shared_blocking_source,
        try_authorized_user_loader,
    };
    #[cfg(any(test, feature = "testkit"))]
    pub use crate::gcp_auth::{TEST_RSA_PKCS8_PEM, isolated_loader_for_test};
}
pub mod http {
    pub use crate::ca_file::ca_certificates;
    #[cfg(any(test, feature = "testkit"))]
    pub use crate::http::test_client;
    pub use crate::http::{
        blocking_client, client_trusting, install_crypto_provider, shared_client,
    };
}
#[cfg(any(test, feature = "testkit"))]
pub mod object_name {
    pub use crate::object_name::unique_name;
}
pub mod private_file {
    pub use crate::private_file::{create_like, create_new, write};
}
pub mod redact {
    #[cfg(any(test, feature = "testkit"))]
    pub use crate::redact::routed_logger_for_test;
    pub use crate::redact::{
        LogRoute, coded_line, error_object, errors_logged, has_keyword_password, install_logger,
        mask_value_in_output, one_line, redact_artifact_url, redact_error,
        redact_keyword_passwords, redact_secrets, redact_url_passwords, redacted_log_line,
        sanitize_terminal,
    };
}
pub mod resource {
    pub use crate::resource::{RssPeakSampler, Semaphore, get_rss_mb};
}
pub mod runner {
    pub use crate::runner::{BatchRunner, UnitPhase};
}
pub mod scalar {
    pub use crate::scalar::{
        count_u64, count_usize, parse_date_flexible, parse_scalar_i64, to_f32, to_f64, to_i64,
        to_u32, to_u64, to_usize, whole_i64, whole_i128, whole_u64,
    };
}
pub mod secret {
    pub use crate::secret::{REDACTED, Secret, SecretBytes};
}
#[cfg(any(test, feature = "testkit"))]
pub mod skip_log {
    pub use crate::skip_log::skip_live;
}
pub mod sql {
    pub use crate::sql::{
        BuiltQuery, COALESCED_CURSOR, ChunkWindow, CursorColumns, CursorEdge, FoundRelation,
        KeyBound, KeyEnd, KeySeeks, KeySide, NamePart, Projection, Settling, Since, Statement,
        TableName, UNHELD_KEY, aggregate_sql, answering_sql, answers_of, bare_column_source,
        bounded_count_sql, bucket_sql, chunk_count_sql, chunk_sql, cursor_edge_sql, first_relation,
        first_row_sql, incremental_rows_sql, incremental_sql, key_window_sql, keyset_page_sql,
        null_count_sql, null_key_probe_sql, null_row_probe_sql, oracle_catalog_name,
        oracle_catalog_preds, outer_from_relation, quote_ident, reconcile_count_sql,
        relations_read, row_count_sql, row_estimate_sql, row_set, rows_of_one_relation,
        select_all_of, shared_text, single_relation, strip_select_star_from,
        strip_simple_projection_from, table_from_simple_query, time_window_sql, tuple_page_sql,
        value_counts_sql, without_values,
    };
    #[cfg(any(test, feature = "testkit"))]
    pub use crate::sql::{first_rows_clause, row_at_clause};
    pub mod dialect {
        pub use crate::sql::dialect::{
            NotSql, PROBE_BATCH_SIZE, SqlEngine, before_year_one_suffix, bytes_as_hex, cap_floors,
            default_batch_rows, quote_for_source, sampler_estimate_sql, spelled_dialect, unquoted,
            uuid_byte_order, uuid_text_in_any_case_sql,
        };
    }
}
#[cfg(any(test, feature = "testkit"))]
pub mod test_arrow {
    pub use crate::test_arrow::array_ref;
}
#[cfg(any(test, feature = "testkit"))]
pub mod test_budget {
    pub use crate::test_budget::{SCALE, SMALL, ceiling, linear_cost, rss_bytes};
}
pub mod test_hook {
    pub use crate::test_hook::{
        maybe_block_at, maybe_error_at_index, maybe_exit_at_index, maybe_fail_at, maybe_panic_at,
        maybe_panic_at_chunk, maybe_pause_at, maybe_transient_once,
    };
}
#[cfg(any(test, feature = "testkit"))]
pub mod test_num {
    pub use crate::test_num::f64_of;
}
#[cfg(any(test, feature = "testkit"))]
pub mod test_fail {
    pub use crate::test_fail::test_failed;
}
#[cfg(any(test, feature = "testkit"))]
pub mod test_stub {
    pub use crate::test_stub::{CLOSED_PORT, Listener, bind, socket_failed, stderr_of};
    pub mod http {
        pub use crate::test_stub::http::{
            SECRET_ECHO, Seen, Stand, TOKEN_BODY, UNAVAILABLE, Unfinished, json, url_of, within,
        };
    }
    pub mod pg_wire {
        pub use crate::test_stub::pg_wire::{
            Answer, BEGIN_PINNED, BEGIN_PINNED_TEXT, Script, answering_server, recording_server,
            sent,
        };
    }
    pub mod warn_log {
        pub use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
    }
}
pub mod types {
    pub use crate::types::{
        ColumnOverrides, ColumnSigns, CursorState, Delivery, EngineTypes, FillValue,
        KEY_OF_MANY_TYPES, LIST_ELEMENT, META_TEXT_FORM, MICROS_PER_DAY, NANOSECOND_RANGE,
        PLAIN_LIST_ELEMENT, RivetType, SourceColumn, TargetOutcome, TextForm, TimeUnit,
        TypeFidelity, TypeMapping, UnreadTypes, build_arrow_field, decimal_plain, derive_fidelity,
        hex_bytes, is_time_of_day, is_zoned_timestamp_label, iso_timestamp_nanos, iso8601_duration,
        key_type_native, mysql_datetime_text, oracle_fields_text, oracle_timestamp_text,
        overrides_for_table, overrides_for_unit, parse_column_overrides, parse_type_str,
        plan_columns, refuse_cursor_case_miss, refuse_override_case_miss,
        refuse_override_of_no_column, resolve_column, rivet_type_to_arrow, text_remedy,
        time_beyond_day, timestamp_nanos_or_refuse, untold_key_column, uuid36, with_key_types,
    };
    #[cfg(any(test, feature = "testkit"))]
    pub mod characterization {
        pub use crate::types::characterization::{Case, case, table_message, wrong_rows};
    }
    pub mod decimal {
        pub use crate::types::decimal::{
            DecimalAsF64, F32_EXACT_INT_MAX, F64_DECIMAL_DIGITS, F64_EXACT_INT_MAX,
            decimal_str_to_scaled_i128, decimal_str_to_scaled_i256, decimal_text_to_f64_exact,
            decimal_text_to_float, exact_f32_of_int, exact_f64_of_int, exact_f64_of_text,
            scale_int_to_i256, scaled_i128_to_decimal_str, scaled_i256_to_decimal_str,
            whole_int_text,
        };
    }
    pub mod ident {
        pub use crate::types::ident::{
            is_creation_stamp, is_safe_load_ident, latin_fold, stamp_key,
        };
    }
    pub mod kind {
        pub use crate::types::kind::CommonKind;
        #[cfg(any(test, feature = "testkit"))]
        pub use crate::types::kind::assert_engine_only_rows_are_declared;
    }
    pub mod narrowing {
        pub use crate::types::narrowing::{downgrade_narrowing_overrides, override_narrows};
    }
    pub mod override_table {
        pub use crate::types::override_table::{
            Kind, TEXTS, columns_declared_text, declared_type, first_declared_text, is_bit_native,
            is_never_json_mapping, is_opaque_text_native, is_xml_native, kind_of, override_is_read,
            refuse_unread_stream_text, resolve_column, text_remedy,
        };
    }
    pub mod policy {
        pub use crate::types::policy::{PolicyAction, PolicyViolation, TypePolicy, refuse_fatal};
    }
    pub mod target {
        pub use crate::types::target::{
            BIGQUERY_TEMPORAL_RANGES, BqType, CLICKHOUSE_TEMPORAL_RANGES,
            CLICKHOUSE_TIMESTAMP_ZONE, ChType, ExportTarget, FileColumn, IceType, SfType,
            TargetColumnSpec, TargetInput, TargetStatus, TargetType, TemporalKind, ValueRange,
        };
    }
}
pub mod unreachable {
    #[cfg(any(test, feature = "testkit"))]
    pub use crate::unreachable::dial_failed;
    pub use crate::unreachable::{
        cause_by_wire, cause_of_socket, connect_failed, describe_http_error, unknown_host,
        url_host_port,
    };
}
pub mod url_text {
    pub use crate::url_text::{
        CredentialsEnd, Mask, USERINFO, authority, credential_span, credentials_end,
        host_port_span, is_host_list, pct_decode, server_and_path, split_host_port,
        with_typed_credentials,
    };
    #[cfg(any(test, feature = "testkit"))]
    pub mod corpus {
        pub use crate::url_text::corpus::{
            SOURCES, at_after_authority, legacy_after_userinfo, urls,
        };
    }
}
pub mod workers {
    pub use crate::workers::{MAX_POOL, effective_pool, join_helper, run_each, run_workers};
}
