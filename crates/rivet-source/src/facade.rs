//! The public surface of rivet-source: every item named outside the crate, by module path.

pub mod connect {
    pub use crate::config::dial::describe_connect_error;
}
pub mod source {
    pub use crate::config::dial::{
        TlsRequiredError, describe_connect_error, describe_connect_met, driver_runtime,
        require_tls_or_loopback,
    };
    pub use crate::config::url::url_tls;
    pub use crate::error::StatementDurationTimeout;
    pub use crate::source::{
        BatchSink, CursorEdge, ExportRequest, PG_TEMP_BYTES_KEY, Source, TableIntrospection,
        code_a_missing_relation, code_read_failure, keyset_keys_primary_first,
        missing_relation_refusal, names_a_missing_relation, non_empty_keys, oracle_feature_missing,
        read_export, refuse_decimal_overflow, refuse_non_json, refuse_override_wire_mismatch,
        refuse_unbuildable_override, split_key_list, unsafe_mapping_refusal, value_within_ceiling,
        verify_wire_columns, warn_if_tls_disabled,
    };
    pub mod batch_controller {
        pub use crate::source::batch_controller::{
            AdaptiveBatchController, CapRule, FirstBatch, ServerLimit,
        };
    }
    pub mod catalog {
        pub use crate::source::catalog::{Catalog, primary_key_of, primary_key_or_empty};
        #[cfg(any(test, feature = "testkit"))]
        pub mod scripted {
            pub use crate::source::catalog::scripted::{ScriptedCatalog, ScriptedSource};
        }
    }
    pub mod cdc {
        #[cfg(any(test, feature = "testkit"))]
        pub use crate::source::cdc::assert_names_refused_port;
        pub use crate::source::cdc::drain::{Drain, Read};
        pub use crate::source::cdc::{
            CdcConfig, CdcOpts, CdcSchemaResolver, ChangeEvent, ChangeOp, ChangeStream,
            DeclaredText, DrainMode, MONGO_CDC_HINT, MSSQL_CDC_HINT, MYSQL_CDC_HINT,
            ORACLE_CDC_HINT, PG_CDC_HINT, PORTION, PeekBound, Position, PriorRun, ReadableColumns,
            ResidentBytes, RowImage, TxnFramer, TxnSeq, create_change_stream,
            enrich_schema_and_table, ensure_checkpoint_anchor, grants_moved_mid_resolve,
            lob_delete_refusal, log_unreadable, max_tx_bytes, max_tx_rows,
            named_image_arity_mismatch, open_partial_image_refusal, partial_image_refusal,
            refuse_a_partial_image, refuse_by_override_table, refuse_reserved_columns,
            resolve_cdc_columns, resolve_checkpoint, resumes_from, retype_for_stream, run,
            schema_read_error, source_type_from_url, spill_dir_for, spill_dir_unless_off,
            stream_override_refusal, table_absent, table_unreadable, undeclared_key_column,
            validate_table_ident, with_setup_hint,
        };
        pub mod checkpoint_identity {
            pub use crate::source::cdc::checkpoint_identity::{
                ALTER_BACK, CheckpointOwner, IdentityVerdict, RECOVER, canonical_place,
                checkpoint_invalid, claim_checkpoint, log_gap, lost_file_anchor, owner_of,
                refuse_a_shared_checkpoint, truncated, undecodable,
            };
        }
        pub mod identity {
            pub use crate::source::cdc::identity::{
                CapturedTable, CatalogMatch, resolve_captured_table, split_configured,
                table_matches,
            };
        }
        pub mod mysql_retype {
            pub use crate::source::cdc::mysql_retype::{LOCAL_ZONE, Retyped, retyped};
        }
        pub mod partition_guard {
            pub use crate::source::cdc::partition_guard::{
                GuardUnit, MovedIn, PartitionGuard, split_move,
            };
        }
        pub mod spill {
            pub use crate::source::cdc::spill::{decode_event, encode_event};
        }
        pub mod tx_buffer {
            pub use crate::source::cdc::tx_buffer::{
                Committed, SpooledTail, TxBuffer, TxTerms, check_tx_buffer_caps, replay,
            };
        }
        pub mod value {
            pub use crate::source::cdc::value::{
                CellRefusal, CellRules, MysqlCellFix, RivetValue, WireLabels, ZERO_DATE,
                build_column, cells_checksum, is_buildable, iso_nanos_zone, mysql_cell_fix,
                prints_stamp_text, stamp_iso_nanos, stamp_text, utf8_cell,
            };
        }
        pub mod sink {
            pub use crate::source::cdc::identity::table_matches;
        }
    }
    pub mod column_grants {
        pub use crate::source::column_grants::{
            KeyCatalog, NamesMatch, changes_only_hidden, code_a_revoked_column,
            first_grants_change, is_partial, kept_positions, project_row, projection_sql,
            readable_through_source, require_readable_keys,
        };
    }
    pub mod cursor_plan {
        pub use crate::source::cursor_plan::{IncrementalCursorPlan, SettlePlan};
    }
    pub mod engine_interface {
        #[cfg(any(test, feature = "testkit"))]
        pub use crate::source::engine_interface::ReadsNothing;
        pub use crate::source::engine_interface::{
            CdcAnchor, CdcSlots, ColumnGrants, EngineInterface, Engines, KeyRange, NoKeyTypes,
            RecordedKeyTypes, ReplacedTable, SlotMove, no_key_ranges,
        };
    }
    pub mod init {
        pub use crate::source::init::{
            CdcBaseline, CdcStream, ColumnInfo, InitEngine, Introspected, ScanRequest, TableFilter,
            TableInfo, TableRequest, Unquoted, catalog_order, is_coarse_stamp_type,
            is_integer_type, is_timestamp_type, named_schema, oracle_without_driver,
            probe_keyset_refusals, quoted_schema_table, require_readable, retain_filtered,
            scan_step, select_all, table_not_found,
        };
        pub mod density {
            pub use crate::source::init::density::{
                DensityProbe, EstimateMethod, PROBE_K, PROBE_W, catalog_claim_trusted,
                estimate_from_windows, probe_trustworthy, stratified_offsets,
            };
        }
    }
    pub mod interval_iso {
        pub use crate::source::interval_iso::pg_interval_to_iso8601;
    }
    pub mod key_landing {
        pub use crate::source::key_landing::KeyLanding;
    }
    pub mod keyset_key {
        pub use crate::source::keyset_key::{
            KeyShape, MICROSECOND_DIGITS, Wider, keyset_key_refusal,
        };
        #[cfg(any(test, feature = "testkit"))]
        pub mod samples {
            pub use crate::source::keyset_key::samples::{mapping_of, rivet_type_samples};
        }
    }
    pub mod mysql_wire {
        pub use crate::source::mysql_wire::{
            flag_bool, is_spatial_native, time_outside_day, wkb_hex_of_internal, zero_date_counts,
            zero_date_warning,
        };
    }
    pub mod partition_bucket {
        pub use crate::source::partition_bucket::bucket_of;
    }
    pub mod pg_numeric_wire {
        pub use crate::source::pg_numeric_wire::{
            PgNumericWire, numeric_wire_plain_at_display_scale, numeric_wire_special_text,
            wire_to_big_decimal,
        };
    }
    pub mod preflight {
        pub use crate::source::preflight::{
            DoctorCheck, EngineDoctor, ExportProbe, HarmNote, PreflightSchemaError, ProbeFacts,
            ProbedSource, Reading, auto_pk_probe_target, auto_resolved_chunk_pk,
            incremental_key_expr, index_probe_target, mib, preflight_base_table,
            preflight_range_col_resolved, resolve_preflight_base_query, restore_or_recover,
            whole_table_relation,
        };
    }
    pub mod query {
        pub use crate::source::query::{
            BuiltQuery, KeyOf, build_export_query, incremental_rows_query, inline_literal,
            wrap_key_range,
        };
    }
    #[cfg(any(test, feature = "testkit"))]
    pub mod statement_truth {
        pub use crate::source::statement_truth::{
            Class, Corpus, Direction, Known, Row, corpora, ledger_failures, per_item,
        };
    }
    pub mod value_checksum {
        pub use crate::source::value_checksum::{
            CHECKSUM_RENDER_ID, CellSource, Fold, ListElem, array_checksum, arrow_batch_checksums,
            arrow_batch_checksums_keyed, coverage_skips, reread_column_checksums, source_checksums,
            verify,
        };
        #[cfg(any(test, feature = "testkit"))]
        pub mod samples {
            pub use crate::source::value_checksum::samples::schema3;
        }
    }
}
