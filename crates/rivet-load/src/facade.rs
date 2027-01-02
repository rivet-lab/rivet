//! The public surface of rivet-load: every item named outside the crate, by module path.

pub mod load {
    pub use crate::load::{
        Append, Ask, CdcLoadReport, ChangelogDrift, ChangelogTarget, CompactReport, GcsStore,
        HeldType, JobLeft, JobWaitTimeout, LoadMode, LoadReport, Missing, ObjectKind, Ownership,
        Refused, Seen, ShapeControl, StoreWriter, TargetLoader, adopt_full_load_table, adoptable,
        before_write, check_loaded_rows, check_staged_rows, column_list, create_current_view,
        ensure_safe_load_uris, ensure_target_own, is_busy_status, is_safe_load_ident,
        no_attempt_made, open_store, probe_load_target, probe_with, refuse_stale_buffer, refused,
        rows_added, run_load, run_load_buffer, run_load_cdc, run_load_incremental, scheme_of,
        split_object_uri, truncate, validate_specs, warehouse_http_code, warehouse_http_error,
    };
    pub mod cdc {
        pub use crate::load::cdc::{
            CompactOrder, CursorKey, DELETE_FLAG_COLUMN, SEQ_COLUMN, absent_as_deleted_sql,
            dedup_view_sql, flag_spec, inc_dedup_view_sql, is_meta_column, is_reserved_column,
            key_equality, merge_inputs, meta_column_specs, meta_spec, rank_held_below_sql,
            replace_compact_sql, rows_without_sql, winners_sql,
        };
    }
    pub mod compact {
        pub use crate::load::compact::{
            CompactArgs, CompactGate, base_rows_after, compact_gate, compact_gate_of,
            compact_order_of, compact_preflight, compact_skip_reason, run_compacts, several_failed,
        };
    }
    pub mod ledger {
        pub use crate::load::ledger::{
            closing_status, ledger_load_id, ledger_status, ownership_of, target_of,
        };
    }
    pub mod looks {
        pub use crate::load::looks::{Look, Looks};
    }
    pub mod run_specs {
        pub use crate::load::run_specs::RunSpecs;
    }
    pub mod renamed {
        pub use crate::load::renamed::{
            HeldColumn, PartGroup, RenameControl, Renames, name_taken_over,
        };
    }
    pub mod orchestrate {
        pub use crate::load::orchestrate::{
            IncrementalReport, Ledger, LegLedger, LoadArgs, LoadCtx, LoadInputs, LoadJob, LogPass,
            SplitRuns, TableLease, active_run_note, address_of, aggregate_load_failures,
            append_passes, buffer_uris, build_missing_base, cdc_done_line, cdc_ok_line, cdc_work,
            cleanable_runs, closing_record_applies, conflicting_source_ident, consumable_run_ids,
            empty_prefix_note, execute_load, failures_of, filled_specs, full_done_line, full_leg,
            generate_run_id, holds_whole_table_pass, is_baseline_leg, journals_of,
            load_incremental_job, load_one_cdc_base, needs_source_engine, no_outcome_error,
            no_success_note, nothing_to_load, open_state, ownership_after_leg, prepare_load,
            rebaseline_refusal, rebaseline_shape, rebaseline_stop, rebuild_note,
            refuse_a_second_baseline, remaining_run_ids, require_pk, resolve_run_id, run_loads,
            runs_by_pass, snapshot_over_full_table, snapshot_over_full_table_refusal,
            snapshot_over_full_table_stop, source_conflict_refusal, spec_manifest_column_drift,
            split_runs, take_table_lease, up_to_date_label, up_to_date_line,
            whole_pass_into_buffer_note, whole_table_run_joins_the_log, whole_table_run_note,
        };
    }
    pub mod key_change {
        pub use crate::load::key_change::refuse_merge_by_another_key;
    }
    pub mod merge {
        pub use crate::load::merge::{
            Exported, Merge, MergeControl, Merged, Rewritten, Swept, load_by_merge,
        };
    }
    pub mod missing_tables {
        pub use crate::load::missing_tables::refuse_missing_table;
    }
    pub mod move_target {
        pub use crate::load::move_target::move_target;
    }
    pub mod part_lists {
        pub use crate::load::part_lists::{first_null_list, list_columns, null_list_remedy};
    }
    pub mod part_pos {
        pub use crate::load::part_pos::{column_batches, head_positions};
    }
    pub mod partition_budget {
        pub use crate::load::partition_budget::{
            MAX_PARTITIONS_PER_JOB, budgeted_uris, partition_budget_ok, plan_load_batches,
            read_footer,
        };
    }
    pub mod pin {
        pub use crate::load::pin::{
            late_runs_refusal, late_runs_stop, listing_pin, pin_plan_to_its_run, respelled_refusal,
            respelled_stop, runs_loaded_with_the_pin, runs_older_than, skipped_runs_note,
        };
    }
    pub mod plan {
        pub use crate::load::plan::{
            CdcLayout, Clustering, Granularity, KeyColumns, LoadMode, LoadPlan, LoadSection,
            LoadTarget, PartitionForm, PartitionKey, PartitionSpec, Rename, Selection, SpecFit,
            TablePartition, admit_load_shape, base_carries_delete_flag, base_type,
            build_plans_keyed, check_spec_fit, file_name, fold_lookalike_columns,
            hourly_limit_warning, hourly_partitions_outlive_the_table, list_or_none, load_mode_of,
            lookalike_spelling_changes, moving_partition_warning, plan_loads,
            refuse_renamed_shape_column, reject_duplicate_target_tables, resolve_keys,
            resolve_load_prefix, resolve_partition, resolved_deleted_flag, resolved_layout,
            resolved_partition, retype_plan, table_load_prefix, units_of, warehouse_table_name,
        };
        #[cfg(any(test, feature = "testkit"))]
        pub use crate::load::plan::{build_plans, test_plan};
    }
    pub mod reconcile {
        pub use crate::load::reconcile::{
            LoadIntegrity, active_running_run_ids, fetch_manifests_keyed, gc_orphans, reconcile,
            select_load_keys,
        };
    }
    pub mod result {
        pub use crate::load::result::{
            Address, DmlCounts, JobJournal, Report, TableDone, TableResult, WarehouseJob, Work,
            table_result,
        };
    }
    pub mod staging {
        pub use crate::load::staging::{
            Cleanup, CleanupVerdict, bucket_writers, cleanup_keys, cleanup_target,
            cleanup_target_leased, cleanup_verdict, ledger_says_active, maybe_cleanup,
            maybe_gc_orphans, prefix_has_active_run, prefix_is_active, still_writing,
        };
    }
    pub mod target {
        pub use crate::load::target::{
            DraftLine, LoadDraft, Targets, TypeClash, Warehouse, Warehouses, no_shape_control_note,
        };
    }
    pub mod target_range {
        pub use crate::load::target_range::{
            FOOTER_READERS, Ranges, map_footers, refuse_null_lists, refuse_outside_ranges,
        };
    }
}
pub mod load_settings {
    pub use crate::load_settings::{
        CdcLayout, LoadMode, RecordedKeys, continued_key, keyset_continued_key, load_mode_of,
        resolved_deleted_flag, resolved_layout, resolved_partition,
    };
}
pub mod rollover {
    pub use crate::rollover::{
        MAX_PARTITIONS_PER_JOB, NULL_BUCKET, PARTITION_BUCKETS_KEY, PartitionRollover,
        PartitionUnit, bucket_of, partition_buckets_note, rows_that_fit, to_epoch_seconds,
    };
}
pub mod type_report {
    pub use crate::type_report::{
        ExportTypeReport, TypeReportRow, load_type_reports, print_table, report_from_mappings,
    };
}
