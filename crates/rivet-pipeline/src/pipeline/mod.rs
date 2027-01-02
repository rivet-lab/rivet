//! **Layer: Coordinator** (planning → execution → persistence/observability)

mod aggregate;
mod apply_cmd;
pub(crate) mod cdc;
mod cdc_added;
pub(crate) mod cdc_admission;
pub(crate) mod cdc_job;
mod cdc_position;
pub(crate) mod cdc_release;
mod cdc_tables;
pub(crate) mod chunked;
#[doc(hidden)]
pub use chunked::run_lease_key;
mod changed_columns;
mod cli;
mod column_moves;
mod column_replay;
pub(crate) mod commit;
mod dead_parts;
mod due_delivery;
mod finalize;
pub(crate) use sink::batch_partition_buckets;
mod fan_in;
mod flow_item;
pub(crate) mod frame;
mod governor;
mod incarnation;
pub(crate) mod ipc;
pub(crate) mod job;
mod key_space;
mod keyset;
mod load_spec;
mod lost_state;
mod manifest_reconcile;
pub(crate) mod manifest_writer;
mod nulled_dates;
mod open_columns;
pub(crate) mod parallel_children;
pub(crate) mod parent_ui;
mod part_file;
mod partition_expand;
mod plan_cmd;
pub(crate) mod planning;
pub(crate) mod pool;
mod prefix_gate;
mod prefix_verdict;
pub(crate) mod progress;
mod quality_readback;
mod reconcile_cmd;
mod refilled;
mod renamed;
pub(crate) mod repair_cmd;
pub(crate) mod report;
mod restore;
mod resume_decisions;
/// The runners' names for the retry classifier in `error` and the backoff in `tuning`.
pub(crate) mod retry {
    pub(crate) use crate::error::retry::is_transient;
    pub(crate) use crate::error::retry::{Attempt, should_retry};
    pub use crate::error::retry::{RetryClass, classify_error};
    pub(crate) use crate::tuning::retry_backoff_ms;
    /// How long the first retry waits; each further one waits twice as long. A unit test waits for none.
    pub(crate) const RETRY_BACKOFF_MS: u64 = if cfg!(test) { 0 } else { 2_000 };
}
pub(crate) mod run;
pub(crate) mod run_set;
mod run_store;
mod schema_drift;
pub(crate) mod sessions;
mod single;
mod sink;
mod slot_cmd;
pub(crate) mod split;
mod stored_progress;
mod summary;
#[cfg(test)]
mod test_warehouse;
mod unit_driver;
pub use rivet_core::facade::runner::{BatchRunner, UnitPhase};
pub(crate) mod validate;
pub(crate) mod validate_cmd;
pub(crate) mod validate_manifest;
mod validate_positions;
pub(crate) mod validate_source;
mod value_readback;

pub use apply_cmd::run_apply_command;
pub use cli::{
    accept_state, finish_run, reset_chunk_checkpoint, reset_chunk_checkpoints_stuck, reset_state,
    show_chunk_checkpoint, show_files, show_journal, show_metrics, show_progression, show_state,
};
pub use plan_cmd::{PlanOutputFormat, run_plan_command};
pub use reconcile_cmd::{ReconcileOutputFormat, run_reconcile_command};
pub use repair_cmd::{RepairOutputFormat, RepairReportSource, run_repair_command};
pub use slot_cmd::move_slot;
pub use validate_cmd::{ValidateOutputFormat, ValidateTarget, run_validate_command};
pub use validate_manifest::ValidateDepth;

pub use summary::RunSummary;

pub(crate) use job::run_export_job_with_chunk_source;
#[cfg(test)]
#[allow(unused_imports)]
pub(crate) use retry::is_transient;

#[doc(hidden)]
pub mod for_tests {
    pub use crate::pipeline::chunked::generate_chunks;
    pub use crate::pipeline::manifest_writer::{
        Commit, Delivery, ManifestBuilder, Marker, write_manifest, write_manifest_as,
    };
    pub use crate::pipeline::prefix_verdict::{
        Foreign, GonePart, ModeClass, PartRange, PrefixEvidence, PrefixVerdict, Read, ReadStep,
        Refusal, ResumeAction, StateView, VerdictKind, inspect, resume_action,
    };
    pub use crate::pipeline::report::{RunReport, report_dir, write_run_report};
    pub use crate::pipeline::resume_decisions::{
        PartDecision, QuarantineReason, ResumeDecision, ResumePlan, build_resume_plan,
    };
    pub use crate::pipeline::retry::{RetryClass, classify_error};
    pub use crate::pipeline::validate::validate_output;
    pub use crate::pipeline::validate_manifest::{
        Failure as ManifestVerificationFailure, ManifestVerification, verify_at_destination,
    };
    pub use crate::plan::build_time_window_query;
}

#[cfg(test)]
pub(crate) mod connecting_engine;

/// What the bin assembles and hands to the pipeline as a value (ADR-0044 rule 7): who answers for each source and for each warehouse.
#[derive(Debug, Clone, Copy)]
pub struct Assembly {
    pub engines: crate::source::engine_interface::Engines,
    pub warehouses: crate::load::target::Warehouses,
}

/// Both assemblies of a pipeline unit test.
#[cfg(test)]
pub(crate) const TEST_ASSEMBLY: Assembly = Assembly {
    engines: TEST_ENGINES,
    warehouses: test_warehouse::TEST_WAREHOUSES,
};

/// The engine assembly of a pipeline unit test: every engine answers its identity and refuses every read.
#[cfg(test)]
pub(crate) const TEST_ENGINES: crate::source::engine_interface::Engines =
    crate::source::engine_interface::Engines {
        of: test_engine,
        all: test_engines,
    };

/// The test engine that answers for `source_type`.
#[cfg(test)]
fn test_engine(
    source_type: crate::config::SourceType,
) -> &'static dyn crate::source::engine_interface::EngineInterface {
    use crate::config::SourceType;
    use crate::source::engine_interface::ReadsNothing;
    static POSTGRES: ReadsNothing = ReadsNothing(crate::types::UnreadTypes(SourceType::Postgres));
    static MYSQL: ReadsNothing = ReadsNothing(crate::types::UnreadTypes(SourceType::Mysql));
    static MSSQL: ReadsNothing = ReadsNothing(crate::types::UnreadTypes(SourceType::Mssql));
    static ORACLE: ReadsNothing = ReadsNothing(crate::types::UnreadTypes(SourceType::Oracle));
    static MONGO: ReadsNothing = ReadsNothing(crate::types::UnreadTypes(SourceType::Mongo));
    match source_type {
        SourceType::Postgres => &POSTGRES,
        SourceType::Mysql => &MYSQL,
        SourceType::Mssql => &MSSQL,
        SourceType::Oracle => &ORACLE,
        SourceType::Mongo => &MONGO,
    }
}

/// Every test engine, in `SourceType::ALL` order.
#[cfg(test)]
fn test_engines() -> &'static [&'static dyn crate::source::engine_interface::EngineInterface] {
    static ALL: std::sync::LazyLock<
        Vec<&'static dyn crate::source::engine_interface::EngineInterface>,
    > = std::sync::LazyLock::new(|| {
        crate::config::SourceType::ALL
            .into_iter()
            .map(test_engine)
            .collect()
    });
    &ALL
}

pub(crate) use run::multi_export_mode;
pub use run::{RunOptions, run};

pub(crate) use crate::config::resolve::format_bytes;

/// Strip the trailing recovery-hint portion of a chunked-pipeline error message produced by `pipeline::chunked`.
pub fn strip_chunked_recovery_hint(msg: &str) -> (&str, bool) {
    let cut = msg
        .rfind("`rivet ")
        .and_then(|last| msg.get(..last)?.split_once("; "));
    match cut {
        Some((head, _)) => (head, true),
        None => (msg, false),
    }
}

/// Truncate `s` to at most `max_chars` Unicode characters, appending `…` when truncated.
pub(crate) fn clamp_line(s: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    if s.chars().count() <= max_chars {
        return s.to_string();
    }
    let keep = max_chars - 1;
    let mut out: String = s.chars().take(keep).collect();
    out.push('…');
    out
}

#[cfg(test)]
mod tests {
    use crate::config::SourceConfig;
    use crate::pipeline::summary::RunSummary;
    use crate::pipeline::{aggregate, clamp_line, job, strip_chunked_recovery_hint};
    use crate::plan::test_support::test_plan;
    use crate::plan::{
        CompressionType, DestinationConfig, DestinationType, DiagnosticLevel, ExtractionStrategy,
        ResolvedRunPlan, validate_plan,
    };

    #[test]
    fn strip_chunked_recovery_hint_strips_use_form() {
        let m = "export 'users': chunk checkpoint run 'users_x' still in progress; \
                 use `rivet run --config foo.yaml --export users --resume` or \
                 `rivet state reset-chunks --config foo.yaml --export users`";
        let (cause, hinted) = strip_chunked_recovery_hint(m);
        assert!(hinted);
        assert_eq!(
            cause,
            "export 'users': chunk checkpoint run 'users_x' still in progress"
        );
    }

    #[test]
    fn strip_chunked_recovery_hint_strips_fix_errors_form() {
        let m = "3 chunk task(s) of export 'a' not completed; fix the cause, then \
                 `rivet run --config c.yaml --export a --resume`, or inspect \
                 `rivet state chunks --config c.yaml --export a`: export 'a': chunk checkpoint \
                 errors:\nchunk 1: boom";
        let (cause, hinted) = strip_chunked_recovery_hint(m);
        assert!(hinted);
        assert_eq!(cause, "3 chunk task(s) of export 'a' not completed");
    }

    #[test]
    fn strip_chunked_recovery_hint_passthrough_when_no_hint() {
        let m = "export 'q': source connection refused; retry exhausted";
        let (cause, hinted) = strip_chunked_recovery_hint(m);
        assert!(!hinted);
        assert_eq!(cause, m);
    }

    /// The hint stripper as it read the text through 0.31.0: the tail re-read from every `; `.
    fn reference_strip_hint(msg: &str) -> (&str, bool) {
        let mut pos = 0;
        while let Some(off) = msg[pos..].find("; ") {
            let abs = pos + off;
            if msg[abs + 2..].contains("`rivet ") {
                return (&msg[..abs], true);
            }
            pos = abs + 2;
        }
        (msg, false)
    }

    /// The hostile shapes of error text, about `mb` bytes each, with the `(cause length, hinted)` the stripper must give.
    fn hint_shapes(mb: usize) -> Vec<(&'static str, String, (usize, bool))> {
        let seps = "; ".repeat(mb / 2);
        let spaced = ("x".repeat(62) + "; ").repeat(mb / 64);
        vec![
            ("a megabyte of `; `", seps.clone(), (seps.len(), false)),
            (
                "a megabyte of `; ` then a hint",
                seps.clone() + "use `rivet run`",
                (0, true),
            ),
            ("`; ` every 64 bytes", spaced.clone(), (spaced.len(), false)),
            (
                "`; ` every 64 bytes then a hint",
                spaced.clone() + "`rivet run`",
                (62, true),
            ),
            (
                "a megabyte of hints",
                "`rivet ".repeat(mb / 7),
                (mb / 7 * 7, false),
            ),
            (
                "a megabyte cause then a hint",
                "e".repeat(mb) + "; use `rivet run`",
                (mb, true),
            ),
        ]
    }

    /// Hostile error text is read in one pass: the exact cut at a CPU cost that grows with the input.
    #[test]
    fn the_hint_stripper_is_linear_on_a_hostile_megabyte() {
        use crate::test_budget::{SCALE, SMALL, linear_cost};
        for ((label, small, want_small), (_, large, want_large)) in hint_shapes(SMALL)
            .into_iter()
            .zip(hint_shapes(SMALL * SCALE))
        {
            let (got_small, got_large) = linear_cost(label, small, large, |input: &String| {
                let (cause, hinted) = strip_chunked_recovery_hint(input);
                (cause.len(), hinted)
            });
            assert_eq!(got_small, want_small, "{label}: small");
            assert_eq!(got_large, want_large, "{label}: large");
        }
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig {
            cases: 4096, ..Default::default()
        })]

        /// Any text of separators, backticks, `rivet` and multi-byte characters is cut exactly where the re-reading stripper cut it.
        #[test]
        fn the_hint_stripper_matches_its_reference_on_any_text(text in "(; |`rivet |`|;| |rivet|a|é|—){0,24}") {
            proptest::prop_assert_eq!(strip_chunked_recovery_hint(&text), reference_strip_hint(&text), "{:?}", text);
        }

        /// Arbitrary UTF-8 is cut or returned whole, never a panic.
        #[test]
        fn any_utf8_error_text_is_stripped_without_a_panic(text in "\\PC{0,64}") {
            let (cause, hinted) = strip_chunked_recovery_hint(&text);
            proptest::prop_assert!(text.starts_with(cause) && (hinted || cause == text));
        }
    }

    #[test]
    fn clamp_line_truncates_with_ellipsis() {
        assert_eq!(clamp_line("short", 80), "short");
        assert_eq!(clamp_line("hello world", 8), "hello w…");
        let s = "αβγδ".repeat(50);
        let out = clamp_line(&s, 10);
        assert_eq!(out.chars().count(), 10);
        assert!(out.ends_with('…'));
    }

    fn minimal_plan() -> ResolvedRunPlan {
        ResolvedRunPlan {
            export_name: "test_export".into(),
            compression: CompressionType::default(),
            destination: DestinationConfig {
                destination_type: DestinationType::Local,
                path: Some("./out".into()),
                ..Default::default()
            },
            source: SourceConfig {
                url: Some("postgresql://localhost/test".into()),
                ..test_plan().source
            },
            shape_drift_warn_factor: 2.0,
            ..test_plan()
        }
    }

    #[test]
    fn test_run_summary_fields() {
        let plan = minimal_plan();
        let summary = RunSummary::new(&plan);
        assert_eq!(summary.export_name, "test_export");
        assert_eq!(summary.status, "running");
        assert_eq!(summary.total_rows, 0);
        assert_eq!(summary.files_produced, 0);
        assert_eq!(summary.tuning_profile, "");
        assert_eq!(summary.batch_size, 10_000);
        assert_eq!(summary.format, "parquet");
        assert_eq!(summary.mode, "full");
        assert!(
            summary.run_id.starts_with("test_export_"),
            "run_id should start with export name, got: {}",
            summary.run_id
        );
    }

    /// `RunSummary::new()` must immediately record a `PlanResolved` event as the first journal entry.
    #[test]
    fn run_summary_new_records_plan_resolved_as_first_event() {
        let plan = minimal_plan();
        let summary = RunSummary::new(&plan);

        assert!(
            !summary.journal.entries.is_empty(),
            "journal must have at least one entry after RunSummary::new()"
        );
        assert!(
            matches!(
                summary.journal.entries[0].event,
                crate::journal::RunEvent::PlanResolved(_)
            ),
            "first journal event must be PlanResolved, got: {:?}",
            summary.journal.entries[0].event
        );
    }

    /// The `PlanSnapshot` recorded inside `PlanResolved` must faithfully capture key fields from the `ResolvedRunPlan`.
    #[test]
    fn run_summary_plan_snapshot_matches_plan_fields() {
        let plan = minimal_plan();
        let summary = RunSummary::new(&plan);

        let snap = summary
            .journal
            .plan_snapshot()
            .expect("plan_snapshot() must be Some after RunSummary::new()");

        assert_eq!(snap.export_name, plan.export_name);
        assert_eq!(snap.validate, plan.validate);
        assert_eq!(snap.reconcile, plan.reconcile);
        assert_eq!(snap.resume, plan.resume);
        assert_eq!(snap.batch_size, plan.tuning.batch_size);
    }

    /// The journal's `run_id` must match the `RunSummary`'s `run_id`.
    #[test]
    fn run_summary_journal_run_id_matches_summary_run_id() {
        let plan = minimal_plan();
        let summary = RunSummary::new(&plan);
        assert_eq!(
            summary.journal.run_id, summary.run_id,
            "journal run_id must match summary run_id"
        );
    }

    /// Gap 7 — `run_export_job` bails before execution when `validate_plan` returns a `Rejected` diagnostic.
    #[test]
    fn rejected_plan_produces_rejected_diagnostic_blocking_run_export_job() {
        let mut plan = minimal_plan();
        plan.destination.destination_type = DestinationType::Stdout;
        plan.max_file_size_bytes = Some(10 * 1024 * 1024);

        let diags = validate_plan(&plan);
        let rejected_count = diags
            .iter()
            .filter(|d| d.level == DiagnosticLevel::Rejected)
            .count();

        assert!(
            rejected_count > 0,
            "stdout + max_file_size must produce a Rejected diagnostic so that \
             run_export_job bails before calling run_with_reconnect; got: {:?}",
            diags
                .iter()
                .map(|d| (&d.rule, &d.level))
                .collect::<Vec<_>>()
        );
    }

    /// stdout + chunked strategy also triggers a Rejected diagnostic (check_stdout_chunked).
    #[test]
    fn rejected_plan_stdout_chunked_blocks_run_export_job() {
        use crate::plan::ChunkedPlan;
        let mut plan = minimal_plan();
        plan.destination.destination_type = DestinationType::Stdout;
        plan.strategy = ExtractionStrategy::Chunked(ChunkedPlan {
            column: "id".into(),
            chunk_size: 1000,
            chunk_count: None,
            parallel: 1,
            by_days: None,
            max_attempts: 3,
            checkpoint: false,
        });

        let diags = validate_plan(&plan);
        assert!(
            diags.iter().any(|d| d.level == DiagnosticLevel::Rejected),
            "stdout + chunked must produce a Rejected diagnostic"
        );
    }

    /// Pre-`RunSummary::new` failures (plan-build error, plan-validation rejection) still need to be aggregated.
    #[test]
    fn synthetic_failed_summary_carries_error_and_status() {
        let err = test_anyhow!("could not connect to source: timeout");
        let s = job::status::synthetic_failed_summary("orders", &err);
        assert_eq!(s.export_name, "orders");
        assert_eq!(s.status, "failed");
        assert_eq!(
            s.error_message.as_deref(),
            Some("could not connect to source: timeout")
        );
        assert!(
            s.run_id.starts_with("orders_"),
            "run_id must be derived from export name, got {}",
            s.run_id
        );
        assert_eq!(s.total_rows, 0);
        assert_eq!(s.files_produced, 0);
        assert_eq!(s.bytes_written, 0);
        assert_eq!(s.duration_ms, 0);
    }

    /// `entry_from_summary` must faithfully copy fields the aggregate cares about.
    #[test]
    fn aggregate_entry_from_summary_copies_observable_fields() {
        let plan = minimal_plan();
        let mut summary = RunSummary::new(&plan);
        summary.status = "success".into();
        summary.total_rows = 12_345;
        summary.files_produced = 3;
        summary.bytes_written = 9_876_543;
        summary.duration_ms = 5_000;

        let entry = aggregate::entry_from_summary(&summary);
        assert_eq!(entry.export_name, summary.export_name);
        assert_eq!(entry.status, "success");
        assert_eq!(entry.run_id, summary.run_id);
        assert_eq!(entry.rows, 12_345);
        assert_eq!(entry.files, 3);
        assert_eq!(entry.bytes, 9_876_543);
        assert_eq!(entry.duration_ms, 5_000);
        assert_eq!(entry.mode, summary.mode);
        assert_eq!(entry.error_message, None);
    }
}
