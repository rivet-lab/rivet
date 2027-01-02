//! `rivet reconcile` — partition/window reconciliation (Epic F).

use crate::access::RunSessions;
use std::collections::BTreeMap;
use std::path::Path;

use crate::config::{Config, ExportConfig};
use crate::error::Result;
use crate::pipeline::chunked;
use crate::pipeline::incarnation;
use crate::pipeline::planning;
use crate::plan::{
    ExtractionStrategy, PartitionKind, PartitionResult, ReconcileReport, ReconcileSummary,
    ResolvedRunPlan,
};
use crate::state::{ChunkTaskInfo, StateStore};

use crate::plan::partition::build_chunk_query_sql;
use crate::sql::{Statement, chunk_count_sql};

/// Output format for the reconcile report.
pub enum ReconcileOutputFormat {
    /// Human-readable summary printed to stdout.
    Pretty,
    /// Pretty-printed JSON written to the given path (or stdout if `None`).
    Json(Option<String>),
}

pub fn run_reconcile_command(
    sessions: &RunSessions,
    config_path: &str,
    export_name: &str,
    params: Option<&BTreeMap<String, String>>,
    format: ReconcileOutputFormat,
) -> Result<()> {
    let config = Config::load_with_params(config_path, params)?;
    let config_dir = Path::new(config_path)
        .parent()
        .unwrap_or_else(|| Path::new("."));

    let export = &crate::pipeline::run_set::RunSet::one(&config, export_name)?;

    let plan = planning::build_plan_coded(sessions, &config, export, config_dir, params)?;
    let plan = incarnation::bound_to_source(sessions, &plan)?.unwrap_or(plan);

    let state_path = config_dir.join(".rivet_state.db");
    let state = StateStore::open(state_path.to_str().unwrap_or(".rivet_state.db"))?;

    let report = match &plan.strategy {
        ExtractionStrategy::Chunked(_) => {
            reconcile_chunked(sessions, &plan, &state, export, config_path)?
        }
        ExtractionStrategy::TimeWindow { .. } => {
            crate::rivet_bail!(
                crate::error::codes::CLI_OPTION_UNSUPPORTED,
                "reconcile: time-window mode is not supported in v1 (Epic F). \
                 Convert to chunked mode with `chunk_by_days` for partition-level reconcile."
            );
        }
        ExtractionStrategy::Snapshot
        | ExtractionStrategy::Incremental(_)
        | ExtractionStrategy::Keyset(_) => {
            crate::rivet_bail!(
                crate::error::codes::CLI_OPTION_UNSUPPORTED,
                "reconcile: '{}' mode has no natural partitions — use `rivet run --reconcile` for a whole-export count check",
                plan.strategy.mode_label()
            );
        }
    };

    emit_report(&report, &format)?;
    enforce_reconcile_exit(&report.summary)
}

/// Exit-code contract for `rivet reconcile`.
fn enforce_reconcile_exit(summary: &ReconcileSummary) -> Result<()> {
    if summary.unknown > 0 {
        log::warn!(
            "reconcile: {} of {} partition(s) could not be verified (incomplete chunk or \
             non-integer keyset key — no source re-count); not counted as a mismatch",
            summary.unknown,
            summary.total_partitions
        );
    }
    if summary.mismatches > 0 {
        return Err(crate::error::coded(
            crate::error::codes::RUN_RECONCILE_MISMATCH,
            format!(
                "reconcile: {} of {} partition(s) disagree with the source — see the report above",
                summary.mismatches, summary.total_partitions
            ),
        ));
    }
    Ok(())
}

/// Run a reconcile pass against the latest chunk run and return the report.
pub(crate) fn reconcile_chunked_fresh(
    sessions: &RunSessions,
    plan: &ResolvedRunPlan,
    state: &StateStore,
    config_path: &str,
) -> Result<ReconcileReport> {
    reconcile_chunked_inner(sessions, plan, state, config_path)
}

fn reconcile_chunked(
    sessions: &RunSessions,
    plan: &ResolvedRunPlan,
    state: &StateStore,
    _export: &ExportConfig,
    config_path: &str,
) -> Result<ReconcileReport> {
    reconcile_chunked_inner(sessions, plan, state, config_path)
}

/// The latest chunk run of `plan`, `None` when none is recorded.
pub(crate) fn latest_chunk_run_under_this_plan(
    plan: &ResolvedRunPlan,
    state: &StateStore,
    action: &str,
    config_path: &str,
) -> Result<Option<String>> {
    let Some((run_id, stored_hash)) = state
        .progress()
        .claim(plan.progress_key())?
        .latest_chunk_run_plan()?
    else {
        return Ok(None);
    };
    if let ExtractionStrategy::Chunked(cp) = &plan.strategy {
        if seeded!("repair-under-a-changed-chunk-plan", true, false) {
            let _ = (cp, &stored_hash, action, config_path);
            state
                .progress()
                .refuse_changed_run_shape(&plan.progress_key(), &run_id)?;
        } else {
            chunked::refuse_changed_chunk_plan(
                state,
                plan,
                &run_id,
                cp,
                &stored_hash,
                action,
                config_path,
            )?;
        }
    }
    Ok(Some(run_id))
}

fn reconcile_chunked_inner(
    sessions: &RunSessions,
    plan: &ResolvedRunPlan,
    state: &StateStore,
    config_path: &str,
) -> Result<ReconcileReport> {
    let run_id = latest_chunk_run_under_this_plan(plan, state, "reconcile", config_path)?
        .ok_or_else(|| {
            crate::error::coded(
                crate::error::codes::STATE_CHUNK_RUN_MISSING,
                format!(
                    "reconcile: no chunk run recorded for export '{}'. \
                 Enable `chunk_checkpoint: true` and run the export first.",
                    plan.export_name
                ),
            )
        })?;

    let tasks = state.chunk_tasks().list_chunk_tasks_for_run(&run_id)?;
    if tasks.is_empty() {
        crate::rivet_bail!(
            crate::error::codes::INTERNAL_RUN_INVARIANT,
            "reconcile: chunk run '{}' for export '{}' has no tasks",
            run_id,
            plan.export_name
        );
    }

    let mut src = sessions.open(&plan.source)?;
    let partitions = reconcile_chunked_tasks(plan, &tasks, |chunk_query| {
        let raw = src.query_scalar(&chunk_count_sql(plan.sql_engine()?, chunk_query))?;
        Ok(raw.and_then(|s| s.trim().parse::<i64>().ok()))
    })?;

    let report = ReconcileReport::new(
        plan.export_name.clone(),
        run_id.clone(),
        plan.strategy.mode_label().to_string(),
        partitions,
    );

    if report.summary.mismatches == 0 && report.summary.unknown == 0 {
        let highest = tasks
            .iter()
            .filter(|t| t.status == "completed")
            .map(|t| t.chunk_index)
            .max();
        if let Some(idx) = highest
            && let Err(e) = state.progression().record_verified_chunked(
                &plan.export_name,
                &plan.source.state_key(),
                idx,
                &run_id,
            )
        {
            log::warn!(
                "export '{}': verified boundary update failed: {:#}",
                plan.export_name,
                e
            );
        }
    }

    Ok(report)
}

/// Pure classification of `ChunkTaskInfo`s into `PartitionResult`s.
pub(crate) fn reconcile_chunked_tasks<F>(
    plan: &ResolvedRunPlan,
    tasks: &[ChunkTaskInfo],
    mut count_source: F,
) -> Result<Vec<PartitionResult>>
where
    F: FnMut(&Statement) -> Result<Option<i64>>,
{
    let cp = match &plan.strategy {
        ExtractionStrategy::Chunked(cp) => cp,
        ExtractionStrategy::Snapshot
        | ExtractionStrategy::Incremental(_)
        | ExtractionStrategy::Keyset(_)
        | ExtractionStrategy::TimeWindow { .. } => crate::rivet_bail!(
            crate::error::codes::INTERNAL_RUN_INVARIANT,
            "reconcile_chunked_tasks requires Chunked strategy"
        ),
    };

    let mut out: Vec<PartitionResult> = Vec::with_capacity(tasks.len());
    for t in tasks {
        let exported = if t.status == "completed" {
            t.rows_written
        } else {
            None
        };

        let (Ok(start), Ok(end)) = (t.start_key.parse::<i64>(), t.end_key.parse::<i64>()) else {
            out.push(PartitionResult::classify(
                PartitionKind::Chunk,
                format!("chunk {} [{}..{}]", t.chunk_index, t.start_key, t.end_key),
                None,
                exported,
            ));
            continue;
        };

        let chunk_query = build_chunk_query_sql(
            &plan.base_query,
            &cp.column,
            start,
            end,
            cp.by_days.is_some(),
            plan.sql_engine()?,
        )?;
        let source_count = count_source(&chunk_query)?;

        out.push(PartitionResult::classify(
            PartitionKind::Chunk,
            format!("chunk {} [{}..{}]", t.chunk_index, start, end),
            source_count,
            exported,
        ));
    }
    Ok(out)
}

fn emit_report(report: &ReconcileReport, format: &ReconcileOutputFormat) -> Result<()> {
    match format {
        ReconcileOutputFormat::Pretty => {
            rivet_core::facade::console::report(|to| write_report_pretty(to, report));
        }
        ReconcileOutputFormat::Json(None) => {
            println!("{}", report.to_json_pretty()?);
        }
        ReconcileOutputFormat::Json(Some(path)) => {
            let json = report.to_json_pretty()?;
            crate::private_file::write(Path::new(path), &json).map_err(|e| {
                crate::error::coded(
                    crate::error::codes::CLI_OUTPUT_UNWRITABLE,
                    format!("cannot write reconcile report '{}': {}", path, e),
                )
            })?;
            println!("Reconcile report written to: {}", path);
        }
    }
    Ok(())
}

/// Render the human report to `w`.
fn write_report_pretty(
    w: &mut impl std::io::Write,
    report: &ReconcileReport,
) -> std::io::Result<()> {
    writeln!(w)?;
    writeln!(
        w,
        "  Export    : {}",
        crate::redact::one_line(&report.export_name)
    )?;
    writeln!(
        w,
        "  Run       : {}",
        crate::redact::one_line(&report.run_id)
    )?;
    writeln!(w, "  Strategy  : {}", report.strategy)?;
    writeln!(
        w,
        "  Partitions: {} ({} match, {} mismatch, {} unknown)",
        report.summary.total_partitions,
        report.summary.matches,
        report.summary.mismatches,
        report.summary.unknown,
    )?;
    writeln!(
        w,
        "  Rows      : source {} / exported {}",
        report.summary.total_source_rows, report.summary.total_exported_rows,
    )?;

    writeln!(
        w,
        "  Evidence  : source COUNT(*) per window vs the per-chunk counts rivet \
         RECORDED (state DB), not a re-read of the parts"
    )?;
    writeln!(
        w,
        "              to check the files themselves: rivet validate --depth full"
    )?;

    let repair = report.repair_candidates();
    if repair.is_empty() {
        writeln!(w, "  Status    : all partitions match")?;
    } else {
        writeln!(w, "  Repair candidates:")?;
        for p in repair {
            writeln!(w, "    • {} — {}", p.identifier, format_status_note(p))?;
        }
    }
    writeln!(w)
}

fn format_status_note(p: &PartitionResult) -> String {
    let s = match (p.source_count, p.exported_count) {
        (Some(s), Some(e)) => format!("source={s}, exported={e}"),
        (Some(s), None) => format!("source={s}, exported=n/a"),
        (None, Some(e)) => format!("source=n/a, exported={e}"),
        (None, None) => "no counts".to_string(),
    };
    if p.note.is_empty() {
        s
    } else {
        format!("{s} ({})", p.note)
    }
}

#[cfg(test)]
mod tests {
    use crate::pipeline::chunked;
    use crate::pipeline::reconcile_cmd::{
        ReconcileOutputFormat, emit_report, enforce_reconcile_exit, reconcile_chunked_inner,
        reconcile_chunked_tasks, run_reconcile_command, write_report_pretty,
    };
    use crate::plan::test_support::test_plan;
    use crate::plan::{ReconcileReport, ReconcileSummary, ResolvedRunPlan};
    use crate::state::StateStore;

    /// The command refuses an export the config does not name, before any source or state is opened.
    #[test]
    fn reconcile_of_an_unknown_export_is_refused_by_code() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rivet.yaml");
        std::fs::write(
            &path,
            "source: { type: postgres, url: \"postgresql://u:p@127.0.0.1:1/db\" }\n\
             exports:\n\
             \x20 - name: orders\n    table: orders\n    mode: chunked\n    chunk_column: id\n\
             \x20   chunk_size: 10\n    chunk_checkpoint: true\n    format: parquet\n\
             \x20   destination: { type: local, path: ./out/orders }\n",
        )
        .unwrap();
        let err = run_reconcile_command(
            crate::pipeline::test_sessions(),
            path.to_str().unwrap(),
            "absent",
            None,
            ReconcileOutputFormat::Pretty,
        )
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_CLI_EXPORT_UNKNOWN", 1);
    }
    use crate::config::{CompressionType, DestinationConfig, DestinationType, SourceConfig};
    use crate::plan::{ChunkedPlan, ExtractionStrategy};
    use crate::state::ChunkTaskInfo;

    fn chunked_plan() -> ResolvedRunPlan {
        ResolvedRunPlan {
            base_query: crate::sql::Statement::in_test("SELECT * FROM orders"),
            strategy: ExtractionStrategy::Chunked(ChunkedPlan {
                column: "id".into(),
                chunk_size: 100,
                chunk_count: None,
                parallel: 1,
                by_days: None,
                checkpoint: true,
                max_attempts: 3,
            }),
            compression: CompressionType::Zstd,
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

    fn task(idx: i64, start: &str, end: &str, status: &str, rows: Option<i64>) -> ChunkTaskInfo {
        ChunkTaskInfo {
            chunk_index: idx,
            start_key: start.into(),
            end_key: end.into(),
            status: status.into(),
            attempts: 1,
            last_error: None,
            rows_written: rows,
            file_name: None,
        }
    }

    #[test]
    fn matches_and_mismatches_are_classified() {
        let plan = chunked_plan();
        let tasks = vec![
            task(0, "1", "100", "completed", Some(42)),
            task(1, "101", "200", "completed", Some(30)),
        ];
        let mut n = 0;
        let parts = reconcile_chunked_tasks(&plan, &tasks, |_q| {
            n += 1;
            Ok(Some(if n == 1 { 42 } else { 33 }))
        })
        .unwrap();

        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0].status, crate::plan::PartitionStatus::Match);
        assert_eq!(parts[1].status, crate::plan::PartitionStatus::Mismatch);
        assert_eq!(parts[1].source_count, Some(33));
        assert_eq!(parts[1].exported_count, Some(30));
    }

    #[test]
    fn unfinished_task_is_unknown_and_does_not_hide_source_count() {
        let plan = chunked_plan();
        let tasks = vec![task(0, "1", "100", "failed", None)];
        let parts = reconcile_chunked_tasks(&plan, &tasks, |_q| Ok(Some(42))).unwrap();
        assert_eq!(parts[0].status, crate::plan::PartitionStatus::Unknown);
        assert_eq!(parts[0].source_count, Some(42));
        assert_eq!(parts[0].exported_count, None);
    }

    #[test]
    fn unparseable_chunk_keys_are_unknown_without_source_lookup() {
        let plan = chunked_plan();
        let tasks = vec![task(0, "alpha", "omega", "completed", Some(5))];
        let mut called = false;
        let parts = reconcile_chunked_tasks(&plan, &tasks, |_q| {
            called = true;
            Ok(Some(99))
        })
        .unwrap();
        assert!(
            !called,
            "reconcile must skip source count for unparseable chunk keys"
        );
        assert_eq!(parts[0].status, crate::plan::PartitionStatus::Unknown);
        assert_eq!(parts[0].exported_count, Some(5));
    }

    #[test]
    fn chunk_query_passes_through_chunked_math() {
        let plan = chunked_plan();
        let tasks = vec![task(0, "10", "20", "completed", Some(5))];
        let mut captured = String::new();
        reconcile_chunked_tasks(&plan, &tasks, |q| {
            captured = q.to_string();
            Ok(Some(5))
        })
        .unwrap();
        assert!(captured.contains("BETWEEN 10 AND 20"), "got: {captured}");
        assert!(
            captured.contains("\"id\""),
            "identifier must be quoted: {captured}"
        );
    }

    fn summary(matches: usize, mismatches: usize, unknown: usize) -> ReconcileSummary {
        ReconcileSummary {
            total_partitions: matches + mismatches + unknown,
            matches,
            mismatches,
            unknown,
            total_source_rows: 0,
            total_exported_rows: 0,
        }
    }

    #[test]
    fn reconcile_exit_fails_on_mismatch() {
        let err = enforce_reconcile_exit(&summary(3, 1, 0)).unwrap_err();
        assert!(
            err.to_string().contains("disagree with the source"),
            "got: {err}"
        );
        assert_eq!(
            crate::error::classify_exit(&err),
            3,
            "a reconcile mismatch must classify as data-integrity (exit 3)"
        );
    }

    #[test]
    fn reconcile_exit_passes_when_all_match() {
        assert!(enforce_reconcile_exit(&summary(4, 0, 0)).is_ok());
    }

    #[test]
    fn reconcile_exit_does_not_fail_on_unknown_only() {
        assert!(enforce_reconcile_exit(&summary(2, 0, 3)).is_ok());
    }

    #[test]
    fn reconcile_exit_fails_when_mismatch_and_unknown_coexist() {
        assert!(enforce_reconcile_exit(&summary(0, 1, 2)).is_err());
    }

    /// `emit_report` must actually EMIT — the dispatcher, not just the writer.
    #[test]
    fn emit_report_actually_writes_the_json_report() {
        let report = ReconcileReport::new(
            "orders".into(),
            "run_j".into(),
            "chunked".into(),
            Vec::new(),
        );
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("report.json");
        emit_report(
            &report,
            &ReconcileOutputFormat::Json(Some(path.to_string_lossy().into_owned())),
        )
        .expect("emit_report must succeed");

        let body = std::fs::read_to_string(&path)
            .expect("emit_report must have WRITTEN the file, not merely returned Ok");
        let v: serde_json::Value = serde_json::from_str(&body).expect("valid JSON");
        assert_eq!(
            v["export_name"].as_str(),
            Some("orders"),
            "the emitted document must be this report; got:\n{body}"
        );
    }

    /// The report must reach the operator, and must NAME its evidence.
    #[test]
    fn the_pretty_report_names_what_it_compared() {
        let report = ReconcileReport::new(
            "orders".into(),
            "run_x".into(),
            "chunked".into(),
            Vec::new(),
        );
        let mut buf: Vec<u8> = Vec::new();
        write_report_pretty(&mut buf, &report).unwrap();
        let out = String::from_utf8(buf).expect("the report is utf-8");

        assert!(
            out.contains("Export    : orders") && out.contains("Run       : run_x"),
            "the report must reach the operator at all; got:\n{out}"
        );
        assert!(
            out.contains("Evidence"),
            "the report must name what it compared; got:\n{out}"
        );
        assert!(
            out.contains("RECORDED") && out.contains("not a re-read"),
            "and must say the right-hand number is rivet's own record rather than \
             a re-read of the parts — that distinction is the whole point; got:\n{out}"
        );
        assert!(
            out.contains("rivet validate --depth full"),
            "and must point at the check that DOES read the files; got:\n{out}"
        );
    }

    #[test]
    fn reconcile_without_a_recorded_chunk_run_is_refused_by_code() {
        let state = StateStore::open_in_memory().unwrap();
        let err = reconcile_chunked_inner(
            crate::pipeline::test_sessions(),
            &chunked_plan(),
            &state,
            "rivet.yaml",
        )
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_STATE_CHUNK_RUN_MISSING", 1);
    }

    /// The stored run was planned under another chunk plan (another `chunk_column`, here).
    #[test]
    fn reconcile_under_a_changed_chunk_plan_is_refused_by_code() {
        let state = StateStore::open_in_memory().unwrap();
        let plan = chunked_plan();
        let ExtractionStrategy::Chunked(cp) = &plan.strategy else {
            unreachable!()
        };
        let mut by_other_id = cp.clone();
        by_other_id.column = "other_id".into();
        let stored = chunked::chunk_plan_hash(&plan, &by_other_id);
        state
            .chunk_runs()
            .create_chunk_run("run_1", "orders", &stored, 3)
            .unwrap();
        let err = reconcile_chunked_inner(
            crate::pipeline::test_sessions(),
            &plan,
            &state,
            "rivet.yaml",
        )
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_STATE_CHUNK_PLAN_CHANGED", 5);
        let said = format!("{err:#}");
        for want in [
            "chunk_column",
            "cannot reconcile it",
            "`rivet state reset-chunks -c rivet.yaml -e orders`",
        ] {
            assert!(said.contains(want), "{want} in {said}");
        }
        let same = chunked::chunk_plan_hash(&plan, cp);
        let state = StateStore::open_in_memory().unwrap();
        state
            .chunk_runs()
            .create_chunk_run("run_2", "orders", &same, 3)
            .unwrap();
        let err = reconcile_chunked_inner(
            crate::pipeline::test_sessions(),
            &plan,
            &state,
            "rivet.yaml",
        )
        .unwrap_err();
        assert_ne!(
            crate::error::error_code(&err),
            Some("RIVET_STATE_CHUNK_PLAN_CHANGED"),
            "the plan the latest run had is not refused: {err:#}"
        );
    }

    /// The stored run was opened under another byte-shaping setting (`compression`, here).
    #[test]
    fn reconcile_under_a_changed_run_shape_is_refused_by_code() {
        let plan = chunked_plan();
        let ExtractionStrategy::Chunked(cp) = &plan.strategy else {
            unreachable!()
        };
        let mut was = plan.clone();
        was.compression = crate::config::CompressionType::Snappy;
        assert_ne!(was.compression, plan.compression, "the fixture differs");
        let hash = chunked::chunk_plan_hash(&plan, cp);
        let state = StateStore::open_in_memory().unwrap();
        state
            .chunk_runs()
            .open_chunk_run(&was.progress_key(), "run_1", &hash, 3, &[(1, 10)])
            .unwrap();
        let err = reconcile_chunked_inner(
            crate::pipeline::test_sessions(),
            &plan,
            &state,
            "rivet.yaml",
        )
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_STATE_RUN_SHAPE_CHANGED", 5);
        let said = format!("{err:#}");
        assert!(said.contains("`compression`"), "{said}");
        assert!(
            said.contains("rivet state reset-chunks -c <config> --export orders"),
            "{said}"
        );
        let state = StateStore::open_in_memory().unwrap();
        state
            .chunk_runs()
            .open_chunk_run(&plan.progress_key(), "run_2", &hash, 3, &[(1, 10)])
            .unwrap();
        let err = reconcile_chunked_inner(
            crate::pipeline::test_sessions(),
            &plan,
            &state,
            "rivet.yaml",
        )
        .unwrap_err();
        assert_ne!(
            crate::error::error_code(&err),
            Some("RIVET_STATE_RUN_SHAPE_CHANGED"),
            "the shape the run had is not refused: {err:#}"
        );
    }
}
