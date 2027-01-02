//! **Layer: Observability**

use crate::error::codes;
use crate::scalar::to_f64;
use anyhow::OrCode as _;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::journal::RunEvent;
use crate::pipeline::summary::RunSummary;

/// Compute the on-disk report directory for a run.
pub fn report_dir(config_path: &str, run_id: &str) -> PathBuf {
    let config_dir = Path::new(config_path).parent().unwrap_or(Path::new("."));
    config_dir.join(".rivet").join("runs").join(run_id)
}

/// Public, stable JSON schema for a single export run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunReport {
    pub run_id: String,
    pub export_name: String,
    pub status: String,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub duration_ms: i64,

    pub source_engine: Option<String>,
    pub destination_kind: Option<String>,
    pub format: String,
    pub compression: String,
    pub tuning_profile: String,
    pub batch_size: usize,

    pub total_rows: i64,
    pub files_produced: usize,
    pub bytes_written: u64,
    pub peak_rss_mb: i64,
    pub retries: u32,

    /// The bytes the source wrote to temporary files, on an engine that counts them.
    #[serde(rename = "pg_temp_bytes_delta")]
    pub temp_spill_bytes: Option<i64>,
    /// The label of the report's line for them.
    #[serde(skip)]
    pub temp_spill_line: &'static str,

    pub validation: Option<ValidationOutcome>,
    pub reconciliation: Option<ReconciliationOutcome>,
    pub schema_changed: Option<bool>,
    pub schema_changes: Vec<SchemaChangeEntry>,
    pub plan_warnings: Vec<PlanWarningEntry>,

    pub error_message: Option<String>,
    /// True when the run failed *and* at least one file was already committed, so resuming would skip work rather than start from zero.
    pub resumable: bool,
    /// Suggested invocation to continue an interrupted run, or `None` when the run completed successfully.
    pub resume_command: Option<String>,

    /// Apply-time context (plan_id, --force usage, bypassed checks).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub apply_context: Option<crate::pipeline::summary::ApplyContext>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidationOutcome {
    /// Composite verdict: per-file row counts pass AND, when applicable, manifest-aware verification (M5) passes.
    pub passed: bool,
    /// Embedded manifest-aware verdict (ADR-0012 M5/M6, ADR-0013 — same `--validate` flag, no new flag added).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub manifest: Option<crate::pipeline::validate_manifest::ManifestVerification>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconciliationOutcome {
    pub source_count: Option<i64>,
    pub exported_rows: i64,
    pub matched: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaChangeEntry {
    pub added: Vec<String>,
    pub removed: Vec<String>,
    pub type_changed: Vec<(String, String, String)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlanWarningEntry {
    pub rule: String,
    pub message: String,
}

impl RunReport {
    /// Project a [`RunSummary`] into the public report schema.
    pub fn from_summary(summary: &RunSummary, config_path: &str, kind: &str) -> Self {
        let (started_at, finished_at) = journal_time_bounds(summary);
        let (source_engine, destination_kind) = plan_origin(summary);
        let schema_changes = collect_schema_changes(summary);
        let plan_warnings = collect_plan_warnings(summary);

        let resume_command = resume_command(summary, config_path, kind);
        let resumable = failed_with_durable_parts(summary);

        Self {
            run_id: summary.run_id.clone(),
            export_name: summary.export_name.clone(),
            status: summary.status.clone(),
            started_at,
            finished_at,
            duration_ms: summary.duration_ms,

            source_engine,
            destination_kind,
            format: summary.format.clone(),
            compression: summary.compression.clone(),
            tuning_profile: summary.tuning_profile.clone(),
            batch_size: summary.batch_size,

            total_rows: summary.total_rows,
            files_produced: summary.files_produced,
            bytes_written: summary.bytes_written,
            peak_rss_mb: summary.peak_rss_mb,
            retries: summary.retries,

            temp_spill_bytes: summary.temp_spill.map(|spill| spill.bytes),
            temp_spill_line: summary
                .temp_spill
                .map_or("", |spill| spill.words.report_line),

            validation: summary.validated.map(|passed| ValidationOutcome {
                passed,
                manifest: summary.manifest_verification.clone(),
            }),
            reconciliation: summary.reconciled.map(|matched| ReconciliationOutcome {
                source_count: summary.source_count,
                exported_rows: summary.total_rows,
                matched,
            }),
            schema_changed: summary.schema_changed,
            schema_changes,
            plan_warnings,

            error_message: summary.error_message.clone(),
            resumable,
            resume_command,

            apply_context: summary.apply_context.clone(),
        }
    }
}

/// Write `summary.json` and `summary.md` to `.rivet/runs/<run_id>/`.
pub fn write_run_report(config_path: &str, summary: &RunSummary, kind: &str) -> Result<PathBuf> {
    let dir = report_dir(config_path, &summary.run_id);
    std::fs::create_dir_all(&dir).or_code(&codes::CLI_OUTPUT_UNWRITABLE)?;

    let report = RunReport::from_summary(summary, config_path, kind);

    let json = serde_json::to_string_pretty(&report).or_code(&codes::INTERNAL_RUN_INVARIANT)?;
    crate::private_file::write(&dir.join("summary.json"), json)
        .or_code(&codes::CLI_OUTPUT_UNWRITABLE)?;
    crate::private_file::write(&dir.join("summary.md"), render_markdown(&report))
        .or_code(&codes::CLI_OUTPUT_UNWRITABLE)?;

    Ok(dir)
}

/// A failed run that already committed parts, unless only `--reconcile` or a missing `_SUCCESS` failed it: that run read everything, so nothing is left to resume.
fn failed_with_durable_parts(summary: &RunSummary) -> bool {
    summary.status == "failed"
        && summary.files_committed > 0
        && summary.failed_after_delivery.is_none()
}

/// The command that resumes a failed run with durable parts from this entry point (`export`/`apply`/`cdc`), if any.
pub(crate) fn resume_command(
    summary: &RunSummary,
    config_path: &str,
    kind: &str,
) -> Option<String> {
    if !failed_with_durable_parts(summary) {
        return None;
    }
    let cfg = shell_quote(config_path);
    let resumable = summary.journal.plan_snapshot().is_some_and(|p| p.resumable);
    match kind {
        "export" if resumable => Some(format!(
            "rivet run --config {cfg} --export {} --resume",
            shell_quote(&summary.export_name)
        )),
        "cdc" => Some(format!("rivet run --config {cfg}")),
        _ => None,
    }
}

fn journal_time_bounds(summary: &RunSummary) -> (Option<String>, Option<String>) {
    let started = summary
        .journal
        .entries
        .first()
        .map(|e| e.recorded_at.to_rfc3339());
    let finished = summary
        .journal
        .entries
        .iter()
        .rev()
        .find(|e| matches!(e.event, RunEvent::RunCompleted { .. }))
        .or_else(|| summary.journal.entries.last())
        .map(|e| e.recorded_at.to_rfc3339());
    (started, finished)
}

fn plan_origin(summary: &RunSummary) -> (Option<String>, Option<String>) {
    summary
        .journal
        .plan_snapshot()
        .map(|p| {
            let engine = engine_from_base_query(&p.base_query);
            (engine, Some(p.destination_type.clone()))
        })
        .unwrap_or((None, None))
}

/// The plan snapshot doesn't carry the source-engine label explicitly.
fn engine_from_base_query(_q: &str) -> Option<String> {
    None
}

fn collect_schema_changes(summary: &RunSummary) -> Vec<SchemaChangeEntry> {
    summary
        .journal
        .schema_changes()
        .into_iter()
        .filter_map(|e| match &e.event {
            RunEvent::SchemaChanged {
                added,
                removed,
                type_changed,
            } => Some(SchemaChangeEntry {
                added: added.clone(),
                removed: removed.clone(),
                type_changed: type_changed.clone(),
            }),
            RunEvent::PlanResolved(_)
            | RunEvent::PlanWarning { .. }
            | RunEvent::FileWritten { .. }
            | RunEvent::ChunkStarted { .. }
            | RunEvent::ChunkCompleted { .. }
            | RunEvent::ChunkFailed { .. }
            | RunEvent::RetryAttempted { .. }
            | RunEvent::QualityIssue { .. }
            | RunEvent::Warning { .. }
            | RunEvent::ParallelismAdjusted { .. }
            | RunEvent::ValidationResult { .. }
            | RunEvent::ReconciliationResult { .. }
            | RunEvent::RunCompleted { .. } => None,
        })
        .collect()
}

fn collect_plan_warnings(summary: &RunSummary) -> Vec<PlanWarningEntry> {
    summary
        .journal
        .entries
        .iter()
        .filter_map(|e| match &e.event {
            RunEvent::PlanWarning { rule, message } => Some(PlanWarningEntry {
                rule: rule.clone(),
                message: message.clone(),
            }),
            RunEvent::PlanResolved(_)
            | RunEvent::FileWritten { .. }
            | RunEvent::ChunkStarted { .. }
            | RunEvent::ChunkCompleted { .. }
            | RunEvent::ChunkFailed { .. }
            | RunEvent::RetryAttempted { .. }
            | RunEvent::QualityIssue { .. }
            | RunEvent::SchemaChanged { .. }
            | RunEvent::Warning { .. }
            | RunEvent::ParallelismAdjusted { .. }
            | RunEvent::ValidationResult { .. }
            | RunEvent::ReconciliationResult { .. }
            | RunEvent::RunCompleted { .. } => None,
        })
        .collect()
}

/// Render the operator-friendly Markdown form of a [`RunReport`].
pub(crate) fn render_markdown(r: &RunReport) -> String {
    let mut out = String::with_capacity(1024);

    out.push_str(&format!("# Rivet run: `{}`\n\n", r.run_id));
    out.push_str(&format!("- **Export**: `{}`\n", r.export_name));
    out.push_str(&format!("- **Status**: {}\n", verdict_badge(&r.status)));
    if let Some(s) = &r.started_at {
        out.push_str(&format!("- **Started**: {}\n", s));
    }
    if let Some(f) = &r.finished_at {
        out.push_str(&format!("- **Finished**: {}\n", f));
    }
    out.push_str(&format!(
        "- **Duration**: {} ms ({:.2} s)\n\n",
        r.duration_ms,
        to_f64(r.duration_ms) / 1000.0
    ));

    out.push_str("## Plan\n\n");
    if let Some(e) = &r.source_engine {
        out.push_str(&format!("- Source engine: {}\n", e));
    }
    if let Some(d) = &r.destination_kind {
        out.push_str(&format!("- Destination: {}\n", d));
    }
    out.push_str(&format!("- Format: {}\n", r.format));
    if !r.compression.is_empty() {
        out.push_str(&format!("- Compression: {}\n", r.compression));
    }
    out.push_str(&format!("- Tuning: batch_size={}\n\n", r.batch_size));

    out.push_str("## Throughput\n\n");
    out.push_str(&format!("- Rows: {}\n", r.total_rows));
    out.push_str(&format!("- Files: {}\n", r.files_produced));
    out.push_str(&format!("- Bytes: {}\n", r.bytes_written));
    if r.peak_rss_mb > 0 {
        out.push_str(&format!("- Peak RSS: {} MB\n", r.peak_rss_mb));
    }
    if r.retries > 0 {
        out.push_str(&format!("- Retries: {}\n", r.retries));
    }
    if let Some(t) = r.temp_spill_bytes
        && t > 0
    {
        out.push_str(&format!(
            "- {}: {:.1} MB\n",
            r.temp_spill_line,
            to_f64(t) / (1024.0 * 1024.0)
        ));
    }
    out.push('\n');

    push_verdicts(&mut out, r);

    if !r.schema_changes.is_empty() {
        out.push_str("## Schema changes\n\n");
        for ch in &r.schema_changes {
            if !ch.added.is_empty() {
                out.push_str(&format!("- Added: {}\n", ch.added.join(", ")));
            }
            if !ch.removed.is_empty() {
                out.push_str(&format!("- Removed: {}\n", ch.removed.join(", ")));
            }
            for (name, old, new) in &ch.type_changed {
                out.push_str(&format!("- Type changed: `{}` {} → {}\n", name, old, new));
            }
        }
        out.push('\n');
    }

    if !r.plan_warnings.is_empty() {
        out.push_str("## Plan warnings\n\n");
        for w in &r.plan_warnings {
            out.push_str(&format!("- `{}`: {}\n", w.rule, w.message));
        }
        out.push('\n');
    }

    if let Some(err) = &r.error_message {
        out.push_str("## Error\n\n");
        out.push_str("```\n");
        out.push_str(err);
        if !err.ends_with('\n') {
            out.push('\n');
        }
        out.push_str("```\n\n");
    }

    push_resume(&mut out, r);

    out
}

/// The verdicts of a run: validation, reconciliation, schema.
fn push_verdicts(out: &mut String, r: &RunReport) {
    out.push_str("## Verdicts\n\n");
    out.push_str(&format!(
        "- Validation: {}\n",
        match &r.validation {
            Some(v) if v.passed => "PASSED",
            Some(_) => "FAILED",
            None => "not requested",
        }
    ));
    if let Some(v) = &r.validation
        && let Some(m) = &v.manifest
    {
        if m.legacy_run {
            out.push_str("  - Manifest: not present (legacy_run: true)\n");
        } else if m.manifest_found {
            out.push_str(&format!(
                "  - Manifest: {} parts verified",
                m.parts_verified
            ));
            if m.parts_verified > 0 {
                let size_only = m.parts_verified - m.parts_md5_verified;
                out.push_str(&format!(
                    " ({} md5, {} size-only)",
                    m.parts_md5_verified, size_only
                ));
            }
            if m.parts_failed > 0 {
                out.push_str(&format!(", {} failed", m.parts_failed));
            }
            out.push_str(&format!(
                ", _SUCCESS {}",
                if m.success_marker_consistent {
                    "consistent"
                } else {
                    "absent"
                }
            ));
            out.push('\n');
            for failure in &m.failures {
                out.push_str(&format!("    - {}\n", failure));
            }
        }
    }
    let reconciliation_line = match &r.reconciliation {
        Some(rc) if rc.matched => "MATCHED".to_string(),
        Some(rc) => format!(
            "MISMATCH (exported {} vs source {})",
            rc.exported_rows,
            rc.source_count
                .map(|n| n.to_string())
                .unwrap_or_else(|| "?".to_string())
        ),
        None => "not requested".to_string(),
    };
    out.push_str(&format!("- Reconciliation: {}\n", reconciliation_line));
    if let Some(changed) = r.schema_changed {
        out.push_str(&format!(
            "- Schema: {}\n",
            if changed { "CHANGED" } else { "unchanged" }
        ));
    }
    out.push('\n');
}

/// How to go on after a failed run.
fn push_resume(out: &mut String, r: &RunReport) {
    if r.resumable {
        out.push_str("## Resume\n\n");
        out.push_str("The run failed after committing one or more files. ");
        match &r.resume_command {
            Some(cmd) => out.push_str(&format!(
                "Resume picks up from the last committed checkpoint:\n\n```sh\n{cmd}\n```\n"
            )),
            None => out.push_str(
                "No checkpoint resume applies to this run: re-run it once the error is fixed.\n",
            ),
        }
    } else if r.status == "failed" {
        out.push_str("## Resume\n\n");
        out.push_str(
            "No files were committed before the failure; resume would re-run \
             from the start.  Inspect the error above before retrying.\n",
        );
    }
}

fn verdict_badge(status: &str) -> &'static str {
    match status {
        "success" => "SUCCESS",
        "failed" => "FAILED",
        "running" => "INTERRUPTED",
        _ => "UNKNOWN",
    }
}

/// Quote a path for inclusion in a copy-pasteable shell command.
pub(super) fn shell_quote(s: &str) -> String {
    if s.chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | '/'))
    {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for c in s.chars() {
        if c == '\'' {
            out.push_str("'\\''");
        } else {
            out.push(c);
        }
    }
    out.push('\'');
    out
}

#[cfg(test)]
mod tests {
    use crate::journal::{PlanSnapshot, RunEvent};
    use crate::pipeline::report::{
        RunReport, collect_plan_warnings, collect_schema_changes, render_markdown, report_dir,
        resume_command, shell_quote, write_run_report,
    };
    use crate::pipeline::summary::{FailedAfterDelivery, RunSummary};

    fn fresh_summary(status: &str, files_committed: usize) -> RunSummary {
        fresh_summary_with(status, files_committed, true)
    }

    fn fresh_summary_with(status: &str, files_committed: usize, resumable: bool) -> RunSummary {
        let mut s = RunSummary::stub_for_testing("test_run_001", "orders").with_plan_snapshot(
            PlanSnapshot {
                row_hash: None,
                export_name: "orders".into(),
                base_query: "SELECT * FROM orders".into(),
                strategy: if resumable { "chunked" } else { "snapshot" }.into(),
                format: "parquet".into(),
                compression: "zstd".into(),
                destination_type: "local".into(),
                tuning_profile: "balanced".into(),
                batch_size: 1000,
                validate: true,
                reconcile: false,
                resume: false,
                chunk_key: None,
                resumable,
            },
        );
        s.total_rows = 12_345;
        s.files_produced = 3;
        s.bytes_written = 4096;
        s.files_committed = files_committed;
        s.duration_ms = 100;
        s.peak_rss_mb = 50;
        s.validated = Some(true);
        s.schema_changed = Some(false);
        if status == "failed" {
            s = s.with_error("connection reset");
        }
        s.with_status(status)
    }

    #[test]
    fn report_dir_is_under_config_dirname() {
        let p = report_dir("/tmp/foo/rivet.yaml", "abc");
        assert_eq!(p, std::path::PathBuf::from("/tmp/foo/.rivet/runs/abc"));
    }

    #[test]
    fn report_dir_handles_bare_filename() {
        let p = report_dir("rivet.yaml", "abc");
        assert_eq!(p, std::path::PathBuf::from(".rivet/runs/abc"));
    }

    #[test]
    fn from_summary_success_path_has_no_resume_hint() {
        let s = fresh_summary("success", 0);
        let r = RunReport::from_summary(&s, "rivet.yaml", "export");
        assert_eq!(r.status, "success");
        assert!(!r.resumable);
        assert!(r.resume_command.is_none());
        assert!(r.error_message.is_none());
    }

    #[test]
    fn from_summary_failed_with_commits_is_resumable() {
        let s = fresh_summary("failed", 2);
        let r = RunReport::from_summary(&s, "rivet.yaml", "export");
        assert_eq!(r.status, "failed");
        assert!(r.resumable);
        let cmd = r.resume_command.as_deref().unwrap();
        assert!(cmd.starts_with("rivet run --config "));
        assert!(cmd.ends_with(" --resume"));
    }

    #[test]
    fn from_summary_failed_without_commits_is_not_resumable() {
        let s = fresh_summary("failed", 0);
        let r = RunReport::from_summary(&s, "rivet.yaml", "export");
        assert!(!r.resumable);
        assert!(r.resume_command.is_none());
    }

    /// Resume advice per entry point, at all four status/parts corners.
    #[test]
    fn the_resume_command_depends_on_the_entry_point_and_durable_parts() {
        let case = |status: &str, files: usize, kind: &str| {
            let mut s = fresh_summary_with(status, files, true);
            s.export_name = "b".into();
            resume_command(&s, "x.yaml", kind)
        };
        for kind in ["export", "apply", "cdc"] {
            assert_eq!(case("failed", 0, kind), None, "{kind}: nothing durable");
            assert_eq!(
                case("success", 2, kind),
                None,
                "{kind}: a success is not resumed"
            );
            assert_eq!(case("success", 0, kind), None, "{kind}");
        }
        assert_eq!(
            case("failed", 2, "export").as_deref(),
            Some("rivet run --config x.yaml --export b --resume")
        );
        assert_eq!(
            case("failed", 2, "apply"),
            None,
            "--resume is ignored for a plan artifact"
        );
        assert_eq!(
            case("failed", 2, "cdc").as_deref(),
            Some("rivet run --config x.yaml"),
            "cdc resumes from its checkpoint"
        );
        assert_eq!(case("failed", 2, "other"), None, "never the batch default");
    }

    /// A run that only `--reconcile` or a missing `_SUCCESS` failed read every row, so its report offers nothing to resume.
    #[test]
    fn a_run_that_read_every_row_is_never_told_to_resume() {
        let mut s = fresh_summary_with("failed", 2, true);
        assert!(resume_command(&s, "x.yaml", "export").is_some());
        s.failed_after_delivery = Some(FailedAfterDelivery::Reconcile);
        let report = RunReport::from_summary(&s, "x.yaml", "export");
        assert_eq!((report.resumable, report.resume_command), (false, None));
        s.failed_after_delivery = Some(FailedAfterDelivery::Marker);
        assert_eq!(resume_command(&s, "x.yaml", "export"), None);
    }

    #[test]
    fn a_failed_non_checkpoint_export_is_never_told_to_resume() {
        let s = fresh_summary_with("failed", 2, false);
        assert_eq!(resume_command(&s, "x.yaml", "export"), None);
        let md = render_markdown(&RunReport::from_summary(&s, "x.yaml", "export"));
        assert!(!md.contains("last committed checkpoint"), "{md}");
        assert!(!md.contains("--resume"), "{md}");
    }

    #[test]
    fn a_failed_apply_never_advises_running_the_plan_artifact_as_a_config() {
        let dir = tempfile::tempdir().unwrap();
        let plan = dir.path().join("plan.json");
        let s = fresh_summary("failed", 2);
        let r = RunReport::from_summary(&s, plan.to_str().unwrap(), "apply");
        assert!(r.resume_command.is_none());
        assert!(r.resumable, "the parts are still durable");
        let out = write_run_report(plan.to_str().unwrap(), &s, "apply").unwrap();
        let md = std::fs::read_to_string(out.join("summary.md")).unwrap();
        assert!(!md.contains("plan.json --resume"), "{md}");
        assert!(!md.contains("--config"), "{md}");
    }

    #[test]
    fn write_run_report_creates_both_files() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("rivet.yaml");
        std::fs::write(&cfg, "exports: []").unwrap();

        let s = fresh_summary("success", 0);
        let out = write_run_report(cfg.to_str().unwrap(), &s, "export").unwrap();

        assert!(out.join("summary.json").exists());
        assert!(out.join("summary.md").exists());
        let md = std::fs::read_to_string(out.join("summary.md")).unwrap();
        assert!(md.contains("Rivet run"));
        assert!(md.contains("orders"));
        assert!(md.contains("SUCCESS"));
    }

    #[test]
    fn json_is_parseable_and_carries_core_fields() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("rivet.yaml");
        std::fs::write(&cfg, "exports: []").unwrap();
        let s = fresh_summary("failed", 1);
        let out = write_run_report(cfg.to_str().unwrap(), &s, "export").unwrap();
        let json = std::fs::read_to_string(out.join("summary.json")).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed["run_id"], "test_run_001");
        assert_eq!(parsed["status"], "failed");
        assert_eq!(parsed["resumable"], true);
        assert!(
            parsed["resume_command"]
                .as_str()
                .unwrap()
                .contains("--resume")
        );
    }

    #[test]
    fn shell_quote_passthrough_for_simple_paths() {
        assert_eq!(shell_quote("rivet.yaml"), "rivet.yaml");
        assert_eq!(
            shell_quote("/etc/rivet/config.yaml"),
            "/etc/rivet/config.yaml"
        );
    }

    #[test]
    fn shell_quote_wraps_paths_with_spaces() {
        assert_eq!(shell_quote("my config.yaml"), "'my config.yaml'");
        assert_eq!(shell_quote("a'b"), "'a'\\''b'");
    }

    #[test]
    fn markdown_marks_running_status_as_interrupted() {
        let s = fresh_summary("running", 0);
        let r = RunReport::from_summary(&s, "rivet.yaml", "export");
        let md = render_markdown(&r);
        assert!(md.contains("INTERRUPTED"));
    }

    #[test]
    fn markdown_explains_a_restart_only_for_a_failed_run_with_nothing_committed() {
        let md = |status: &str| {
            let s = fresh_summary(status, 0);
            render_markdown(&RunReport::from_summary(&s, "rivet.yaml", "export"))
        };
        assert!(md("failed").contains("No files were committed before the failure"));
        assert!(!md("success").contains("## Resume"));
    }

    /// The report carries what the run journalled about its schema and its plan, and nothing else.
    #[test]
    fn the_report_carries_the_journalled_schema_change_and_plan_warning() {
        let mut s = fresh_summary("success", 3);
        assert!(collect_schema_changes(&s).is_empty() && collect_plan_warnings(&s).is_empty());
        s.journal.record(RunEvent::SchemaChanged {
            added: vec!["note (text)".into()],
            removed: vec!["old".into()],
            type_changed: Vec::new(),
        });
        s.journal.record(RunEvent::PlanWarning {
            rule: "r1".into(),
            message: "m1".into(),
        });
        let changes = collect_schema_changes(&s);
        assert_eq!(changes.len(), 1);
        assert_eq!(
            (&changes[0].added, &changes[0].removed),
            (&vec!["note (text)".to_string()], &vec!["old".to_string()])
        );
        let warnings = collect_plan_warnings(&s);
        assert_eq!(warnings.len(), 1);
        assert_eq!(
            (warnings[0].rule.as_str(), warnings[0].message.as_str()),
            ("r1", "m1")
        );
    }
}
