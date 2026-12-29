//! What plan validation says to the operator before the read.

use crate::journal::RunEvent;
use crate::pipeline::summary::RunSummary;
use crate::plan::DiagnosticLevel;

/// Journal each plan warning of the run.
pub(super) fn journal_plan_warnings(summary: &mut RunSummary, warnings: &[(String, String)]) {
    for (rule, message) in warnings {
        summary.journal.record(RunEvent::PlanWarning {
            rule: rule.clone(),
            message: message.clone(),
        });
    }
}

/// The (rule, message) of every diagnostic the run journals as a plan warning.
pub(super) fn plan_warnings(diags: &[crate::plan::validate::Diagnostic]) -> Vec<(String, String)> {
    use DiagnosticLevel::{Degraded, Warning};
    diags
        .iter()
        .filter(|d| matches!(d.level, Warning | Degraded))
        .map(|d| (d.rule.to_string(), d.message.clone()))
        .collect()
}

/// The plan-validation verdict, pure.
pub(crate) fn log_plan_diagnostics(
    export_name: &str,
    diags: &[crate::plan::validate::Diagnostic],
) -> Option<anyhow::Error> {
    let mut rejected: Vec<String> = Vec::new();
    for d in diags {
        match d.level {
            DiagnosticLevel::Rejected => {
                log::error!(target: "rivet_pipeline::pipeline::job", "[{}] plan validation rejected: {}", d.rule, d.message);
                rejected.push(d.message.clone());
            }
            DiagnosticLevel::Warning => {
                log::warn!(target: "rivet_pipeline::pipeline::job", "[{}] plan validation warning: {}", d.rule, d.message);
            }
            DiagnosticLevel::Degraded => {
                log::info!(target: "rivet_pipeline::pipeline::job", "[{}] plan validation degraded: {}", d.rule, d.message);
            }
        }
    }
    plan_rejection_error(export_name, &rejected)
}

fn plan_rejection_error(export_name: &str, rejected: &[String]) -> Option<anyhow::Error> {
    if rejected.is_empty() {
        return None;
    }
    Some(crate::error::coded(
        crate::error::codes::PLAN_REJECTED,
        format!(
            "export '{}': plan validation failed:\n  {}",
            export_name,
            rejected.join("\n  ")
        ),
    ))
}

/// Whether a fresh run warns about a used prefix: never under `--resume` or `--force`, nor when it reads only what lies past its stored cursor.
pub(super) fn rerun_warning_applies(resume: bool, force: bool, reads_past_a_cursor: bool) -> bool {
    !resume
        && !force
        && !seeded!(
            "a-cursor-run-is-told-to-clear-its-prefix",
            false,
            reads_past_a_cursor
        )
}

#[cfg(test)]
mod tests {
    use crate::pipeline::job::gates::{reconcile_run_gate, resolve_final_result};
    use crate::pipeline::job::plan_warnings::plan_rejection_error;
    use crate::pipeline::manifest_writer::Delivery;
    use crate::pipeline::summary::RunSummary;

    /// The reconcile gate's full truth table.
    #[test]
    fn plan_rejection_error_refuses_only_a_rejected_plan_and_names_every_reason() {
        use crate::pipeline::job::plan_warnings::plan_rejection_error;
        assert!(
            plan_rejection_error("orders", &[]).is_none(),
            "a plan with no REJECTED diagnostics must run"
        );
        let err = plan_rejection_error(
            "orders",
            &[
                "chunk key is nullable".to_string(),
                "no primary key".to_string(),
            ],
        )
        .expect("a rejected plan must not run");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("export 'orders'"),
            "names the export; got {msg}"
        );
        assert!(
            msg.contains("chunk key is nullable") && msg.contains("no primary key"),
            "every rejection reason must reach the operator; got {msg}"
        );
    }

    #[test]
    fn log_plan_diagnostics_refuses_on_every_rejection_and_passes_warnings() {
        use crate::pipeline::job::plan_warnings::log_plan_diagnostics;
        use crate::plan::DiagnosticLevel;
        use crate::plan::validate::Diagnostic;
        let d = |level, message: &str| Diagnostic {
            level,
            rule: "r",
            message: message.into(),
        };
        let warn_only = [
            d(DiagnosticLevel::Warning, "w"),
            d(DiagnosticLevel::Degraded, "g"),
        ];
        assert!(log_plan_diagnostics("orders", &warn_only).is_none());
        let rejected = [
            d(DiagnosticLevel::Rejected, "first"),
            d(DiagnosticLevel::Warning, "w"),
            d(DiagnosticLevel::Rejected, "second"),
        ];
        let msg = format!("{:#}", log_plan_diagnostics("orders", &rejected).unwrap());
        assert!(msg.contains("first") && msg.contains("second") && !msg.contains("w\n"));
    }

    /// The rerun warning applies only to a plain run.
    #[test]
    fn rerun_warning_applies_only_without_resume_force_and_a_stored_cursor() {
        use crate::pipeline::job::plan_warnings::rerun_warning_applies;
        assert!(rerun_warning_applies(false, false, false));
        assert!(!rerun_warning_applies(true, false, false));
        assert!(!rerun_warning_applies(false, true, false));
        assert!(!rerun_warning_applies(true, true, false));
        assert!(!rerun_warning_applies(false, false, true));
    }

    #[test]
    fn a_rejected_plan_a_manifest_gap_and_an_unverified_reconcile_carry_their_codes() {
        let err = plan_rejection_error("orders", &["[rule] bad".to_string()]).unwrap();
        crate::error::assert_coded(&err, "RIVET_PLAN_REJECTED", 1);
        assert!(plan_rejection_error("orders", &[]).is_none());

        let gap = Delivery::NotDelivered {
            why: "the manifest write FAILED, so the prefix has 2 durable part(s)".into(),
        };
        let err = resolve_final_result(false, Ok(()), &gap, [Ok(()), Ok(()), Ok(())]).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_DEST_MANIFEST_NOT_WRITTEN", 1);

        let summary = RunSummary {
            export_name: "orders".into(),
            ..Default::default()
        };
        let err = reconcile_run_gate(&summary, Some("source count query failed")).unwrap_err();
        crate::error::assert_coded(&err, "RIVET_RUN_RECONCILE_UNVERIFIED", 1);
    }
}
