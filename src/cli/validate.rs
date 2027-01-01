//! Cross-flag validation that clap cannot express declaratively.

use crate::cli::args::{Commands, PlanFormat, ReconcileFormat, ValidateFormat};
use crate::error::Result;

/// Validate cross-flag invariants on the parsed [`Commands`].
pub fn validate_cli(cmd: &Commands) -> Result<()> {
    match cmd {
        Commands::Run(a) => {
            if a.parallel_exports && a.parallel_export_processes {
                crate::rivet_bail!(
                    crate::error::codes::CLI_OPTION_UNSUPPORTED,
                    "--parallel-exports and --parallel-export-processes are mutually exclusive; \
                     choose one parallelism mode"
                );
            }
        }
        Commands::Plan(a) if matches!(a.format, PlanFormat::Pretty) && a.output.is_some() => {
            crate::rivet_bail!(
                crate::error::codes::CLI_OPTION_UNSUPPORTED,
                "--output requires --format json (output is ignored in pretty mode)"
            );
        }
        Commands::Reconcile {
            format: ReconcileFormat::Pretty,
            output: Some(_),
            ..
        } => {
            crate::rivet_bail!(
                crate::error::codes::CLI_OPTION_UNSUPPORTED,
                "--output requires --format json (output is ignored in pretty mode)"
            );
        }
        Commands::Validate(a)
            if matches!(a.format, ValidateFormat::Pretty) && a.output.is_some() =>
        {
            crate::rivet_bail!(
                crate::error::codes::CLI_OPTION_UNSUPPORTED,
                "--output requires --format json (output is ignored in pretty mode)"
            );
        }
        Commands::Repair(a)
            if matches!(a.format, ReconcileFormat::Pretty) && a.output.is_some() =>
        {
            crate::rivet_bail!(
                crate::error::codes::CLI_OPTION_UNSUPPORTED,
                "--output requires --format json (output is ignored in pretty mode)"
            );
        }
        Commands::Check { .. }
        | Commands::Doctor { .. }
        | Commands::Cdc { .. }
        | Commands::Load { .. }
        | Commands::Compact { .. }
        | Commands::State { .. }
        | Commands::Completions { .. }
        | Commands::Init { .. }
        | Commands::Plan(_)
        | Commands::Apply { .. }
        | Commands::Repair(_)
        | Commands::Validate(_)
        | Commands::Reconcile { .. }
        | Commands::Metrics { .. }
        | Commands::Schema { .. }
        | Commands::Journal { .. } => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::cli::args::{Commands, PlanFormat, ReconcileFormat};
    use crate::cli::validate::validate_cli;

    fn make_run(parallel_exports: bool, parallel_export_processes: bool) -> Commands {
        Commands::Run(crate::cli::args::RunArgs {
            config: "c.yaml".into(),
            export: None,
            validate: false,
            reconcile: false,
            resume: false,
            force: false,
            parallel_exports,
            parallel_export_processes,
            summary_output: None,
            json: false,
            params: vec![],
            strict: false,
        })
    }

    #[test]
    fn validate_run_rejects_both_parallel_flags() {
        let cmd = make_run(true, true);
        assert!(validate_cli(&cmd).is_err());
    }

    #[test]
    fn validate_run_accepts_single_parallel_flag() {
        assert!(validate_cli(&make_run(true, false)).is_ok());
        assert!(validate_cli(&make_run(false, true)).is_ok());
        assert!(validate_cli(&make_run(false, false)).is_ok());
    }

    #[test]
    fn validate_plan_rejects_output_with_pretty() {
        let cmd = Commands::Plan(crate::cli::args::PlanArgs {
            config: "c.yaml".into(),
            export: None,
            params: vec![],
            output: Some("out.json".into()),
            format: PlanFormat::Pretty,
            annotate_waves: false,
            date: None,
        });
        assert!(validate_cli(&cmd).is_err());
    }

    #[test]
    fn validate_plan_accepts_output_with_json() {
        let cmd = Commands::Plan(crate::cli::args::PlanArgs {
            config: "c.yaml".into(),
            export: None,
            params: vec![],
            output: Some("out.json".into()),
            format: PlanFormat::Json,
            annotate_waves: false,
            date: None,
        });
        assert!(validate_cli(&cmd).is_ok());
    }

    #[test]
    fn validate_reconcile_rejects_output_with_pretty() {
        let cmd = Commands::Reconcile {
            config: "c.yaml".into(),
            export: "e".into(),
            format: ReconcileFormat::Pretty,
            output: Some("out.json".into()),
            params: vec![],
        };
        assert!(validate_cli(&cmd).is_err());
    }

    #[test]
    fn validate_reconcile_accepts_output_with_json() {
        let cmd = Commands::Reconcile {
            config: "c.yaml".into(),
            export: "e".into(),
            format: ReconcileFormat::Json,
            output: Some("out.json".into()),
            params: vec![],
        };
        assert!(validate_cli(&cmd).is_ok());
    }

    #[test]
    fn validate_repair_rejects_output_with_pretty() {
        let cmd = Commands::Repair(crate::cli::args::RepairArgs {
            config: "c.yaml".into(),
            export: "e".into(),
            report: None,
            execute: false,
            format: ReconcileFormat::Pretty,
            output: Some("out.json".into()),
            params: vec![],
        });
        assert!(validate_cli(&cmd).is_err());
    }

    #[test]
    fn validate_repair_accepts_output_with_json() {
        let cmd = Commands::Repair(crate::cli::args::RepairArgs {
            config: "c.yaml".into(),
            export: "e".into(),
            report: None,
            execute: false,
            format: ReconcileFormat::Json,
            output: Some("out.json".into()),
            params: vec![],
        });
        assert!(validate_cli(&cmd).is_ok());
    }
}
