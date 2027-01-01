//! CDC health probes for `rivet doctor` — automates the monitoring the CDC reference tells operators to do by hand (docs/reference/cdc.md):

use crate::config::{Config, ExportConfig, ExportMode};
use crate::preflight::doctor;
use crate::source::cdc::PositionStore;
use crate::source::preflight::DoctorCheck;
use crate::state::StateStore;
use rivet_load::facade::cdc_position::StreamPosition;

/// The text and typed verdict of the error a probe stopped at.
fn probe_verdict(e: &anyhow::Error) -> (String, crate::error::retry::RetryClass) {
    (format!("{e:#}"), crate::error::retry::classify_error(e))
}

fn probe_failed(e: &anyhow::Error) -> DoctorCheck {
    DoctorCheck::new(
        "CDC health probe".into(),
        false,
        Some(doctor::trim_probe_error(e)),
        Some(
            "the CDC probe stopped at this error — fix what it reports; any CDC checks listed \
             above this line already ran and still apply"
                .into(),
        ),
    )
}

/// Entry point: every CDC health check for the config, or empty when the config has no `mode: cdc` exports.
pub(super) fn collect(
    config: &Config,
    config_path: &str,
) -> (
    Vec<DoctorCheck>,
    Option<(String, crate::error::retry::RetryClass)>,
) {
    let cdc: Vec<&ExportConfig> = config
        .exports
        .iter()
        .filter(|e| e.mode == ExportMode::Cdc)
        .collect();
    if cdc.is_empty() {
        return (Vec::new(), None);
    }
    let url = match config.source.resolve_url() {
        Ok(u) => u,
        Err(e) => return (vec![probe_failed(&e)], Some(probe_verdict(&e))),
    };
    let state = match StateStore::open_if_present(config_path) {
        Ok(state) => state,
        Err(e) => return (vec![probe_failed(&e)], Some(probe_verdict(&e))),
    };
    let position_of = |export: &ExportConfig| -> Box<dyn PositionStore + '_> {
        let state = state.as_ref();
        Box::new(StreamPosition::of(config, export, config_path, state))
    };
    let mut checks = Vec::new();
    let result = crate::engines::doctor_of(config.source.source_type).cdc_health_checks(
        config,
        url.expose(),
        &cdc,
        &position_of,
        &mut checks,
    );
    let mut probe = None;
    if let Err(e) = result {
        checks.push(probe_failed(&e));
        probe = Some(probe_verdict(&e));
    }
    (checks, probe)
}

#[cfg(test)]
mod tests {
    use crate::config::Config;
    use crate::preflight::cdc_health::collect;

    /// `collect` is the doctor's CDC entry point.
    #[test]
    fn collect_reports_a_probe_that_cannot_start_and_nothing_for_a_batch_config() {
        let cfg = |mode: &str| {
            Config::from_yaml(&format!(
                "source:\n  type: postgres\n  url_env: RIVET_DOCTOR_TEST_UNSET_URL\nexports:\n\
                 \x20 - name: t\n    table: t\n    mode: {mode}\n    format: parquet\n\
                 \x20   {}destination: {{ type: local, path: ./out }}\n",
                if mode == "cdc" {
                    "cdc: { checkpoint: ./t.ckpt }\n    "
                } else {
                    ""
                }
            ))
            .expect("a config")
        };
        let dir = "./rivet.yaml";
        assert!(collect(&cfg("full"), dir).0.is_empty());
        let checks = collect(&cfg("cdc"), dir).0;
        assert_eq!(checks.len(), 1, "{checks:?}");
        assert!(
            !checks[0].ok && checks[0].name == "CDC health probe",
            "{checks:?}"
        );
    }
}
