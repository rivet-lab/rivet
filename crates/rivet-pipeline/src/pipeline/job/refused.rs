//! The end of a run that stopped before it began: one metrics row and one notification.

use crate::config::{Config, DestinationConfig, NotificationsConfig, SourceConfig};
use crate::error::Result;
use crate::pipeline::job::status::synthetic_failed_summary;
use crate::pipeline::summary::RunSummary;
use crate::state::{MetricRow, StateStore};

/// What the record of a refused run names, and where its failure is sent.
pub(crate) struct Ends<'a> {
    pub(crate) source: &'a SourceConfig,
    pub(crate) destination: &'a DestinationConfig,
    pub(crate) notifications: Option<&'a NotificationsConfig>,
}

/// Record and notify the failed run of `summary` that nothing has told yet; a state that could not be opened records nothing.
pub(crate) fn close(
    state: Option<&StateStore>,
    ends: Ends<'_>,
    result: &Result<()>,
    summary: &mut RunSummary,
) {
    if result.is_ok() || summary.told || seeded!("refused-run-is-not-told", true, false) {
        return;
    }
    if let Some(Err(e)) = state.map(|s| s.metrics().record_metric_full(&row(&ends, summary))) {
        log::warn!(
            "export '{}': metrics write failed (run outcome not stored): {e:#}",
            summary.export_name
        );
    }
    crate::notify::maybe_send(ends.notifications, summary);
    summary.told = true;
}

/// The metrics row of a refused run; its empty `mode` says that the run never began.
fn row(ends: &Ends<'_>, summary: &RunSummary) -> MetricRow {
    MetricRow {
        export_name: summary.export_name.clone(),
        run_id: summary.run_id.clone(),
        status: summary.status.clone(),
        error_message: summary.error_message.clone(),
        mode: Some(summary.mode.clone()),
        source_type: Some(ends.source.source_type.ledger_label()),
        destination_type: Some(ends.destination.destination_type.label().to_string()),
        rivet_version: Some(env!("CARGO_PKG_VERSION").to_string()),
        error_class: summary.error_class().map(str::to_string),
        ..Default::default()
    }
}

/// `e`, which stopped a run of `config` before any export of it (or the one `only` names) began, notified once.
pub(crate) fn none_started(config: &Config, only: Option<&str>, e: anyhow::Error) -> anyhow::Error {
    let names = || config.exports.iter().map(|x| x.name.as_str());
    let of = only.map_or_else(|| names().collect::<Vec<_>>().join(", "), str::to_string);
    crate::notify::maybe_send(
        config.notifications.as_ref(),
        &synthetic_failed_summary(&of, &e),
    );
    e
}

#[cfg(test)]
mod tests {
    use crate::pipeline::job::refused::{Ends, close, row};
    use crate::pipeline::job::status::synthetic_failed_summary;
    use crate::state::StateStore;

    /// A refused run is recorded once; one already told, one that passed and one with no state record nothing.
    #[test]
    fn a_refused_run_is_recorded_once() {
        let plan = crate::plan::test_support::test_plan();
        let state = StateStore::open_in_memory().unwrap();
        let ends = || Ends {
            source: &plan.source,
            destination: &plan.destination,
            notifications: None,
        };
        let e = test_anyhow!("no lease");
        let mut summary = synthetic_failed_summary("orders", &e);
        let refused = Err(e);
        let rows = || state.metrics().get_metrics(None, 9).unwrap();
        close(Some(&state), ends(), &Ok(()), &mut summary);
        assert!(rows().is_empty() && !summary.told);
        close(Some(&state), ends(), &refused, &mut summary);
        close(Some(&state), ends(), &refused, &mut summary);
        let told = rows();
        assert_eq!(told.len(), 1);
        assert_eq!(
            (told[0].status.as_str(), told[0].mode.as_deref()),
            ("failed", Some(""))
        );
        assert_eq!(told[0].error_message.as_deref(), Some("no lease"));
        let mut stateless = synthetic_failed_summary("orders", &test_anyhow!("no state"));
        close(None, ends(), &refused, &mut stateless);
        assert!(stateless.told && rows().len() == 1);
    }

    /// The row of a refused run names the run, both ends, the build and the class of the failure.
    #[test]
    fn the_row_of_a_refused_run_names_its_ends() {
        let plan = crate::plan::test_support::test_plan();
        let ends = Ends {
            source: &plan.source,
            destination: &plan.destination,
            notifications: None,
        };
        let e = crate::error::coded(crate::error::codes::RUN_SCHEMA_DRIFT, "x");
        let summary = synthetic_failed_summary("orders", &e);
        let class = summary.error_class().map(str::to_string);
        assert!(class.is_some() && !summary.run_id.is_empty());
        let row = row(&ends, &summary);
        assert_eq!(row.run_id, summary.run_id);
        assert_eq!(
            (row.source_type.as_deref(), row.destination_type.as_deref()),
            (Some("postgres"), Some("local"))
        );
        assert_eq!(
            row.rivet_version.as_deref(),
            Some(env!("CARGO_PKG_VERSION"))
        );
        assert_eq!(row.error_class, class);
    }
}
