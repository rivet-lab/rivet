//! The Oracle answers to `rivet doctor`: source auth, the harm-view advisory and the LogMiner prerequisites of a change stream.

use crate::config::{Config, ExportConfig, MongoConfig, TlsConfig};
use crate::error::Result;
use crate::source::engine_interface::EngineInterface;
use crate::source::oracle;
use crate::source::oracle::cdc;
use crate::source::preflight::PositionOf;
use crate::source::preflight::{DoctorCheck, EngineDoctor, HarmNote, restore_or_recover};

impl EngineDoctor for oracle::OracleEngine {
    fn check_source_auth(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        mongo: Option<&MongoConfig>,
    ) -> Result<()> {
        self.connect(url, tls, mongo).map(drop)
    }

    fn harm_permission_note(&self) -> Option<HarmNote> {
        Some(HarmNote {
            sample: |url, tls| oracle::OracleSource::sample_harm_views(url, tls).ok(),
            text: "[note] This Oracle user cannot read V$SYSSTAT / V$SYSTEM_EVENT, so source-harm \
                   metrics and governor pressure will be absent. Data extraction is unaffected. \
                   Grant with: GRANT SELECT_CATALOG_ROLE TO your_user; (or SELECT on V_$SYSSTAT and \
                   V_$SYSTEM_EVENT)",
        })
    }

    fn cdc_health_checks(
        &self,
        config: &Config,
        url: &str,
        exports: &[&ExportConfig],
        position_of: PositionOf<'_>,
        checks: &mut Vec<DoctorCheck>,
    ) -> Result<()> {
        oracle_checks(
            url,
            config.source.tls.as_ref(),
            exports,
            position_of,
            checks,
        )
    }
}

/// Change-stream health: the position of each export, then what LogMiner needs of the server and the captured tables.
fn oracle_checks(
    url: &str,
    tls: Option<&TlsConfig>,
    exports: &[&ExportConfig],
    position_of: PositionOf<'_>,
    checks: &mut Vec<DoctorCheck>,
) -> Result<()> {
    for e in exports {
        let kept = position_of(e);
        let name = format!("CDC checkpoint (export '{}')", e.name);
        let problem = match kept.load() {
            Ok(None) => None,
            Ok(Some(pos)) => cdc::position::checkpoint_problem(&pos, &kept.place()),
            Err(why) => Some(why.to_string()),
        };
        let ok = problem.is_none();
        checks.push(DoctorCheck::new(
            name,
            ok,
            problem.or(Some("readable (or not written yet)".into())),
            (!ok).then(restore_or_recover),
        ));
    }
    let tables: Vec<String> = exports
        .iter()
        .flat_map(|e| e.table.iter().chain(e.tables.iter().flatten()).cloned())
        .collect();
    for (name, verdict) in cdc::open_check::prerequisites(url, tls, &tables)? {
        checks.push(prerequisite_check(name, verdict));
    }
    Ok(())
}

/// The check of one LogMiner prerequisite: `Ok` carries what was found, `Err` what is wrong.
fn prerequisite_check(name: &str, verdict: std::result::Result<String, String>) -> DoctorCheck {
    let ok = verdict.is_ok();
    let detail = verdict.unwrap_or_else(|problem| problem);
    DoctorCheck::new(
        name.into(),
        ok,
        Some(detail),
        (!ok).then(|| "see the 'Oracle — LogMiner' section of docs/reference/cdc.md".into()),
    )
}

#[cfg(test)]
mod tests {
    use crate::config::{Config, ExportConfig};
    use crate::source::cdc::{CheckpointFile, PositionStore};
    use crate::source::oracle::doctor::{oracle_checks, prerequisite_check};
    use crate::source::preflight::restore_or_recover;

    /// The checkpoint verdicts land before the server is asked, and stay when it cannot be reached.
    #[test]
    fn oracle_checks_keeps_the_checkpoint_verdicts_of_an_unreachable_server() {
        let dir = tempfile::tempdir().expect("a temp dir");
        std::fs::write(dir.path().join("bad.ckpt"), "not json").expect("a checkpoint");
        let cfg = Config::from_yaml(
            "source:\n  type: oracle\n  url: oracle://u:p@127.0.0.1:1/app\nexports:\n\
             \x20 - name: fresh\n    table: t\n    mode: cdc\n    format: parquet\n\
             \x20   cdc: { checkpoint: ./fresh.ckpt }\n    destination: { type: local, path: ./out }\n\
             \x20 - name: bad\n    table: t\n    mode: cdc\n    format: parquet\n\
             \x20   cdc: { checkpoint: ./bad.ckpt }\n    destination: { type: local, path: ./out }\n",
        )
        .expect("a config");
        let exports: Vec<&ExportConfig> = cfg.exports.iter().collect();
        let mut checks = Vec::new();
        let out = oracle_checks(
            "oracle://u:p@127.0.0.1:1/app",
            None,
            &exports,
            &|e: &ExportConfig| -> Box<dyn PositionStore> {
                Box::new(CheckpointFile(dir.path().join(format!("{}.ckpt", e.name))))
            },
            &mut checks,
        );
        let why = format!("{:#}", out.expect_err("a dead port must be an error"));
        assert!(why.contains("driver: oracle"), "{why}");
        let seen: Vec<_> = checks.iter().map(|c| (c.name.as_str(), c.ok)).collect();
        assert_eq!(
            seen,
            [
                ("CDC checkpoint (export 'fresh')", true),
                ("CDC checkpoint (export 'bad')", false),
            ]
        );
        assert_eq!(
            checks[0].detail.as_deref(),
            Some("readable (or not written yet)")
        );
        assert_eq!(checks[0].hint, None);
        assert_eq!(checks[1].hint, Some(restore_or_recover()));
    }

    /// A met prerequisite carries no hint; an unmet one points at the LogMiner section.
    #[test]
    fn only_an_unmet_prerequisite_carries_the_logminer_hint() {
        let met = prerequisite_check("CDC a", Ok("on".into()));
        assert_eq!(
            (met.ok, met.detail.as_deref(), met.hint),
            (true, Some("on"), None)
        );
        let unmet = prerequisite_check("CDC b", Err("off".into()));
        assert_eq!((unmet.ok, unmet.detail.as_deref()), (false, Some("off")));
        assert!(unmet.hint.is_some_and(|h| h.contains("LogMiner")));
    }
}
