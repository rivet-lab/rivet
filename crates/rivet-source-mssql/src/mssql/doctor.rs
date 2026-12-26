//! The SQL Server answers to `rivet doctor`: source auth, the `VIEW SERVER STATE` advisory and the capture-instance health of a change stream.

use std::path::Path;

use crate::config::{Config, ExportConfig, MongoConfig, TlsConfig};
use crate::error::Result;
use crate::mssql::InstanceState;
use crate::mssql::cdc;
use crate::source::engine_interface::EngineInterface;
use crate::source::preflight::{DoctorCheck, EngineDoctor, HarmNote, restore_or_recover};

impl EngineDoctor for crate::mssql::MssqlEngine {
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
            sample: crate::mssql::sample_view_server_state,
            text: "[note] Source-harm metrics need VIEW SERVER STATE — this SQL Server login lacks it, \
                   so lock-wait metrics will be skipped. Data extraction is unaffected. \
                   Grant with: GRANT VIEW SERVER STATE TO [your_login];",
        })
    }

    fn cdc_health_checks(
        &self,
        config: &Config,
        url: &str,
        exports: &[&ExportConfig],
        config_dir: &Path,
        checks: &mut Vec<DoctorCheck>,
    ) -> Result<()> {
        mssql_checks(url, config.source.tls.as_ref(), exports, config_dir, checks)
    }
}

/// Normalise an LSN hex string (`0x…` or bare, any case) to a fixed-width uppercase form so string comparison equals numeric comparison.
fn norm_lsn(s: &str) -> String {
    let h = s.trim().trim_start_matches("0x").trim_start_matches("0X");
    format!("{:0>20}", h.to_ascii_uppercase())
}

struct MssqlHealth {
    cdc_enabled: bool,
    /// What the catalog and the login's rights say of the capture instance.
    instance: InstanceState,
    /// `None` ⇒ could not verify (no VIEW SERVER STATE).
    agent_running: Option<bool>,
}

impl From<crate::mssql::MssqlCdcProbe> for MssqlHealth {
    /// The doctor's reading of one CDC probe.
    fn from(p: crate::mssql::MssqlCdcProbe) -> Self {
        Self {
            cdc_enabled: p.cdc_enabled,
            instance: p.instance,
            agent_running: p.agent_running,
        }
    }
}

fn mssql_verdicts(
    export: &str,
    ci: Option<&str>,
    health: &MssqlHealth,
    ckpt_lsn: Option<Option<String>>,
) -> Vec<DoctorCheck> {
    let mut out = Vec::new();
    if !health.cdc_enabled {
        out.push(DoctorCheck::new(
            format!("CDC enabled on database (export '{export}')"),
            false,
            Some("sys.fn_cdc_get_max_lsn() is NULL — CDC is not enabled".into()),
            Some(
                "EXEC sys.sp_cdc_enable_db (requires db_owner); Express/Web editions have no CDC"
                    .into(),
            ),
        ));
        return out;
    }
    let Some(ci) = ci else {
        out.push(DoctorCheck::new(
            format!("CDC capture instance (export '{export}')"),
            false,
            Some("`cdc.capture_instance` is not set — required for sqlserver://".into()),
            Some("set cdc.capture_instance (e.g. dbo_orders) to the instance created by sp_cdc_enable_table".into()),
        ));
        return out;
    };
    match &health.instance {
        InstanceState::Unscanned => out.push(DoctorCheck::new(
            format!("CDC capture instance '{ci}' (export '{export}')"),
            false,
            Some(
                "the capture instance exists but its minimum LSN is still NULL after waiting \
                 — the capture job has not completed its first scan of it, so no change is \
                 readable yet"
                    .into(),
            ),
            Some(
                "start the capture job (EXEC sys.sp_cdc_start_job @job_type = N'capture') or \
                 the SQL Server Agent service, then run doctor again"
                    .into(),
            ),
        )),
        InstanceState::Unreadable => out.push(DoctorCheck::new(
            format!("CDC capture instance '{ci}' (export '{export}')"),
            false,
            Some(
                "the capture instance exists but this login cannot read it: it is outside the \
                 instance's gating role (cdc.change_tables.role_name) or may not SELECT every \
                 column the instance captures, so sys.fn_cdc_get_min_lsn answers NULL"
                    .into(),
            ),
            Some(
                "add the login to the gating role and grant SELECT on every captured column, or \
                 enable an instance over exactly the columns it may SELECT \
                 (sys.sp_cdc_enable_table @captured_column_list)"
                    .into(),
            ),
        )),
        InstanceState::Missing => out.push(DoctorCheck::new(
            format!("CDC capture instance '{ci}' (export '{export}')"),
            false,
            Some("cdc.change_tables has no capture instance with this name".into()),
            Some("EXEC sys.sp_cdc_enable_table @capture_instance=… for the table".into()),
        )),
        InstanceState::Floor(min) => {
            out.push(DoctorCheck::new(
                format!("CDC capture instance '{ci}' (export '{export}')"),
                true,
                None,
                None,
            ));
            match ckpt_lsn {
                None => out.push(DoctorCheck::new(
                    format!("CDC checkpoint (export '{export}')"),
                    false,
                    Some(
                        "no `cdc.checkpoint` configured — every run re-reads the full retained \
                         change window (duplicates on every cycle, no resume)"
                            .into(),
                    ),
                    Some("set cdc.checkpoint to a persistent path".into()),
                )),
                Some(None) => out.push(DoctorCheck::new(
                    format!("CDC checkpoint (export '{export}')"),
                    true,
                    Some("no checkpoint yet — the first run starts at the retained minimum".into()),
                    None,
                )),
                Some(Some(ckpt)) => {
                    if norm_lsn(&ckpt) < norm_lsn(min.as_str()) {
                        out.push(DoctorCheck::new(
                            format!("CDC checkpoint (export '{export}')"),
                            false,
                            Some(format!(
                                "checkpoint LSN {ckpt} is below the retained minimum {min} — the \
                                 cleanup job removed changes past it; the next run fails loudly"
                            )),
                            Some(crate::source::cdc::checkpoint_identity::RECOVER.into()),
                        ));
                    } else {
                        out.push(DoctorCheck::new(
                            format!("CDC checkpoint (export '{export}')"),
                            true,
                            Some(format!("LSN {ckpt} within retention")),
                            None,
                        ));
                    }
                }
            }
        }
    }
    out.push(match health.agent_running {
        Some(true) => DoctorCheck::new("CDC Agent (SQL Server Agent)".into(), true, None, None),
        Some(false) => DoctorCheck::new(
            "CDC Agent (SQL Server Agent)".into(),
            false,
            Some(
                "the Agent service is not running — change tables are frozen and the \
                 transaction log cannot truncate"
                    .into(),
            ),
            Some("start the SQL Server Agent service (the capture job lives there)".into()),
        ),
        None => DoctorCheck::new(
            "CDC Agent (SQL Server Agent)".into(),
            true,
            Some(
                "could not verify (needs VIEW SERVER STATE) — watch for a non-advancing max LSN"
                    .into(),
            ),
            None,
        ),
    });
    out
}

fn mssql_checks(
    url: &str,
    tls: Option<&TlsConfig>,
    exports: &[&ExportConfig],
    config_dir: &Path,
    checks: &mut Vec<DoctorCheck>,
) -> Result<()> {
    let mut src = crate::mssql::MssqlSource::connect_with_tls(url, tls)?;
    for e in exports {
        let ci = e.cdc.as_ref().and_then(|c| c.capture_instance.as_deref());
        let health = src.cdc_health(ci)?;
        let mut ckpt_error: Option<String> = None;
        let ckpt_state = match e.cdc.as_ref().and_then(|c| c.checkpoint.as_deref()) {
            None => None,
            Some(raw) => {
                let p = &crate::source::cdc::resolve_checkpoint(raw, config_dir);
                let pos = crate::source::cdc::Position::load(p)?;
                match cdc::resume_from_checkpoint(pos.as_ref(), &p.display().to_string()) {
                    Ok(r) => Some(r.from_lsn),
                    Err(e) => {
                        ckpt_error = Some(e.to_string());
                        Some(None)
                    }
                }
            }
        };
        let mssql_health = MssqlHealth::from(health);
        if let Some(why) = ckpt_error {
            checks.push(DoctorCheck::new(
                format!("CDC checkpoint (export '{}')", e.name),
                false,
                Some(why),
                Some(restore_or_recover()),
            ));
        }
        checks.extend(mssql_verdicts(&e.name, ci, &mssql_health, ckpt_state));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn healthy() -> MssqlHealth {
        MssqlHealth {
            cdc_enabled: true,
            instance: InstanceState::Floor("0x00000028000009F00005".into()),
            agent_running: Some(true),
        }
    }

    #[test]
    fn mssql_cdc_disabled_fails_with_enable_hint() {
        let h = MssqlHealth {
            cdc_enabled: false,
            instance: InstanceState::Missing,
            agent_running: None,
        };
        let out = mssql_verdicts("orders", Some("dbo_orders"), &h, None);
        assert_eq!(out.len(), 1);
        assert!(!out[0].ok);
        assert!(out[0].hint.as_ref().unwrap().contains("sp_cdc_enable_db"));
    }

    #[test]
    fn mssql_an_instance_with_no_readable_floor_is_not_called_missing() {
        let mut h = healthy();
        h.instance = InstanceState::Unscanned;
        let held = mssql_verdicts("orders", Some("dbo_orders"), &h, None);
        let held = held
            .iter()
            .find(|c| c.name.contains("capture instance"))
            .unwrap();
        assert!(!held.ok);
        let said = held.detail.as_ref().unwrap();
        assert!(
            said.contains("exists") && said.contains("capture job"),
            "{said}"
        );
        assert!(!said.contains("does not exist"), "{said}");
        assert!(held.hint.as_ref().unwrap().contains("sp_cdc_start_job"));

        h.instance = InstanceState::Missing;
        let absent = mssql_verdicts("orders", Some("dbo_orders"), &h, None);
        let absent = absent
            .iter()
            .find(|c| c.name.contains("capture instance"))
            .unwrap();
        assert!(!absent.ok);
        assert!(
            absent
                .detail
                .as_ref()
                .unwrap()
                .contains("no capture instance")
        );
        assert!(
            absent
                .hint
                .as_ref()
                .unwrap()
                .contains("sp_cdc_enable_table")
        );
    }

    #[test]
    fn mssql_an_unreadable_instance_names_the_permission_not_the_capture_job() {
        let mut h = healthy();
        h.instance = InstanceState::Unreadable;
        let out = mssql_verdicts("orders", Some("dbo_orders"), &h, None);
        let c = out
            .iter()
            .find(|c| c.name.contains("capture instance"))
            .unwrap();
        assert!(!c.ok);
        let said = c.detail.as_ref().unwrap();
        assert!(said.contains("cannot read it"), "{said}");
        assert!(!said.contains("capture job"), "{said}");
        let remedy = c.hint.as_ref().unwrap();
        assert!(
            remedy.contains("SELECT on every captured column")
                && remedy.contains("@captured_column_list"),
            "{remedy}"
        );
    }

    #[test]
    fn mssql_ckpt_below_retention_fails_within_retention_ok() {
        let h = healthy();
        let below = mssql_verdicts(
            "orders",
            Some("dbo_orders"),
            &h,
            Some(Some("0x00000010000000010001".into())),
        );
        let ckpt = below
            .iter()
            .find(|c| c.name.contains("checkpoint"))
            .unwrap();
        assert!(!ckpt.ok, "LSN below min must fail");

        let above = mssql_verdicts(
            "orders",
            Some("dbo_orders"),
            &h,
            Some(Some("0x00000030000000010001".into())),
        );
        let ckpt = above
            .iter()
            .find(|c| c.name.contains("checkpoint"))
            .unwrap();
        assert!(ckpt.ok, "LSN above min is healthy");

        let at = mssql_verdicts(
            "orders",
            Some("dbo_orders"),
            &h,
            Some(Some("0x00000028000009F00005".into())),
        );
        let ckpt = at.iter().find(|c| c.name.contains("checkpoint")).unwrap();
        assert!(ckpt.ok, "LSN equal to the retained minimum is healthy");
    }

    #[test]
    fn mssql_agent_stopped_fails_unknown_is_a_note() {
        let mut h = healthy();
        h.agent_running = Some(false);
        let out = mssql_verdicts("orders", Some("dbo_orders"), &h, Some(None));
        let agent = out.iter().find(|c| c.name.contains("Agent")).unwrap();
        assert!(!agent.ok);

        h.agent_running = None;
        let out = mssql_verdicts("orders", Some("dbo_orders"), &h, Some(None));
        let agent = out.iter().find(|c| c.name.contains("Agent")).unwrap();
        assert!(agent.ok, "unverifiable Agent is a note, not a failure");
        assert!(agent.detail.as_ref().unwrap().contains("VIEW SERVER STATE"));
    }

    /// An unreachable server is a failed probe, never a silent pass of the MSSQL checks.
    #[test]
    fn mssql_checks_refuses_an_unreachable_server_and_adds_no_check() {
        let cfg = Config::from_yaml(
            "source:\n  type: mssql\n  url: sqlserver://sa:pw@127.0.0.1:1/db\nexports:\n\
             \x20 - name: t\n    table: t\n    mode: cdc\n    format: parquet\n\
             \x20   cdc: { capture_instance: dbo_t }\n    destination: { type: local, path: ./out }\n",
        )
        .expect("a config");
        let exports: Vec<&ExportConfig> = cfg.exports.iter().collect();
        let mut checks = Vec::new();
        let out = mssql_checks(
            "sqlserver://sa:pw@127.0.0.1:1/db",
            None,
            &exports,
            std::path::Path::new("."),
            &mut checks,
        );
        let why = format!("{:#}", out.expect_err("a dead port must be an error"));
        assert!(why.contains("TCP connect failed"), "{why}");
        assert!(checks.is_empty(), "{checks:?}");
    }

    #[test]
    fn norm_lsn_compares_across_prefix_and_case() {
        assert!(norm_lsn("0x0000001000000001") < norm_lsn("00000028000009f0"));
        assert_eq!(norm_lsn("0xABC"), norm_lsn("abc"));
    }
}
