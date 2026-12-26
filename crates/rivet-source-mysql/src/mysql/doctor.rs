//! The MySQL answers to `rivet doctor`: source auth and the binlog health of a change stream.

use crate::error::codes;
use crate::mysql::cdc;
use anyhow::OrCode as _;
use std::path::Path;

use mysql::prelude::Queryable;

use crate::config::{Config, ExportConfig, MongoConfig, TlsConfig};
use crate::error::Result;
use crate::source::preflight::{DoctorCheck, EngineDoctor, HarmNote, mib, restore_or_recover};

impl EngineDoctor for crate::mysql::MysqlEngine {
    fn check_source_auth(
        &self,
        url: &str,
        tls: Option<&TlsConfig>,
        _mongo: Option<&MongoConfig>,
    ) -> Result<()> {
        let pool = crate::mysql::connect_pool(url, tls)?;
        let mut conn = pool.get_conn().or_code(&codes::SOURCE_CONNECT_FAILED)?;
        conn.query_drop("SELECT 1")
            .or_code(&codes::SOURCE_QUERY_FAILED)?;
        Ok(())
    }

    fn harm_permission_note(&self) -> Option<HarmNote> {
        None
    }

    fn cdc_health_checks(
        &self,
        config: &Config,
        url: &str,
        exports: &[&ExportConfig],
        config_dir: &Path,
        checks: &mut Vec<DoctorCheck>,
    ) -> Result<()> {
        mysql_checks(url, config.source.tls.as_ref(), exports, config_dir, checks)
    }
}

/// `true` when the server has binary logging OFF.
fn binlog_disabled(vars: &[(String, String)]) -> bool {
    let log_bin = vars
        .iter()
        .find(|(n, _)| n.eq_ignore_ascii_case("log_bin"))
        .map(|(_, v)| v.as_str())
        .unwrap_or("OFF");
    !log_bin.eq_ignore_ascii_case("ON") && log_bin != "1"
}

/// The binlog server config CDC needs; anything else breaks capture quietly (STATEMENT rows never arrive.
fn mysql_binlog_config_verdict(vars: &[(String, String)]) -> DoctorCheck {
    let get = |k: &str| {
        vars.iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(k))
            .map(|(_, v)| v.as_str())
    };
    let name = "CDC binlog server config".to_string();
    let format = get("binlog_format").unwrap_or("?");
    let row_image = get("binlog_row_image").unwrap_or("FULL");
    if binlog_disabled(vars) {
        return DoctorCheck::new(
            name,
            false,
            Some("log_bin is OFF — there is no binlog to capture".into()),
            Some("enable binary logging (log_bin=ON) and restart".into()),
        );
    }
    if !format.eq_ignore_ascii_case("ROW") {
        return DoctorCheck::new(
            name,
            false,
            Some(format!(
                "binlog_format={format} — rivet needs row images; STATEMENT/MIXED will not work"
            )),
            Some("SET GLOBAL binlog_format=ROW (and my.cnf for restarts)".into()),
        );
    }
    if !row_image.eq_ignore_ascii_case("FULL") {
        return DoctorCheck::new(
            name,
            false,
            Some(format!(
                "binlog_row_image={row_image} — the after-image / MERGE shape needs FULL; \
                 MINIMAL drops unchanged columns"
            )),
            Some("SET GLOBAL binlog_row_image=FULL".into()),
        );
    }
    if let Some(why) = cdc::MysqlChangeStream::row_metadata_refusal(get("binlog_row_metadata")) {
        return DoctorCheck::new(
            name,
            false,
            Some(why),
            Some("SET PERSIST binlog_row_metadata = FULL;".into()),
        );
    }
    DoctorCheck::new(
        name,
        true,
        Some(
            "log_bin=ON, binlog_format=ROW, binlog_row_image=FULL, binlog_row_metadata=FULL".into(),
        ),
        None,
    )
}

enum MysqlCkpt {
    /// `cdc.checkpoint` not configured at all — every bounded run re-anchors to "now" and changes between runs are skipped.
    NoPathConfigured,
    /// Path configured, file not written yet (no run has happened).
    NotYetWritten,
    Loaded {
        file: String,
        pos: u64,
    },
}

/// Verdict for one export's checkpoint vs the server's retained binlogs.
fn mysql_ckpt_verdict(export: &str, ckpt: MysqlCkpt, logs: &[(String, u64)]) -> DoctorCheck {
    let name = format!("CDC checkpoint (export '{export}')");
    match ckpt {
        MysqlCkpt::NoPathConfigured => DoctorCheck::new(
            name,
            false,
            Some(
                "no `cdc.checkpoint` configured — MySQL has no server-side anchor, so every \
                 bounded run re-anchors to the current position and changes between runs are \
                 silently skipped"
                    .into(),
            ),
            Some("set cdc.checkpoint to a persistent path".into()),
        ),
        MysqlCkpt::NotYetWritten => DoctorCheck::new(
            name,
            true,
            Some("no checkpoint yet — the first run pins the open position".into()),
            None,
        ),
        MysqlCkpt::Loaded { file, pos } => {
            let retained = logs.iter().skip_while(|(f, _)| *f != file);
            let sizes: Vec<i64> = retained.map(|(_, size)| size.cast_signed()).collect();
            let Some((own, newer)) = sizes.split_first() else {
                return DoctorCheck::new(
                    name,
                    false,
                    Some(format!(
                        "checkpoint {file}:{pos} is below binlog retention (file purged) — the \
                         next run fails with ERROR 1236"
                    )),
                    Some(format!(
                        "{} Size binlog retention above your CDC cadence.",
                        crate::source::cdc::checkpoint_identity::RECOVER
                    )),
                );
            };
            let lag: i64 = (own - pos.cast_signed()).max(0) + newer.iter().sum::<i64>();
            DoctorCheck::new(
                name,
                true,
                Some(format!("{file}:{pos}, backlog ≈ {}", mib(lag))),
                None,
            )
        }
    }
}

fn mysql_checks(
    url: &str,
    tls: Option<&TlsConfig>,
    exports: &[&ExportConfig],
    config_dir: &Path,
    checks: &mut Vec<DoctorCheck>,
) -> Result<()> {
    let pool = crate::mysql::connect_pool(url, tls)?;
    let mut conn = pool.get_conn().or_code(&codes::SOURCE_CONNECT_FAILED)?;

    let vars: Vec<(String, String)> = conn
        .query(
            "SHOW GLOBAL VARIABLES WHERE Variable_name IN \
         ('log_bin','binlog_format','binlog_row_image','binlog_row_metadata')",
        )
        .or_code(&codes::SOURCE_QUERY_FAILED)?;
    checks.push(mysql_binlog_config_verdict(&vars));
    if binlog_disabled(&vars) {
        return Ok(());
    }

    let logs: Vec<(String, u64)> = conn
        .query_iter("SHOW BINARY LOGS")
        .or_code(&codes::SOURCE_QUERY_FAILED)?
        .filter_map(|r| r.ok())
        .filter_map(|row| {
            let file: Option<String> = row.get(0);
            let size: Option<u64> = row.get(1);
            Some((file?, size?))
        })
        .collect();

    for e in exports {
        let ckpt = match e.cdc.as_ref().and_then(|c| c.checkpoint.as_deref()) {
            None => MysqlCkpt::NoPathConfigured,
            Some(raw) => {
                let p = &crate::source::cdc::resolve_checkpoint(raw, config_dir);
                match crate::source::cdc::Position::load(p)? {
                    None => MysqlCkpt::NotYetWritten,
                    Some(pos) => {
                        match cdc::MysqlChangeStream::resume_from_checkpoint(
                            Some(&pos),
                            &p.display().to_string(),
                        ) {
                            Ok(Some((file, at))) => MysqlCkpt::Loaded { file, pos: at },
                            Ok(None) => MysqlCkpt::NotYetWritten,
                            Err(why) => {
                                checks.push(DoctorCheck::new(
                                    format!("CDC checkpoint (export '{}')", e.name),
                                    false,
                                    Some(why.to_string()),
                                    Some(restore_or_recover()),
                                ));
                                continue;
                            }
                        }
                    }
                }
            }
        };
        checks.push(mysql_ckpt_verdict(&e.name, ckpt, &logs));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vars(format: &str, image: &str) -> Vec<(String, String)> {
        vec![
            ("log_bin".into(), "ON".into()),
            ("binlog_format".into(), format.into()),
            ("binlog_row_image".into(), image.into()),
            ("binlog_row_metadata".into(), "FULL".into()),
        ]
    }

    /// `log_bin=OFF` must be RECOGNISED as the skip condition, in both spellings the server uses.
    #[test]
    fn binlog_off_is_detected_in_both_spellings_and_named_in_the_verdict() {
        let off = |v: &str| {
            vec![
                ("log_bin".to_string(), v.to_string()),
                ("binlog_format".to_string(), "ROW".to_string()),
                ("binlog_row_image".to_string(), "FULL".to_string()),
            ]
        };
        assert!(binlog_disabled(&off("OFF")), "`OFF` is binlog disabled");
        assert!(binlog_disabled(&off("0")), "8.x renders @@log_bin as 0/1");
        assert!(!binlog_disabled(&off("ON")), "`ON` must probe retention");
        assert!(!binlog_disabled(&off("1")), "`1` must probe retention");
        assert!(
            binlog_disabled(&[]),
            "a server that did not report the variable is not provably logging"
        );
        let verdict = mysql_binlog_config_verdict(&off("0"));
        assert!(!verdict.ok);
        assert!(
            verdict.detail.unwrap().contains("log_bin is OFF"),
            "the failing verdict must name the cause, not the format/image checks below it"
        );
    }

    #[test]
    fn mysql_binlog_config_requires_row_and_full() {
        assert!(mysql_binlog_config_verdict(&vars("ROW", "FULL")).ok);
        let stmt = mysql_binlog_config_verdict(&vars("STATEMENT", "FULL"));
        assert!(!stmt.ok);
        assert!(stmt.detail.unwrap().contains("STATEMENT"));
        let minimal = mysql_binlog_config_verdict(&vars("ROW", "MINIMAL"));
        assert!(!minimal.ok, "MINIMAL breaks the after-image / MERGE shape");
    }

    /// `binlog_row_metadata` other than FULL (or absent) fails the doctor, as it refuses the run.
    #[test]
    fn mysql_binlog_config_fails_on_row_metadata_other_than_full() {
        let with_meta = |m: Option<&str>| {
            let mut v = vars("ROW", "FULL");
            v.retain(|(n, _)| n != "binlog_row_metadata");
            v.extend(m.map(|m| ("binlog_row_metadata".to_string(), m.to_string())));
            mysql_binlog_config_verdict(&v)
        };
        assert!(with_meta(Some("FULL")).ok);
        for m in [Some("MINIMAL"), None] {
            let verdict = with_meta(m);
            assert!(!verdict.ok, "{m:?} must fail the doctor");
            assert!(verdict.detail.unwrap().contains("binlog_row_metadata"));
            assert_eq!(
                verdict.hint.as_deref(),
                Some("SET PERSIST binlog_row_metadata = FULL;")
            );
        }
    }

    #[test]
    fn mysql_missing_checkpoint_config_fails_purged_file_fails_with_1236() {
        let logs = vec![
            ("binlog.000003".to_string(), 1000u64),
            ("binlog.000004".to_string(), 500u64),
        ];
        let none = mysql_ckpt_verdict("orders", MysqlCkpt::NoPathConfigured, &logs);
        assert!(
            !none.ok,
            "a config-driven cdc export without a checkpoint skips changes between runs"
        );

        let fresh = mysql_ckpt_verdict("orders", MysqlCkpt::NotYetWritten, &logs);
        assert!(fresh.ok);

        let purged = mysql_ckpt_verdict(
            "orders",
            MysqlCkpt::Loaded {
                file: "binlog.000001".into(),
                pos: 4,
            },
            &logs,
        );
        assert!(!purged.ok);
        assert!(purged.detail.unwrap().contains("1236"));
    }

    #[test]
    fn mysql_backlog_sums_remainder_of_ckpt_file_plus_later_files() {
        let logs = vec![
            ("binlog.000003".to_string(), 10u64 << 20),
            ("binlog.000004".to_string(), 3u64 << 20),
            ("binlog.000005".to_string(), 2u64 << 20),
        ];
        let c = mysql_ckpt_verdict(
            "orders",
            MysqlCkpt::Loaded {
                file: "binlog.000003".into(),
                pos: 4 << 20,
            },
            &logs,
        );
        assert!(c.ok);
        assert_eq!(
            c.detail.as_deref(),
            Some("binlog.000003:4194304, backlog \u{2248} 11.0 MiB")
        );
    }

    /// An unreachable server is a failed probe, never a silent pass of the binlog checks.
    #[test]
    fn mysql_checks_refuses_an_unreachable_server_and_adds_no_check() {
        let cfg = Config::from_yaml(
            "source:\n  type: mysql\n  url: mysql://u:p@127.0.0.1:1/db\nexports:\n\
             \x20 - name: t\n    table: t\n    mode: cdc\n    format: parquet\n\
             \x20   cdc: { checkpoint: ./t.ckpt }\n    destination: { type: local, path: ./out }\n",
        )
        .expect("a config");
        let exports: Vec<&ExportConfig> = cfg.exports.iter().collect();
        let mut checks = Vec::new();
        let out = mysql_checks(
            "mysql://u:p@127.0.0.1:1/db",
            None,
            &exports,
            Path::new("."),
            &mut checks,
        );
        let why = format!("{:#}", out.expect_err("a dead port must be an error"));
        assert!(why.contains("127.0.0.1:1"), "{why}");
        assert!(checks.is_empty(), "{checks:?}");
    }
}
