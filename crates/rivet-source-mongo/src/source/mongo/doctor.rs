//! The MongoDB answers to `rivet doctor`: source auth and the change-stream health of a source.

use std::path::Path;

use crate::config::{Config, ExportConfig, MongoConfig, TlsConfig};
use crate::error::Result;
use crate::source::engine_interface::EngineInterface;
use crate::source::mongo;
use crate::source::mongo::cdc;
use crate::source::mongo::id_types;
use crate::source::preflight::{DoctorCheck, EngineDoctor, HarmNote, restore_or_recover};

impl EngineDoctor for mongo::MongoEngine {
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
            sample: |url, tls| {
                mongo::MongoSession::connect(url, tls)
                    .ok()?
                    .may_read_server_status()
            },
            text: "[note] This MongoDB user may not run serverStatus, so source-harm metrics will be \
                   absent and `rivet check` cannot see the server's free connections. Data \
                   extraction is unaffected. Grant with: db.getSiblingDB(\"admin\")\
                   .grantRolesToUser(\"your_user\", [\"clusterMonitor\"])",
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
        mongo_checks(
            config,
            url,
            config.source.tls.as_ref(),
            exports,
            config_dir,
            checks,
        )
    }
}

/// The replica-set requirement and the declared capture-fidelity tier of a probed server.
fn mongo_capability_verdicts(cap: &cdc::MongoCdcCapability) -> Vec<DoctorCheck> {
    let version = &cap.server_version;
    let (serves, detail) = match cap.deployment {
        cdc::Deployment::ReplicaSet => (true, format!("replica set (server {version})")),
        cdc::Deployment::Sharded => (
            true,
            format!("sharded cluster through mongos (server {version})"),
        ),
        cdc::Deployment::Standalone => (
            false,
            format!("server {version} is standalone — change streams unavailable"),
        ),
    };
    let replica_set = DoctorCheck::new(
        "CDC replica set".into(),
        serves,
        Some(detail),
        (!serves).then(|| {
            "MongoDB change streams require a replica set (a single-node one is fine): restart \
                 mongod with --replSet and run rs.initiate()"
                .to_string()
        }),
    );
    let tier = DoctorCheck::new(
        "CDC capture tier".into(),
        true,
        Some(cap.tier().to_string()),
        (cap.major < 6).then(|| {
            "upgrade to MongoDB 6.0+ and enable changeStreamPreAndPostImages for delete \
                 pre-images (update documents stay current-state lookups)"
                .to_string()
        }),
    );
    vec![replica_set, tier]
}

fn mongo_checks(
    config: &Config,
    url: &str,
    tls: Option<&TlsConfig>,
    exports: &[&ExportConfig],
    config_dir: &Path,
    checks: &mut Vec<DoctorCheck>,
) -> Result<()> {
    let cap = cdc::probe_capability(url, tls)?;

    for e in exports {
        let Some(raw) = e.cdc.as_ref().and_then(|c| c.checkpoint.as_deref()) else {
            continue;
        };
        let path = &crate::source::cdc::resolve_checkpoint(raw, config_dir);
        let name = format!("CDC checkpoint (export '{}')", e.name);
        match crate::source::cdc::Position::load(path) {
            Ok(None) => checks.push(DoctorCheck::new(
                name,
                true,
                Some("not written yet — the first run pins its own anchor".into()),
                None,
            )),
            Ok(Some(pos)) => match cdc::decode_resume_token(&pos.0) {
                Ok(_) => {
                    let seen = id_types::IdTypes::from_checkpoint(&pos.0);
                    let mixed = id_types::keyed_tables(config, e)
                        .into_iter()
                        .find_map(|t| seen.refuse_if_mixed(&t).err());
                    match mixed {
                        None => checks.push(DoctorCheck::new(
                            name,
                            true,
                            Some("resume token readable".into()),
                            None,
                        )),
                        Some(why) => checks.push(DoctorCheck::new(
                            name,
                            false,
                            Some(format!("{why:#} — the run refuses this export")),
                            Some(crate::error::codes::SOURCE_ID_TYPES_MIXED.action.into()),
                        )),
                    }
                }
                Err(why) => checks.push(DoctorCheck::new(
                    name,
                    false,
                    Some(format!("{why} — the run refuses this file")),
                    Some(restore_or_recover()),
                )),
            },
            Err(why) => checks.push(DoctorCheck::new(
                name,
                false,
                Some(why.to_string()),
                Some(restore_or_recover()),
            )),
        }
    }
    checks.extend(mongo_capability_verdicts(&cap));
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::source::mongo::MongoEngine;
    use crate::source::mongo::cdc::{Deployment, MongoCdcCapability};
    use crate::source::mongo::doctor::mongo_capability_verdicts;
    use crate::source::mongo::fake_server::FakeMongo;
    use crate::source::preflight::EngineDoctor;
    use mongodb::bson::doc;

    /// The advisory is for a login the server refuses `serverStatus`; any other failure is not read as a missing right.
    #[test]
    fn the_harm_note_is_for_a_login_refused_server_status() {
        let sample = MongoEngine.harm_permission_note().expect("a note").sample;
        let fake = FakeMongo::serving(&[1; 16], Vec::new());
        assert_eq!(sample(&fake.url("app"), None), Some(true));
        let refused = |code: i32, name: &str| doc! { "ok": 0.0, "errmsg": "no", "code": code, "codeName": name };
        fake.shelf.lock().unwrap().status_refused = Some(refused(13, "Unauthorized"));
        assert_eq!(sample(&fake.url("app"), None), Some(false));
        fake.shelf.lock().unwrap().status_refused = Some(refused(59, "CommandNotFound"));
        assert_eq!(sample(&fake.url("app"), None), None);
    }

    /// A standalone fails with the replica-set remedy; the tier hints an upgrade only below 6.0.
    #[test]
    fn mongo_capability_verdicts_fail_a_standalone_and_hint_only_below_six() {
        let cap = |deployment, major| MongoCdcCapability {
            deployment,
            server_version: format!("{major}.0.1"),
            major,
        };
        let v = mongo_capability_verdicts(&cap(Deployment::ReplicaSet, 6));
        assert_eq!(v.len(), 2);
        assert_eq!((v[0].name.as_str(), v[0].ok), ("CDC replica set", true));
        assert_eq!(v[0].detail.as_deref(), Some("replica set (server 6.0.1)"));
        assert_eq!(v[0].hint, None);
        assert_eq!((v[1].name.as_str(), v[1].ok), ("CDC capture tier", true));
        assert_eq!(
            v[1].detail.as_deref(),
            Some(cap(Deployment::ReplicaSet, 6).tier())
        );
        assert_eq!(v[1].hint, None, "6.0 is the full tier: no upgrade hint");
        assert_eq!(
            mongo_capability_verdicts(&cap(Deployment::ReplicaSet, 7))[1].hint,
            None
        );

        let v = mongo_capability_verdicts(&cap(Deployment::Sharded, 6));
        assert_eq!((v[0].ok, v[0].hint.as_deref()), (true, None));
        assert_eq!(
            v[0].detail.as_deref(),
            Some("sharded cluster through mongos (server 6.0.1)")
        );

        let v = mongo_capability_verdicts(&cap(Deployment::Standalone, 5));
        assert!(!v[0].ok, "a standalone cannot open a change stream");
        assert_eq!(
            v[0].detail.as_deref(),
            Some("server 5.0.1 is standalone — change streams unavailable")
        );
        assert!(
            v[0].hint
                .as_deref()
                .is_some_and(|h| h.contains("--replSet"))
        );
        assert!(v[1].ok, "the tier is informational");
        assert!(
            v[1].hint
                .as_deref()
                .is_some_and(|h| h.contains("upgrade to MongoDB 6.0+"))
        );
        let hint = v[1].hint.as_deref().unwrap_or_default();
        assert!(
            !hint.contains("post-image"),
            "below 6.0 no post-image is promised: {hint}"
        );
        assert!(hint.contains("delete pre-images"), "{hint}");
    }
}
