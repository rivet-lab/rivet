//! Output destination: cloud-bucket / local-path / stdout, with per-cloud auth.

use std::path::{Path, PathBuf};

use crate::config::place::Layout;
use crate::egress::{is_loopback_host, request_host};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, Default)]
#[serde(deny_unknown_fields)]
pub struct DestinationConfig {
    #[serde(rename = "type")]
    pub destination_type: DestinationType,
    pub bucket: Option<String>,
    pub prefix: Option<String>,
    /// Local directory for the output files. A relative path is anchored to the directory of
    /// the config file, whatever directory rivet is started from (since 0.32; before, it was
    /// relative to the working directory).
    pub path: Option<String>,
    pub region: Option<String>,
    /// Address of an S3-compatible, GCS-compatible or Azure Blob service to use instead of the
    /// provider's own, e.g. `https://s3.corp.example.com`. A loopback address needs nothing
    /// else; any other host also needs `allow_remote_endpoint: true`.
    pub endpoint: Option<String>,
    pub credentials_file: Option<String>,
    pub access_key_env: Option<String>,
    pub secret_key_env: Option<String>,
    /// Name of an env var holding an AWS STS session token, for use with
    /// short-lived credentials issued by AWS IAM Identity Center / SSO,
    /// `aws sts assume-role`, MFA-protected sessions, EKS IAM Roles for
    /// Service Accounts, etc.  Pair with `access_key_env` + `secret_key_env`.
    /// See `docs/cloud-auth.md` for the AWS auth-flow matrix.
    pub session_token_env: Option<String>,
    pub aws_profile: Option<String>,
    /// Azure storage account name (the prefix in `<account>.blob.core.windows.net`).
    /// Plain string — not a secret. Pair with `account_key_env`.
    /// See `docs/cloud-auth.md` for the Azure auth-flow matrix.
    pub account_name: Option<String>,
    /// Name of an env var holding the Azure Storage account key.  Treated as
    /// a credential and wiped from heap on drop — same SecOps treatment as
    /// `access_key_env`.  Pair with `account_name`.  Mutually exclusive with
    /// `sas_token_env`.
    pub account_key_env: Option<String>,
    /// Name of an env var holding an Azure Storage **SAS token** — typically
    /// a short-lived, scope-limited credential issued out-of-band (Azure
    /// portal / `az storage container generate-sas` / Azure SDK).  Use this
    /// instead of `account_key_env` when the operator does not have the
    /// long-lived account key or wants per-job scoped access.  Pair with
    /// `account_name`.  Mutually exclusive with `account_key_env`.
    ///
    /// The token value is wiped from heap on drop via the same
    /// `Zeroizing<String>` wrapper as `account_key_env`.  Leading `?` is
    /// trimmed transparently so the operator can paste either the full
    /// `?sv=…&sig=…` query string or the raw token body.
    pub sas_token_env: Option<String>,
    #[serde(default)]
    pub allow_anonymous: bool,
    /// Cap on the RAM one-shot (single-PUT) upload buffers may hold, in MB
    /// (default 64; cloud destinations only). A one-shot PUT buffers the whole part;
    /// on GCS and Azure the store then records a `Content-MD5` that `validate` checks,
    /// and on every store it is one request instead of a multipart upload (S3
    /// verifies size-only either way). A part that does not fit the remaining budget
    /// streams instead, in several pieces of 5 MB at once; all streams together hold at
    /// most half of this value on top of it. `0` streams every non-empty part, one
    /// piece after another.
    /// Each distinct value is one pool per rivet process, shared by every destination
    /// configured with it (including each table of a CDC export). Different values
    /// are separate pools, so worst-case one-shot RAM is the sum of the distinct
    /// values in use; under `parallel_export_processes` every child has its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oneshot_budget_mb: Option<u64>,
    /// Allow `endpoint` to name a host other than this machine: every exported file goes to
    /// that host, in requests signed with this destination's credential. Off by default.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub allow_remote_endpoint: bool,
    /// Allow a remote `endpoint` to be `http://`: every exported row, and a SAS or OAuth token,
    /// then crosses the network unencrypted. Only for a network path that is already trusted.
    /// Needs `allow_remote_endpoint: true` too. Off by default.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub allow_plaintext: bool,
    /// PEM file of the private CA that signed the certificate of `endpoint`, trusted beside the
    /// built-in public roots. A relative path is read beside the config file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_file: Option<String>,
}

crate::engine::enum_with_all! {
    #[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, Copy, PartialEq, Eq, Default)]
    #[serde(rename_all = "lowercase")]
    pub enum DestinationType {
        #[default]
        Local,
        S3,
        Gcs,
        Azure,
        Stdout,
    }
}

impl DestinationType {
    /// Stable lowercase string label for persistence and display.
    pub fn label(self) -> &'static str {
        match self {
            DestinationType::Local => "local",
            DestinationType::S3 => "s3",
            DestinationType::Gcs => "gcs",
            DestinationType::Azure => "azure",
            DestinationType::Stdout => "stdout",
        }
    }
}

impl DestinationConfig {
    /// The bucket a cloud destination writes to, or the `RIVET_CONFIG_DESTINATION_SETTING_MISSING` refusal of one that names none.
    pub fn required_bucket(&self, subject: &str) -> crate::error::Result<&str> {
        self.bucket.as_deref().ok_or_else(|| {
            let what = match self.destination_type {
                DestinationType::Azure => "'bucket' (container name)",
                DestinationType::Local
                | DestinationType::S3
                | DestinationType::Gcs
                | DestinationType::Stdout => "'bucket'",
            };
            crate::error::coded(
                crate::error::codes::CONFIG_DESTINATION_SETTING_MISSING,
                format!(
                    "{subject}: the {} destination requires {what}",
                    self.destination_type.label()
                ),
            )
        })
    }

    /// The destination as an operator would type it to find the prefix again.
    pub fn uri(&self) -> String {
        let in_bucket = |scheme: &str| {
            format!(
                "{scheme}://{}/{}",
                self.bucket.as_deref().unwrap_or(""),
                self.prefix.as_deref().unwrap_or("")
            )
        };
        match self.destination_type {
            DestinationType::Local => {
                let path = self.path.as_deref().or(self.prefix.as_deref());
                format!("file://{}", path.unwrap_or("."))
            }
            DestinationType::S3 => in_bucket("s3"),
            DestinationType::Gcs => in_bucket("gs"),
            DestinationType::Azure => in_bucket("az"),
            DestinationType::Stdout => "stdout".to_string(),
        }
    }

    /// Where the files are in the store that holds them: the bucket, empty for a local directory, and the key prefix.
    pub fn bucket_and_prefix(&self) -> (Option<&str>, &str) {
        match self.destination_type {
            DestinationType::Local => {
                let path = self.path.as_deref().or(self.prefix.as_deref());
                (Some(""), path.unwrap_or("").trim_start_matches('/'))
            }
            DestinationType::S3
            | DestinationType::Gcs
            | DestinationType::Azure
            | DestinationType::Stdout => {
                (self.bucket.as_deref(), self.prefix.as_deref().unwrap_or(""))
            }
        }
    }

    /// This destination with the location of `uri`, one of its own [`Self::uri`]s before its placeholders were resolved.
    pub fn written_as(&self, uri: Option<&str>) -> Self {
        let mut written = self.clone();
        let Some(uri) = uri else {
            return written;
        };
        let bucket = self.bucket.as_deref().unwrap_or("");
        let at = match self.destination_type {
            DestinationType::Local => uri.strip_prefix("file://"),
            DestinationType::S3 => uri.strip_prefix(&format!("s3://{bucket}/")),
            DestinationType::Gcs => uri.strip_prefix(&format!("gs://{bucket}/")),
            DestinationType::Azure => uri.strip_prefix(&format!("az://{bucket}/")),
            DestinationType::Stdout => None,
        };
        let location = match self.path.is_some() {
            true => &mut written.path,
            false => &mut written.prefix,
        };
        if let Some(at) = at {
            *location = Some(at.to_string());
        }
        written
    }

    /// Anchor a relative local `path` (or the `prefix` a local destination uses as one) to `config_dir`, so one config names one directory from every working directory.
    pub(crate) fn anchor(&mut self, config_dir: &Path) -> Option<String> {
        if self.destination_type != DestinationType::Local {
            return None;
        }
        let p = self.path.as_mut().or(self.prefix.as_mut())?;
        if Path::new(p.as_str()).is_absolute() {
            return None;
        }
        let written = p.clone();
        *p = normalized(&config_dir.join(p.as_str()))
            .to_string_lossy()
            .into_owned();
        Some(written)
    }

    /// Whether every host that writes here writes to one place: neither a folder or the output of the host, nor a store that runs on it.
    pub fn is_one_for_every_host(&self) -> bool {
        let on_the_host = |url: &str| request_host(url).is_some_and(|host| is_loopback_host(&host));
        match self.destination_type {
            DestinationType::Local | DestinationType::Stdout => false,
            DestinationType::S3 | DestinationType::Gcs | DestinationType::Azure => {
                !self.endpoint.as_deref().is_some_and(on_the_host)
            }
        }
    }

    /// The state key of a CDC table's snapshot baseline: its destination.
    pub fn state_key(&self) -> String {
        format!(
            "{}/{}",
            self.bucket.as_deref().unwrap_or(""),
            self.path
                .as_deref()
                .or(self.prefix.as_deref())
                .unwrap_or("")
        )
    }
}

crate::engine::enum_with_all! {
    /// A placeholder a destination path or prefix names, in the order `destination::placeholder::apply` substitutes them.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Placeholder {
        Export,
        Table,
        Date,
        RunId,
    }
}

impl Placeholder {
    /// The token as a path or prefix spells it.
    pub const fn token(self) -> &'static str {
        match self {
            Self::Export => "{export}",
            Self::Table => "{table}",
            Self::Date => "{date}",
            Self::RunId => "{run_id}",
        }
    }
}

/// `path` with its `.` and `..` components folded lexically.
pub(crate) fn normalized(path: &Path) -> PathBuf {
    use std::path::Component;
    let mut out = PathBuf::new();
    for c in path.components() {
        #[expect(clippy::wildcard_enum_match_arm)]
        match c {
            Component::CurDir => {}
            Component::ParentDir
                if matches!(out.components().next_back(), Some(Component::Normal(_))) =>
            {
                out.pop();
            }
            c => out.push(c),
        }
    }
    out
}

/// The transition decision for a relative local path.
fn relative_path_moved(old: &Layout<'_>, new: &Layout<'_>) -> bool {
    old.root != new.root
        && old.holds()
        && seeded!(
            "relative-destination-path-moved-by-the-upgrade",
            new.holds(),
            !new.holds()
        )
}

/// Anchor every relative local destination path to the config file's directory.
pub(super) fn anchor_paths(
    exports: &mut [crate::config::ExportConfig],
    config_path: &str,
    cwd: Option<std::path::PathBuf>,
) -> crate::error::Result<()> {
    let Some(dir) = std::path::absolute(config_path)
        .ok()
        .and_then(|p| p.parent().map(normalized))
    else {
        return Ok(());
    };
    let cwd = cwd.filter(|c| *c != dir);
    for export in exports {
        let Some(written) = export.destination.anchor(&dir) else {
            continue;
        };
        let Some(cwd) = &cwd else { continue };
        let old = Layout::of(&cwd.join(&written), export);
        let now = export.destination.path.as_deref();
        let now = now.or(export.destination.prefix.as_deref());
        let new = Layout::of(Path::new(now.unwrap_or("")), export);
        if relative_path_moved(&old, &new) {
            crate::rivet_bail!(
                crate::error::codes::DEST_RELATIVE_PATH_MOVED,
                "export '{}': `destination.path: {written}` is relative and names {} (beside the config) since 0.32, while {} (under the working directory, where a release before 0.32 wrote it) holds this export's files and {} holds none: move the files to {} (or remove them if nothing needs them any more), or make `destination.path` absolute",
                export.name,
                new.root.display(),
                old.root.display(),
                new.root.display(),
                new.root.display()
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::config::destination::{
        DestinationConfig, DestinationType, anchor_paths, normalized, relative_path_moved,
    };
    use crate::config::place::Layout;
    use std::path::Path;

    /// The export `orders` of a config, with `more` among its settings.
    fn orders(more: &str) -> crate::config::ExportConfig {
        let yaml = format!(
            "name: orders\nformat: parquet\n\
             destination: {{ type: local, path: ./out }}\n{more}"
        );
        serde_yaml_ng::from_str(&yaml).unwrap()
    }

    /// Write the manifest of a run named `name`, of the export `family`, into `dir`.
    fn plant(dir: &Path, name: &str, family: &str) {
        std::fs::create_dir_all(dir).unwrap();
        let text = format!(r#"{{"export_name":"{name}","export_family":"{family}","run_id":"r"}}"#);
        std::fs::write(dir.join("manifest.json"), text).unwrap();
    }

    /// The four cases of the transition decision.
    #[test]
    fn a_relative_path_has_moved_only_when_the_old_place_alone_holds_the_export() {
        let root = tempfile::tempdir().unwrap();
        let (cwd, beside) = (root.path().join("cwd/out"), root.path().join("cfg/out"));
        let orders = orders("");
        let dated = |at: &Path| Layout::of(&at.join("{date}"), &orders);
        let (old, new) = (dated(&cwd), dated(&beside));
        assert!(!relative_path_moved(&old, &new), "neither holds");
        plant(&cwd.join("2026-10-16"), "items", "items");
        assert!(
            !relative_path_moved(&old, &new),
            "another export's manifest is not this export's"
        );
        plant(&cwd.join("2026-10-17"), "orders", "");
        assert!(
            relative_path_moved(&old, &new),
            "the old place alone holds it (one level down)"
        );
        assert!(!relative_path_moved(&old, &old), "the same directory");
        plant(&beside.join("2026-10-18"), "orders", "orders");
        assert!(!relative_path_moved(&old, &new), "both hold");
        assert_eq!(
            normalized(Path::new("/home/op/../etc/rivet/./out/..")),
            Path::new("/home/etc/rivet")
        );
        assert_eq!(
            normalized(Path::new("../out/./x")),
            Path::new("../out/x"),
            "a leading `..` has nothing to fold into and stays"
        );
    }

    /// Every layout a run writes is found in the old place, and the same one in the new place ends the refusal.
    #[test]
    fn a_relative_path_has_moved_in_every_layout_a_run_writes() {
        let by_month = "partition_by: d\npartition_granularity: month\n";
        let cdc = "mode: cdc\ntables: [items]\n";
        for (path, more, at, name, family) in [
            (
                "out/{partition}",
                by_month,
                "out/d=2026-01",
                "orders__2026-01",
                "orders__2026-01",
            ),
            (
                "out/{partition}",
                by_month,
                "out/d=__HIVE_DEFAULT_PARTITION__",
                "orders__null",
                "",
            ),
            (
                "{export}/x/{date}/{partition}",
                by_month,
                "orders__2026/x/2026-01-02/d=2026",
                "orders__2026",
                "",
            ),
            ("out/{date}", "", "out/2026-01-02", "orders", "orders"),
            ("out", "", "out", "orders#3", "orders"),
            ("out", "", "out", "orders#3", ""),
            ("out", cdc, "out", "public.items", "orders"),
            ("out/{date}", cdc, "out/2026-01-02/items", "items", "orders"),
            (
                "out",
                cdc,
                "out/items/snapshot",
                "orders__snapshot_items",
                "orders",
            ),
            (
                "out",
                cdc,
                "out/items/snapshot",
                "orders__snapshot_items",
                "",
            ),
        ] {
            let root = tempfile::tempdir().unwrap();
            let (cwd, beside) = (root.path().join("cwd"), root.path().join("cfg"));
            let orders = orders(more);
            let (old, new) = (
                Layout::of(&cwd.join(path), &orders),
                Layout::of(&beside.join(path), &orders),
            );
            plant(&cwd.join(at), name, family);
            assert!(relative_path_moved(&old, &new), "{path}: {name} at {at}");
            plant(&beside.join(at), name, family);
            assert!(!relative_path_moved(&old, &new), "{path}: both hold");
        }
    }

    /// A partition's name is this export's only while the export is partitioned, and a capture's table never lends its name.
    #[test]
    fn a_manifest_of_another_export_moves_nothing() {
        for (more, at, name, family) in [
            ("", "out", "orders__2026-01", "orders__2026-01"),
            (
                "partition_by: d\n",
                "out",
                "orders__archive",
                "orders__archive",
            ),
            ("", "out", "orders", "stream"),
            ("", "out/a", "orders", "orders"),
            ("mode: cdc\ntable: items\n", "out/other", "orders", "orders"),
        ] {
            let root = tempfile::tempdir().unwrap();
            plant(&root.path().join("cwd").join(at), name, family);
            let orders = orders(more);
            let at = |dir: &str| Layout::of(&root.path().join(dir).join("out"), &orders);
            assert!(
                !relative_path_moved(&at("cwd"), &at("cfg")),
                "{name} of {family}"
            );
        }
    }

    /// A directory a placeholder cannot name is not entered, whatever lies in it.
    #[test]
    fn a_directory_the_path_cannot_name_moves_nothing() {
        let by_month = "partition_by: d\n";
        for (path, more, at, name) in [
            ("{date}", "", "archive", "orders"),
            ("{date}", by_month, "archive", "orders__2026-01"),
            ("{export}", "", "items", "orders"),
            ("{export}", by_month, "items", "orders__2026-01"),
            ("x-{date}", by_month, "y-2026-01-02", "orders__2026-01"),
            ("{partition}", by_month, "e=2026-01", "orders__2026-01"),
            (
                "{partition}/out",
                by_month,
                "d=2026-01/out-old",
                "orders__2026-01",
            ),
        ] {
            let root = tempfile::tempdir().unwrap();
            let orders = orders(more);
            plant(&root.path().join("cwd").join(at), name, name);
            let at_dir = |dir: &str| Layout::of(&root.path().join(dir).join(path), &orders);
            assert!(
                !relative_path_moved(&at_dir("cwd"), &at_dir("cfg")),
                "{path}: {at}"
            );
        }
    }

    /// The one resolver refuses only from ANOTHER working directory whose place holds the export.
    #[test]
    fn a_config_loaded_from_another_directory_is_refused_while_that_directory_holds_the_export() {
        let root = tempfile::tempdir().unwrap();
        let (cwd, cfg_dir) = (root.path().join("cwd"), root.path().join("cfg"));
        std::fs::create_dir_all(cwd.join("out")).unwrap();
        std::fs::create_dir_all(&cfg_dir).unwrap();
        std::fs::write(
            cwd.join("out/manifest.json"),
            r#"{"export_name":"orders","run_id":"r"}"#,
        )
        .unwrap();
        let config_path = cfg_dir.join("rivet.yaml");
        let load = || {
            crate::config::Config::from_yaml(
                "source: { type: postgres, url: \"postgresql://u:p@127.0.0.1:1/db\" }\n\
                 exports:\n  - name: orders\n    table: orders\n    mode: full\n    format: parquet\n\
                 \x20   destination: { type: local, path: ./out }\n",
            )
            .unwrap()
        };
        let err = anchor_paths(
            &mut load().exports,
            config_path.to_str().unwrap(),
            Some(cwd.clone()),
        )
        .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_DEST_RELATIVE_PATH_MOVED", 5);
        let said = format!("{err:#}");
        for dir in [&cwd.join("out"), &cfg_dir.join("out")] {
            assert!(said.contains(dir.to_str().unwrap()), "{said}");
        }
        anchor_paths(
            &mut load().exports,
            config_path.to_str().unwrap(),
            Some(cfg_dir.clone()),
        )
        .expect("from the config's own directory nothing is checked");
        anchor_paths(&mut load().exports, config_path.to_str().unwrap(), None)
            .expect("no working directory, nothing to compare");
    }

    /// The one resolver: a relative local path lands under the CONFIG's directory, not the working directory the test runs in.
    #[test]
    fn a_relative_local_path_is_anchored_to_the_config_directory() {
        let elsewhere = tempfile::tempdir().unwrap();
        let config_dir = elsewhere.path();
        assert_ne!(std::env::current_dir().unwrap(), config_dir);
        let local = |path: Option<&str>, prefix: Option<&str>| DestinationConfig {
            path: path.map(Into::into),
            prefix: prefix.map(Into::into),
            ..Default::default()
        };
        let mut d = local(Some("./out/{date}/"), None);
        assert_eq!(d.anchor(config_dir).as_deref(), Some("./out/{date}/"));
        assert_eq!(
            d.path.as_deref(),
            Some(config_dir.join("out/{date}").to_str().unwrap())
        );
        let mut as_prefix = local(None, Some("out"));
        as_prefix.anchor(config_dir);
        assert_eq!(
            as_prefix.prefix.as_deref(),
            Some(config_dir.join("out").to_str().unwrap())
        );
        let mut absolute = local(Some("/data/out"), None);
        assert_eq!(absolute.anchor(config_dir), None);
        assert_eq!(absolute.path.as_deref(), Some("/data/out"));
        let mut cloud = DestinationConfig {
            destination_type: DestinationType::S3,
            bucket: Some("b".into()),
            prefix: Some("exports/".into()),
            ..Default::default()
        };
        cloud.anchor(config_dir);
        assert_eq!(cloud.prefix.as_deref(), Some("exports/"));
    }

    /// `Config::load` is where every command anchors.
    #[test]
    fn a_loaded_config_anchors_its_relative_local_paths_once() {
        let elsewhere = tempfile::tempdir().unwrap();
        let config_path = elsewhere.path().join("rivet.yaml");
        std::fs::write(
            &config_path,
            "source: { type: postgres, url: \"postgresql://u:p@127.0.0.1:1/db\" }\n\
             exports:\n\
             \x20 - name: orders\n    table: orders\n    mode: full\n    format: parquet\n\
             \x20   destination: { type: local, path: ./out/orders }\n\
             \x20 - name: feed\n    table: feed\n    mode: full\n    format: csv\n\
             \x20   destination: { type: s3, bucket: b, prefix: feed/, region: us-east-1 }\n",
        )
        .unwrap();
        let cfg = crate::config::Config::load(config_path.to_str().unwrap()).unwrap();
        let anchored = elsewhere.path().join("out/orders");
        assert_eq!(
            cfg.exports[0].destination.path.as_deref(),
            anchored.to_str()
        );
        assert_eq!(
            cfg.exports[0].destination.uri(),
            format!("file://{}", anchored.display())
        );
        assert_eq!(cfg.exports[1].destination.prefix.as_deref(), Some("feed/"));
    }

    #[test]
    fn a_destination_state_key_is_its_bucket_and_path_or_prefix() {
        let mut d = DestinationConfig {
            bucket: Some("b".into()),
            prefix: Some("p/".into()),
            ..Default::default()
        };
        assert_eq!(d.state_key(), "b/p/");
        d.path = Some("out/".into());
        assert_eq!(d.state_key(), "b/out/");
    }

    #[test]
    fn a_destination_uri_names_its_store_with_its_bucket_and_prefix_or_its_path() {
        use DestinationType::*;
        let at =
            |destination_type, bucket: Option<&str>, prefix: Option<&str>, path: Option<&str>| {
                DestinationConfig {
                    destination_type,
                    bucket: bucket.map(Into::into),
                    prefix: prefix.map(Into::into),
                    path: path.map(Into::into),
                    ..Default::default()
                }
                .uri()
            };
        assert_eq!(at(Local, None, Some("p/"), Some("/out")), "file:///out");
        assert_eq!(at(Local, None, Some("p/"), None), "file://p/");
        assert_eq!(at(Local, None, None, None), "file://.");
        assert_eq!(at(S3, Some("b"), Some("p/"), Some("/out")), "s3://b/p/");
        assert_eq!(at(S3, Some("b"), None, None), "s3://b/");
        assert_eq!(at(Gcs, Some("b"), Some("p/"), None), "gs://b/p/");
        assert_eq!(at(Gcs, Some("b"), None, None), "gs://b/");
        assert_eq!(at(Azure, Some("c"), Some("p/"), None), "az://c/p/");
        assert_eq!(at(Azure, Some("c"), None, None), "az://c/");
        assert_eq!(at(Stdout, Some("b"), Some("p/"), Some("/out")), "stdout");
    }

    /// A destination takes back the location its own URI names and keeps the rest of itself.
    #[test]
    fn a_destination_is_rebuilt_from_the_uri_it_was_written_as() {
        use DestinationType::*;
        for destination_type in [Local, S3, Gcs, Azure] {
            let resolved = DestinationConfig {
                destination_type,
                bucket: (destination_type != Local).then(|| "b".into()),
                prefix: Some("orders/2026-03-05".into()),
                region: Some("eu".into()),
                ..Default::default()
            };
            let written = DestinationConfig {
                prefix: Some("orders/{date}".into()),
                ..resolved.clone()
            };
            let uri = written.uri();
            assert_eq!(resolved.written_as(Some(&uri)).uri(), uri);
            let kept = resolved.written_as(None);
            assert_eq!(
                (kept.uri(), kept.region),
                (resolved.uri(), Some("eu".into()))
            );
        }
    }

    #[test]
    fn destination_type_labels_stable() {
        assert_eq!(DestinationType::Local.label(), "local");
        assert_eq!(DestinationType::S3.label(), "s3");
        assert_eq!(DestinationType::Gcs.label(), "gcs");
        assert_eq!(DestinationType::Azure.label(), "azure");
        assert_eq!(DestinationType::Stdout.label(), "stdout");
    }
}
