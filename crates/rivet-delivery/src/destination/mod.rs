//! **Layer: Execution**

mod azure;
mod cloud;
pub use cloud::{add_transient_retries, transient_retries_summary, transient_retries_total};
pub(crate) mod gcs;
pub(crate) mod local;
pub(crate) mod placeholder;
mod s3;
pub(crate) mod scratch;
pub(crate) mod stdout;
pub(crate) mod store_writer;
mod transport;
mod uploads;

use std::path::Path;

use crate::config::DestinationConfig;
use crate::error::Result;

/// The point at which a write is considered durably committed and visible to readers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteCommitProtocol {
    /// The write is atomic from the caller's perspective.
    Atomic,
    /// The object is not committed until the internal writer handle is closed.
    FinalizeOnClose,
    /// Data is streamed to an unbuffered output with no atomic commit boundary.
    Streaming,
}

impl WriteCommitProtocol {
    /// Does this destination leave NAMED OBJECTS behind that a later process can list, stat, or overwrite?
    pub fn leaves_objects_at_rest(self) -> bool {
        match self {
            Self::Atomic | Self::FinalizeOnClose => true,
            Self::Streaming => false,
        }
    }
}

/// Operational guarantees provided by a destination backend.
#[derive(Debug, Clone)]
pub struct DestinationCapabilities {
    /// When the written output is considered durably committed.
    pub commit_protocol: WriteCommitProtocol,
    /// Whether writing the same key twice produces a clean replacement with no leftover artifacts from the previous attempt.
    pub idempotent_overwrite: bool,
    /// Whether a failed `write()` can be retried without manual cleanup.
    pub retry_safe: bool,
    /// Whether a failed `write()` can leave a partial file or object at the destination.
    pub partial_write_risk: bool,
}

/// Read-side metadata for a single object at the destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    /// Object key relative to the destination's configured prefix.
    pub key: String,
    pub size_bytes: u64,
    /// The object's content MD5 from listing / stat metadata, when the backend exposes one — `None` otherwise.
    pub content_md5: Option<String>,
    /// When the store last changed the object; `None` where it does not say.
    pub changed_at: Option<std::time::SystemTime>,
}

/// What a [`Destination::write`] reports about the object it just stored.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WriteOutcome {
    /// The store-reported content checksum (base64 MD5 or hex ETag), or `None`.
    pub content_md5: Option<String>,
}

impl WriteOutcome {
    /// A write that reported no content checksum (local FS, streamed uploads).
    pub fn opaque() -> Self {
        Self { content_md5: None }
    }
}

/// Object-safe surface for upload backends.
pub trait Destination: Send + Sync {
    /// Write `local_path` to `remote_key`, returning what the store reported about the stored object (see [`WriteOutcome`]).
    fn write(&self, local_path: &Path, remote_key: &str) -> Result<WriteOutcome>;

    /// Describe the operational guarantees of this destination backend.
    fn capabilities(&self) -> DestinationCapabilities;

    /// List every object at or below `prefix`, in **unspecified** order.
    fn list_prefix(
        &self,
        prefix: &str,
    ) -> crate::error::Result<Vec<crate::destination::ObjectMeta>>;

    /// Read the full body of `key` into memory.
    fn read(&self, key: &str) -> crate::error::Result<Vec<u8>>;

    /// Stat `key`, returning `None` if the object does not exist and the underlying backend can disambiguate "absent" from a hard error.
    fn head(&self, key: &str) -> crate::error::Result<Option<crate::destination::ObjectMeta>>;

    /// Delete the object at `key` under the destination prefix; an absent key is Ok.
    fn remove(&self, key: &str) -> crate::error::Result<()>;

    /// Move `from` to `to` at the destination prefix.
    fn r#move(&self, from: &str, to: &str) -> crate::error::Result<()>;

    /// Abort the uploads that were begun under the destination prefix, never completed, and are of an object whose name `owned` accepts; how many went. None where the store keeps no such upload.
    fn abort_unfinished_uploads(&self, owned: &dyn Fn(&str) -> bool) -> Result<usize>;
}

/// Log destination capabilities at DEBUG level and emit a WARN when the backend is not retry-safe but retries are configured.
pub fn log_capabilities(
    export_name: &str,
    dest: &dyn Destination,
    dest_kind: crate::config::DestinationType,
    max_retries: u32,
) {
    let caps = dest.capabilities();
    log::debug!(target: "rivet::destination",
        "export '{}': destination commit_protocol={:?} idempotent={} retry_safe={} partial_risk={}",
        export_name,
        caps.commit_protocol,
        caps.idempotent_overwrite,
        caps.retry_safe,
        caps.partial_write_risk,
    );
    if !caps.retry_safe && max_retries > 0 {
        log::warn!(target: "rivet::destination",
            "export '{}': {} destination is not retry-safe (max_retries={}); \
             partial artifacts may exist at destination on failure — manual cleanup may be needed",
            export_name,
            dest_kind.label(),
            max_retries,
        );
    }
}

pub fn create_destination(config: &DestinationConfig) -> Result<Box<dyn Destination>> {
    use crate::config::DestinationType;
    match config.destination_type {
        DestinationType::Local => Ok(CodedWrites::boxed(local::LocalDestination::new(config)?)),
        DestinationType::S3 => Ok(CodedWrites::boxed(s3::S3Destination::new(config)?)),
        DestinationType::Gcs => Ok(CodedWrites::boxed(gcs::GcsDestination::new(config)?)),
        DestinationType::Azure => Ok(CodedWrites::boxed(azure::AzureDestination::new(config)?)),
        DestinationType::Stdout => Ok(Box::new(stdout::StdoutDestination::new()?)),
    }
}

/// A prefix destination whose failed write carries `RIVET_DEST_MANIFEST_NOT_WRITTEN` when the backend gave it no code.
struct CodedWrites<D>(D);

impl<D: Destination + 'static> CodedWrites<D> {
    /// `dest` behind the write coder.
    fn boxed(dest: D) -> Box<dyn Destination> {
        Box::new(Self(dest))
    }
}

/// `err` from writing `remote_key`, under `RIVET_DEST_MANIFEST_NOT_WRITTEN` unless it already carries a code.
fn code_write_failure(err: anyhow::Error, remote_key: &str) -> anyhow::Error {
    let coded = crate::error::named_code(&err).is_some();
    if seeded!("refused-write-uncoded-on-run", true, coded) {
        return err;
    }
    let verdict = crate::error::retry::classify_error(&err);
    let said = match crate::error::store_connect_failure(&err) {
        Some(failed) => format!("{}; `{remote_key}` was not written", failed.told()),
        None => format!("the destination refused the write of `{remote_key}`"),
    };
    err.context(
        crate::error::CodedError::new(crate::error::codes::DEST_MANIFEST_NOT_WRITTEN, said)
            .over(verdict),
    )
}

impl<D: Destination> Destination for CodedWrites<D> {
    fn write(&self, local_path: &Path, remote_key: &str) -> Result<WriteOutcome> {
        self.0
            .write(local_path, remote_key)
            .map_err(|e| code_write_failure(e, remote_key))
    }

    fn capabilities(&self) -> DestinationCapabilities {
        self.0.capabilities()
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.0.list_prefix(prefix)
    }

    fn read(&self, key: &str) -> Result<Vec<u8>> {
        self.0.read(key)
    }

    fn head(&self, key: &str) -> Result<Option<ObjectMeta>> {
        self.0.head(key)
    }

    fn remove(&self, key: &str) -> Result<()> {
        self.0.remove(key)
    }

    fn r#move(&self, from: &str, to: &str) -> Result<()> {
        self.0.r#move(from, to)
    }

    fn abort_unfinished_uploads(&self, owned: &dyn Fn(&str) -> bool) -> Result<usize> {
        self.0.abort_unfinished_uploads(owned)
    }
}

/// A raw probe error cut to its cause, without the store's request and response, for one operator-visible line.
pub fn trim_probe_error(err: &anyhow::Error) -> String {
    if let Some(failed) = crate::error::store_connect_failure(err) {
        return failed.told();
    }
    let raw = format!("{err:#}");
    let flat = raw.replace(['\n', '\r'], " ");
    let lower = flat.to_ascii_lowercase();
    let cut = [
        ", context: {",
        " context: {",
        " parts {",
        ", headers: {",
        " headers: {",
        ", response:",
    ]
    .iter()
    .filter_map(|m| lower.find(m))
    .min();
    let mut out = match cut {
        Some(i) => flat
            .get(..i)
            .unwrap_or(&flat)
            .trim_end_matches([' ', ','])
            .to_string(),
        None => raw.trim().to_string(),
    };
    const MAX: usize = 1200;
    if out.chars().count() > MAX {
        out = out.chars().take(MAX).collect::<String>();
        out.push('…');
    }
    out
}

/// Build a destination for a preflight connectivity probe (`rivet doctor`).
pub fn create_destination_for_probe(config: &DestinationConfig) -> Result<Box<dyn Destination>> {
    use crate::config::DestinationType;
    const PROBE_MAX_RETRIES: usize = 0;
    match config.destination_type {
        DestinationType::S3 => Ok(Box::new(s3::S3Destination::new_with_retries(
            config,
            PROBE_MAX_RETRIES,
        )?)),
        DestinationType::Gcs => Ok(Box::new(gcs::GcsDestination::new_with_retries(
            config,
            PROBE_MAX_RETRIES,
        )?)),
        DestinationType::Azure => Ok(Box::new(azure::AzureDestination::new_with_retries(
            config,
            PROBE_MAX_RETRIES,
        )?)),
        DestinationType::Local => Ok(Box::new(local::LocalDestination::new(config)?)),
        DestinationType::Stdout => create_destination(config),
    }
}

/// A multi-table stream lands each table under its own sub-prefix of the export's destination (`<base>/<table>/`), so every table's prefix is self-describing (its own parts + `manifest.json` + `_SUCCESS`), exactly like N single-table exports.
pub fn dest_for_table(
    base: &crate::config::DestinationConfig,
    table: &str,
) -> crate::config::DestinationConfig {
    let mut d = base.clone();
    match d.destination_type {
        crate::config::DestinationType::Local => {
            let p = d.path.take().unwrap_or_else(|| ".".into());
            d.path = Some(format!("{}/{}", p.trim_end_matches('/'), table));
        }
        crate::config::DestinationType::Stdout => {}
        crate::config::DestinationType::S3
        | crate::config::DestinationType::Gcs
        | crate::config::DestinationType::Azure => {
            let pfx = d.prefix.take().unwrap_or_default();
            let base = pfx.trim_end_matches('/');
            d.prefix = Some(if base.is_empty() {
                format!("{table}/")
            } else {
                format!("{base}/{table}/")
            });
        }
    }
    d
}

#[cfg(test)]
mod tests {
    use crate::destination::trim_probe_error;

    /// A store's answer loses its request and response, and a line of 1200 characters is the longest left whole.
    #[test]
    fn a_probe_error_is_cut_to_its_cause_and_to_1200_characters() {
        let dump = test_anyhow!("denied at write, context: {{ uri: x, headers: {{ a }} }}");
        assert_eq!(trim_probe_error(&dump), "denied at write");
        for (len, said) in [(1200, 1200), (1201, 1201), (5000, 1201)] {
            let out = trim_probe_error(&test_anyhow!("{}", "x".repeat(len)));
            assert_eq!(out.chars().count(), said, "{len}");
            assert_eq!(out.ends_with('…'), len > 1200, "{len}");
        }
    }

    /// One answer for "is there anything at rest here", asserted against the protocol every REAL destination reports.
    #[test]
    fn only_a_streaming_destination_leaves_nothing_at_rest() {
        use crate::destination::WriteCommitProtocol as P;

        assert!(
            P::Atomic.leaves_objects_at_rest(),
            "a local file is at rest"
        );
        assert!(
            P::FinalizeOnClose.leaves_objects_at_rest(),
            "a cloud object is at rest once the handle closes — the prefix can be listed"
        );
        assert!(
            !P::Streaming.leaves_objects_at_rest(),
            "stdout has no prefix to collide on, no manifest to read back, no prior run to warn \
             about — every guard that probes a destination must skip it"
        );

        let tmp = tempfile::tempdir().expect("tempdir");
        let of = |t: crate::config::DestinationType, path: Option<String>| {
            let cfg = crate::config::DestinationConfig {
                destination_type: t,
                path,
                ..Default::default()
            };
            crate::destination::create_destination(&cfg)
                .expect("destination builds")
                .capabilities()
                .commit_protocol
        };
        assert!(
            of(
                crate::config::DestinationType::Local,
                Some(tmp.path().to_string_lossy().into_owned())
            )
            .leaves_objects_at_rest(),
            "the local destination is the one every rerun/manifest guard actually protects"
        );
        assert!(
            !of(crate::config::DestinationType::Stdout, None).leaves_objects_at_rest(),
            "stdout is the one they must all skip"
        );
    }

    use crate::destination::{
        Destination, WriteCommitProtocol, create_destination, local, log_capabilities,
    };

    /// A destination that is not retry-safe warns about partial artifacts only when retries are configured; a retry-safe one never does.
    #[test]
    fn the_partial_artifact_warning_fires_only_for_a_retried_destination_that_is_not_retry_safe() {
        use crate::config::{DestinationConfig, DestinationType};
        use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
        install_warn_capture();
        let tmp = tempfile::tempdir().expect("tempdir");
        let stdout = create_destination(&DestinationConfig {
            destination_type: DestinationType::Stdout,
            ..Default::default()
        })
        .expect("stdout destination");
        let local = create_destination(&DestinationConfig {
            destination_type: DestinationType::Local,
            path: Some(tmp.path().to_string_lossy().into_owned()),
            ..Default::default()
        })
        .expect("local destination");
        log_capabilities(
            "caps-probe-stdout-retried",
            stdout.as_ref(),
            DestinationType::Stdout,
            1,
        );
        log_capabilities(
            "caps-probe-stdout-once",
            stdout.as_ref(),
            DestinationType::Stdout,
            0,
        );
        log_capabilities(
            "caps-probe-local-retried",
            local.as_ref(),
            DestinationType::Local,
            3,
        );
        assert_eq!(
            captured_warnings_mentioning("caps-probe-stdout-retried").len(),
            1
        );
        assert_eq!(
            captured_warnings_mentioning("caps-probe-stdout-once"),
            Vec::<String>::new()
        );
        assert_eq!(
            captured_warnings_mentioning("caps-probe-local-retried"),
            Vec::<String>::new()
        );
    }

    /// The not-retry-safe WARN must not fire for a LOCAL destination.
    #[test]
    fn a_local_destination_is_retry_safe_so_the_partial_artifact_warning_cannot_fire() {
        let cfg = crate::config::DestinationConfig {
            destination_type: crate::config::DestinationType::Local,
            path: Some("/tmp/rivet-caps-probe".to_string()),
            ..Default::default()
        };
        let local = local::LocalDestination::new(&cfg).expect("local destination");
        let caps = local.capabilities();

        assert!(
            caps.retry_safe,
            "temp-then-rename leaves nothing at the final key on failure, so a local \
             destination IS retry-safe — reporting otherwise makes log_capabilities \
             warn about partial artifacts on every ordinary local run"
        );
        assert!(
            !caps.partial_write_risk,
            "…and for the same reason there is no partial-write window"
        );
    }

    #[test]
    fn create_destination_local_succeeds() {
        use crate::config::{DestinationConfig, DestinationType};
        let dir = tempfile::TempDir::new().unwrap();
        let config = DestinationConfig {
            destination_type: DestinationType::Local,
            path: Some(dir.path().to_str().unwrap().to_string()),
            ..Default::default()
        };
        let dest = create_destination(&config).unwrap();
        let caps = dest.capabilities();
        assert_eq!(caps.commit_protocol, WriteCommitProtocol::Atomic);
        assert!(caps.idempotent_overwrite);
    }

    #[test]
    fn create_destination_stdout_succeeds() {
        use crate::config::{DestinationConfig, DestinationType};
        let config = DestinationConfig {
            destination_type: DestinationType::Stdout,
            ..Default::default()
        };
        let dest = create_destination(&config).unwrap();
        let caps = dest.capabilities();
        assert_eq!(caps.commit_protocol, WriteCommitProtocol::Streaming);
    }
}

#[cfg(test)]
mod dest_for_table_tests {
    use crate::config::{DestinationConfig, DestinationType};
    use crate::destination::dest_for_table;

    #[test]
    fn a_stdout_destination_gets_no_per_table_location() {
        let stdout = DestinationConfig {
            destination_type: DestinationType::Stdout,
            ..Default::default()
        };
        let d = dest_for_table(&stdout, "orders");
        assert_eq!((d.path, d.prefix), (None, None));
    }

    #[test]
    fn cloud_table_sub_prefix_carries_its_own_trailing_slash() {
        let gcs = DestinationConfig {
            destination_type: DestinationType::Gcs,
            bucket: Some("b".into()),
            prefix: Some("exports".into()),
            ..Default::default()
        };
        let d = dest_for_table(&gcs, "orders");
        let prefix = d.prefix.unwrap();
        let key = format!("{prefix}{}", "cdc-r-000000.parquet");
        assert_eq!(
            key, "exports/orders/cdc-r-000000.parquet",
            "cloud keys are prefix ++ name — the sub-prefix must end with '/'"
        );

        let gcs2 = DestinationConfig {
            prefix: Some("exports/".into()),
            ..gcs.clone()
        };
        assert_eq!(
            dest_for_table(&gcs2, "orders").prefix.unwrap(),
            "exports/orders/"
        );

        let gcs3 = DestinationConfig {
            prefix: None,
            ..gcs
        };
        assert_eq!(dest_for_table(&gcs3, "orders").prefix.unwrap(), "orders/");
    }

    #[test]
    fn local_table_sub_path_is_a_plain_directory_join() {
        let local = DestinationConfig {
            destination_type: DestinationType::Local,
            path: Some("/data/cdc/".into()),
            ..Default::default()
        };
        assert_eq!(
            dest_for_table(&local, "orders").path.unwrap(),
            "/data/cdc/orders",
            "local paths go through the filesystem join — no trailing slash needed"
        );
    }
}

#[cfg(test)]
mod error_code_tests {
    #[test]
    fn an_unsupported_backend_operation_is_an_internal_invariant() {
        use crate::destination::Destination as _;
        for err in [
            crate::destination::stdout::StdoutDestination
                .list_prefix("")
                .unwrap_err(),
            crate::destination::stdout::StdoutDestination
                .read("k")
                .unwrap_err(),
            crate::destination::stdout::StdoutDestination
                .head("k")
                .unwrap_err(),
            crate::destination::stdout::StdoutDestination
                .remove("k")
                .unwrap_err(),
            crate::destination::stdout::StdoutDestination
                .r#move("a", "b")
                .unwrap_err(),
        ] {
            crate::error::assert_coded(&err, "RIVET_INTERNAL_DEST_INVARIANT", 6);
        }
    }
}

#[cfg(test)]
mod coded_writes_tests {
    use crate::config::DestinationConfig;
    use crate::destination::{code_write_failure, create_destination};

    /// The error `failure` leaves after the write coder.
    fn write(failure: fn() -> anyhow::Error) -> anyhow::Error {
        code_write_failure(failure(), "part-0.parquet")
    }

    #[test]
    fn every_write_of_a_run_goes_through_the_coder() {
        let dir = tempfile::tempdir().unwrap();
        let config = DestinationConfig {
            destination_type: crate::config::DestinationType::Local,
            path: Some(dir.path().to_string_lossy().into_owned()),
            ..Default::default()
        };
        let err = create_destination(&config)
            .unwrap()
            .write(&dir.path().join("absent"), "part-0.parquet")
            .unwrap_err();
        crate::error::assert_coded(&err, "RIVET_DEST_MANIFEST_NOT_WRITTEN", 1);
    }

    #[test]
    fn a_write_the_prefix_refuses_carries_the_destination_code_and_the_os_words() {
        let err = write(|| {
            anyhow::Error::uncoded(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
        });
        crate::error::assert_coded(&err, "RIVET_DEST_MANIFEST_NOT_WRITTEN", 1);
        assert!(format!("{err:#}").contains("part-0.parquet"), "{err:#}");
        assert!(
            err.downcast_ref::<std::io::Error>().is_some(),
            "the io error stays in the chain"
        );
    }

    #[test]
    fn a_key_named_like_a_transient_word_does_not_make_a_permanent_failure_transient() {
        let err = code_write_failure(
            test_anyhow!("refused"),
            "dns_deadlock_timeout/part-0.parquet",
        );
        crate::error::assert_coded(&err, "RIVET_DEST_MANIFEST_NOT_WRITTEN", 1);
    }

    #[test]
    fn a_coded_write_failure_keeps_its_code() {
        let err =
            write(|| crate::error::coded(crate::error::codes::DEST_CREDENTIALS_INVALID, "expired"));
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_DEST_CREDENTIALS_INVALID")
        );
    }
}
