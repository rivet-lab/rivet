use crate::destination::ObjectMeta;
use crate::destination::azure;
use crate::destination::cloud;
use crate::destination::s3;
use crate::error::codes;
use crate::scalar::{to_u64, to_usize};
use anyhow::OrCode as _;
use opendal::Operator;
use opendal::services::Gcs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::config::{DestinationConfig, DestinationCredential, DestinationType};
use crate::destination::cloud::{CloudBackend, CloudDestination};
use crate::destination::transport::{GoogleIdentity, Identity, through_rivet_http, transporter};
use crate::destination::uploads::{Upload, Uploads};
use crate::error::Result;
use crate::gcp_auth;

/// Build the async GCS [`Operator`] for `config`, using the same auth chain (ADC refreshing loader / credentials_file / anonymous emulator) as the streaming export destination.
pub(crate) fn operator_for(config: &DestinationConfig) -> Result<Operator> {
    match config.destination_type {
        crate::config::DestinationType::S3 => s3::S3Backend::build_operator(config),
        crate::config::DestinationType::Azure => azure::AzureBackend::build_operator(config),
        crate::config::DestinationType::Local => {
            Operator::new(opendal::services::Fs::default().root(LOCAL_ROOT))
                .or_code(&codes::DEST_REQUEST_FAILED)
        }
        crate::config::DestinationType::Gcs | crate::config::DestinationType::Stdout => {
            GcsBackend::build_operator(config)
        }
    }
}

/// Whether the MD5 a listing of `config`'s store reports is the object's own.
pub(crate) fn lists_md5(config: &DestinationConfig) -> bool {
    match config.destination_type {
        DestinationType::S3 => s3::S3Backend::LIST_MD5_IS_TRUSTWORTHY,
        DestinationType::Azure => azure::AzureBackend::LIST_MD5_IS_TRUSTWORTHY,
        DestinationType::Gcs => GcsBackend::LIST_MD5_IS_TRUSTWORTHY,
        DestinationType::Local | DestinationType::Stdout => false,
    }
}

/// The directory the keys of a local destination are relative to.
const LOCAL_ROOT: &str = "/";

/// Scope a bucket-relative path to a DIRECTORY boundary for prefix listing and recursive delete.
fn dir_boundary(path: &str) -> String {
    if path.is_empty() || path.ends_with('/') {
        path.to_string()
    } else {
        format!("{path}/")
    }
}

/// Append one streamed chunk; `Some(len)` once the body has grown past `cap` (stop reading).
fn push_within(buf: &mut Vec<u8>, chunk: &[u8], cap: u64) -> Option<u64> {
    buf.extend_from_slice(chunk);
    Some(to_u64(buf.len())).filter(|len| *len > cap)
}

/// A blocking GCS handle for the delivery layer's one-off object ops.
pub struct GcsStore {
    _runtime: Arc<tokio::runtime::Runtime>,
    op: opendal::blocking::Operator,
    /// The same operator unwrapped, for reads issued concurrently.
    async_op: Operator,
    /// The directory its keys are relative to, when the store is one.
    local: Option<PathBuf>,
    /// Whether the MD5 a listing reports is the object's own.
    lists_md5: bool,
}

/// Retries the object-store retry layer gives one load-store request.
pub(crate) const LOAD_STORE_RETRIES: usize = 3;

/// Storage requests a load may have in flight at once, over every store of the process.
pub(crate) const LOAD_REQUESTS_IN_FLIGHT: usize = 16;

/// The one budget of storage requests in flight for a load, shared by every store.
fn load_budget() -> opendal::layers::ConcurrentLimitLayer {
    static BUDGET: std::sync::OnceLock<opendal::layers::ConcurrentLimitLayer> =
        std::sync::OnceLock::new();
    BUDGET
        .get_or_init(|| {
            opendal::layers::ConcurrentLimitLayer::new(LOAD_REQUESTS_IN_FLIGHT)
                .with_http_concurrent_limit(LOAD_REQUESTS_IN_FLIGHT)
        })
        .clone()
}

/// One object as a read found it: its length, and the tag its store changes when the object is written again.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Seen {
    size: u64,
    tag: Option<String>,
}

impl Seen {
    /// The object's length in bytes.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Whether the store can tell this object from one written over it.
    pub fn is_tagged(&self) -> bool {
        self.tag.is_some()
    }

    /// What `meta` says of an object.
    fn of(meta: &opendal::Metadata) -> Self {
        Self {
            size: meta.content_length(),
            tag: meta.etag().filter(|t| !t.is_empty()).map(str::to_string),
        }
    }
}

/// Bytes of a streamed object read before the rest of it is asked for.
const STREAM_HEAD: usize = 4 << 20;

impl GcsStore {
    /// Build a blocking GCS store for `config`'s bucket.
    pub fn new(config: &DestinationConfig) -> Result<Self> {
        let local = match config.destination_type {
            DestinationType::Local => Some(PathBuf::from(LOCAL_ROOT)),
            DestinationType::S3
            | DestinationType::Gcs
            | DestinationType::Azure
            | DestinationType::Stdout => None,
        };
        let op = operator_for(config)?.layer(load_budget());
        Self::wrap(op, local, lists_md5(config))
    }

    fn wrap(async_op: Operator, local: Option<PathBuf>, lists_md5: bool) -> Result<Self> {
        let runtime = cloud::io_runtime()?;
        let _guard = runtime.enter();
        let async_op = async_op.layer(crate::destination::cloud::retry_layer(
            LOAD_STORE_RETRIES,
            &crate::error::retry::spent,
        ));
        let op = opendal::blocking::Operator::new(async_op.clone())
            .or_code(&codes::DEST_REQUEST_FAILED)?;
        Ok(Self {
            _runtime: runtime,
            op,
            async_op,
            local,
            lists_md5,
        })
    }

    /// Bucket-root-relative keys of every FILE recursively under `path`.
    pub fn list_files(&self, path: &str) -> Result<Vec<String>> {
        Ok(self
            .list_objects(path)?
            .into_iter()
            .map(|o| o.key)
            .collect())
    }

    /// Every FILE recursively under `path`, keyed from the bucket root, with its size and, where the listing gives the object's own, its MD5.
    pub fn list_objects(&self, path: &str) -> Result<Vec<ObjectMeta>> {
        let dir = dir_boundary(path);
        let listed = self
            .op
            .list_options(
                &dir,
                opendal::options::ListOptions {
                    recursive: true,
                    ..Default::default()
                },
            )
            .or_code(&codes::DEST_REQUEST_FAILED)?;
        Ok(listed
            .into_iter()
            .filter(|e| e.metadata().mode() == opendal::EntryMode::FILE)
            .map(|e| ObjectMeta {
                key: e.path().to_string(),
                size_bytes: e.metadata().content_length(),
                content_md5: e
                    .metadata()
                    .content_md5()
                    .filter(|_| self.lists_md5)
                    .map(str::to_string),
                changed_at: e.metadata().last_modified().map(Into::into),
            })
            .collect())
    }

    /// Byte size of the single object at the bucket-relative `path`.
    pub fn stat_size(&self, path: &str) -> Result<u64> {
        Ok(self
            .op
            .stat(path)
            .or_code(&codes::DEST_REQUEST_FAILED)?
            .content_length())
    }

    /// Raw bytes of the object at the bucket-relative `path`.
    pub fn read(&self, path: &str) -> Result<Vec<u8>> {
        Ok(self
            .op
            .read(path)
            .or_code(&codes::DEST_REQUEST_FAILED)?
            .to_vec())
    }

    /// The last `len` bytes of the object at the bucket-relative `path`, all of a shorter one, and the object they are of; one request where the store serves a range counted from the end.
    pub fn read_tail(&self, path: &str, len: u64) -> Result<(Vec<u8>, Seen)> {
        let op = &self.async_op;
        let from_the_end = op.info().capability().read_with_suffix();
        self._runtime
            .block_on(async {
                let reader = op.reader(path).await?;
                let (range, stated) = if from_the_end {
                    (opendal::BytesRange::suffix(len), Seen::default())
                } else {
                    let size = op.stat(path).await?.content_length();
                    (
                        (size - size.min(len)..size).into(),
                        Seen { size, tag: None },
                    )
                };
                match reader.read(range).await {
                    Ok(tail) => Ok((tail.to_vec(), reader.metadata().map_or(stated, Seen::of))),
                    Err(e) if e.kind() == opendal::ErrorKind::RangeNotSatisfied => {
                        Ok((Vec::new(), Seen::default()))
                    }
                    Err(e) => Err(e),
                }
            })
            .or_code(&codes::DEST_REQUEST_FAILED)
    }

    /// The object at the bucket-relative `path` as a stream with its size, or `None` when it is no longer the one `seen`.
    pub fn stream(
        &self,
        path: &str,
        seen: &Seen,
    ) -> Result<Option<(impl std::io::Read + Send + use<>, u64)>> {
        let options = opendal::options::ReaderOptions {
            if_match: seen.tag.clone(),
            ..Default::default()
        };
        let head = seen.size.min(to_u64(STREAM_HEAD));
        let opened = self._runtime.block_on(async {
            let reader = self.async_op.reader_options(path, options.clone()).await?;
            let first = reader.read(0..head).await?;
            Ok((first, reader.metadata().map(Seen::of)))
        });
        let first = match opened {
            Ok((first, now)) if seen.tag.is_none() || now.as_ref() == Some(seen) => first,
            Ok(_) => return Ok(None),
            Err(e) if opendal::Error::kind(&e) == opendal::ErrorKind::ConditionNotMatch => {
                return Ok(None);
            }
            Err(e) => return Err(e).or_code(&codes::DEST_REQUEST_FAILED),
        };
        let rest = self
            .op
            .reader_options(path, options)
            .and_then(|reader| reader.into_std_read(head..seen.size))
            .or_code(&codes::DEST_REQUEST_FAILED)?;
        Ok(Some((std::io::Read::chain(first, rest), seen.size)))
    }

    /// `parse(path, body)` over each object in `paths`, in order, 16 in flight.
    pub fn read_each_within<T>(
        &self,
        paths: &[String],
        cap: u64,
        parse: impl Fn(&str, std::result::Result<Vec<u8>, u64>) -> Result<T>,
    ) -> Result<Vec<T>> {
        use futures_util::{StreamExt, TryStreamExt};
        let (op, parse) = (&self.async_op, &parse);
        self._runtime.block_on(
            futures_util::stream::iter(paths)
                .map(|p| async move {
                    let Some(meta) = unless_gone(op.stat(p).await)? else {
                        return Ok(None);
                    };
                    let size = meta.content_length();
                    if size > cap {
                        return parse(p, Err(size)).map(Some);
                    }
                    let Some(reader) = unless_gone(op.reader(p).await)? else {
                        return Ok(None);
                    };
                    let mut chunks = reader
                        .into_bytes_stream(..)
                        .await
                        .or_code(&codes::DEST_REQUEST_FAILED)?;
                    let mut buf = Vec::with_capacity(to_usize(size));
                    while let Some(chunk) = chunks
                        .try_next()
                        .await
                        .or_code(&codes::DEST_REQUEST_FAILED)?
                    {
                        if let Some(over) = push_within(&mut buf, &chunk, cap) {
                            return parse(p, Err(over)).map(Some);
                        }
                    }
                    parse(p, Ok(buf)).map(Some)
                })
                .buffered(16)
                .try_filter_map(|x| async move { Ok(x) })
                .try_collect(),
        )
    }

    /// `len` bytes of the object at the bucket-relative `path`, from offset `start`.
    pub fn read_range(&self, path: &str, start: u64, len: u64) -> Result<Vec<u8>> {
        let opts = opendal::options::ReadOptions {
            range: (start..start + len).into(),
            ..Default::default()
        };
        Ok(self
            .op
            .read_options(path, opts)
            .or_code(&codes::DEST_REQUEST_FAILED)?
            .to_vec())
    }

    /// Delete the single object at the bucket-relative `path`.
    pub fn remove(&self, path: &str) -> Result<()> {
        self.op.delete(path).or_code(&codes::DEST_REQUEST_FAILED)?;
        Ok(())
    }

    /// A store backed by a local filesystem root.
    #[cfg(any(test, feature = "testkit"))]
    pub fn open_fs(root: &str) -> Result<Self> {
        Self::wrap(
            Operator::new(opendal::services::Fs::default().root(root))
                .or_code(&codes::DEST_REQUEST_FAILED)?,
            Some(PathBuf::from(root)),
            false,
        )
    }

    /// The runtime this store drives its operator on.
    #[cfg(test)]
    pub(crate) fn runtime(&self) -> &Arc<tokio::runtime::Runtime> {
        &self._runtime
    }

    /// The file the object at `path` is, for a local store.
    pub(crate) fn local_path(&self, path: &str) -> Option<PathBuf> {
        self.local.as_ref().map(|root| root.join(path))
    }

    /// A stream into the remote object at `path`, sent in parts of `part` bytes.
    pub(crate) fn remote_writer(&self, path: &str, part: usize) -> Result<Upload> {
        let options = opendal::options::WriteOptions {
            chunk: Some(part),
            ..Default::default()
        };
        let writer = self
            .op
            .writer_options(path, options)
            .or_code(&codes::DEST_REQUEST_FAILED)?;
        Ok(Upload::new(writer))
    }

    /// Write `bytes` to `path` unless an object is there; whether they are what stands there now.
    pub fn put_new(&self, path: &str, bytes: &[u8]) -> Result<bool> {
        let taken = match &self.local {
            Some(root) => match local_put(&root.join(path), bytes, crate::durable::publish_new) {
                Ok(()) => false,
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => true,
                Err(e) => return Err(e).or_code(&codes::DEST_REQUEST_FAILED),
            },
            None => {
                let options = opendal::options::WriteOptions {
                    if_not_exists: true,
                    ..Default::default()
                };
                match self.op.write_options(path, bytes.to_vec(), options) {
                    Ok(_) => false,
                    Err(e) if e.kind() == opendal::ErrorKind::ConditionNotMatch => true,
                    Err(e) => return Err(e).or_code(&codes::DEST_REQUEST_FAILED),
                }
            }
        };
        Ok(!taken || self.read(path)? == bytes)
    }

    /// Write `bytes` to the bucket-relative `path`, whole or not at all; on a disk when this returns, for a local store.
    pub fn put(&self, path: &str, bytes: &[u8]) -> Result<()> {
        if let Some(root) = &self.local {
            return local_put(&root.join(path), bytes, crate::durable::publish)
                .or_code(&codes::DEST_REQUEST_FAILED);
        }
        self.op
            .write(path, bytes.to_vec())
            .or_code(&codes::DEST_REQUEST_FAILED)?;
        Ok(())
    }
}

/// Write `bytes` beside `target` and give them to `publish`, which puts them in its place.
fn local_put(
    target: &Path,
    bytes: &[u8],
    publish: impl FnOnce(&std::fs::File, &Path, &Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    let dir = target.parent().unwrap_or(Path::new(LOCAL_ROOT));
    crate::durable::create_dir_all(dir)?;
    let tmp = dir.join(format!(".rivet-{}", uuid::Uuid::new_v4()));
    let mut staged = std::fs::File::create_new(&tmp)?;
    let put =
        std::io::Write::write_all(&mut staged, bytes).and_then(|()| publish(&staged, &tmp, target));
    match std::fs::remove_file(&tmp) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => put.and(Err(e)),
        _ => put,
    }
}

/// GCS object-store destination.
pub(crate) type GcsDestination = CloudDestination<GcsBackend>;

/// Where Google serves every bucket.
const PUBLIC_ENDPOINT: &str = "https://storage.googleapis.com";

/// Zero-sized backend marker carrying GCS's operator construction.
pub(crate) struct GcsBackend;

impl CloudBackend for GcsBackend {
    const SCHEME: &'static str = "gs";

    fn build_operator(config: &DestinationConfig) -> Result<Operator> {
        let bucket = config.required_bucket("destination")?;

        let mut builder = Gcs::default().bucket(bucket);

        if let Some(endpoint) = &config.endpoint {
            builder = builder.endpoint(endpoint);
        }

        let mut identity = None;
        let credential = DestinationCredential::choose(config, "destination")?;
        if credential == DestinationCredential::Anonymous {
            builder = builder
                .skip_signature()
                .disable_vm_metadata()
                .disable_config_load();
            log::info!(target: "rivet::destination::gcs", "GCS: allow_anonymous (emulator mode; no OAuth / service account)");
        } else if let DestinationCredential::GcsKeyFile(cred_file) = &credential {
            if seeded!("named-credential-falls-back", false, true) {
                identity = Some(key_identity(cred_file)?);
                builder = builder.skip_signature();
            } else {
                builder = builder.credential_path(cred_file);
            }
            log::info!(target: "rivet::destination::gcs", "GCS: using credentials_file from config: {}", cred_file);
        } else if let Some(loader) = gcp_auth::try_authorized_user_loader()? {
            log::info!(target: "rivet::destination::gcs",
                "GCS: using ADC {} credentials as {} (access token auto-refreshes before expiry)",
                loader.credential_kind(),
                loader.principal()
            );
            builder = builder.skip_signature();
            identity = Some(GoogleIdentity::Adc(Box::new(loader)));
        } else {
            log::info!(target: "rivet::destination::gcs",
                "GCS: using Google default credential chain \
                 (service account JSON via GOOGLE_APPLICATION_CREDENTIALS, then VM metadata)"
            );
        }

        through_rivet_http(
            Operator::new(builder).or_code(&codes::DEST_REQUEST_FAILED)?,
            config,
            identity,
        )
    }

    fn uploads(config: &DestinationConfig) -> Result<Option<Uploads>> {
        uploads_of(config).map(Some)
    }
}

/// The identity the key file at `path` names.
fn key_identity(path: &str) -> Result<GoogleIdentity> {
    let key = crate::config::credential_file::google_key("destination.credentials_file", path)?;
    GoogleIdentity::key(&key)
}

/// The bucket of `config` over the XML API, signed by the identity its operator signs with.
fn uploads_of(config: &DestinationConfig) -> Result<Uploads> {
    let identity = match DestinationCredential::choose(config, "destination")? {
        DestinationCredential::Anonymous => None,
        DestinationCredential::GcsKeyFile(path) => Some(key_identity(&path)?),
        DestinationCredential::Ambient
        | DestinationCredential::S3Profile(_)
        | DestinationCredential::S3Env { .. }
        | DestinationCredential::AzureKey { .. }
        | DestinationCredential::AzureSas { .. } => {
            Some(match gcp_auth::try_authorized_user_loader()? {
                Some(loader) => GoogleIdentity::Adc(Box::new(loader)),
                None => GoogleIdentity::ambient()?,
            })
        }
    };
    let endpoint = config.endpoint.as_deref().unwrap_or(PUBLIC_ENDPOINT);
    Ok(Uploads::new(
        format!(
            "{}/{}",
            endpoint.trim_end_matches('/'),
            config.required_bucket("destination")?
        ),
        transporter(config, identity.map(Identity::Google))?,
        "storage.multipartUploads.list and storage.multipartUploads.abort",
    ))
}

/// `None` for an object deleted since it was listed; any other error stands.
fn unless_gone<T>(r: opendal::Result<T>) -> Result<Option<T>> {
    match r {
        Err(e) if e.kind() == opendal::ErrorKind::NotFound => Ok(None),
        other => Ok(Some(other.or_code(&codes::DEST_REQUEST_FAILED)?)),
    }
}

#[cfg(test)]
mod tests {
    use crate::config::{DestinationConfig, DestinationType};
    use crate::destination::cloud::CloudBackend;
    use crate::destination::gcs::local_put;
    use crate::destination::gcs::{
        GcsBackend, GcsStore, STREAM_HEAD, dir_boundary, operator_for, push_within,
    };
    use crate::scalar::to_u64;
    use std::sync::Arc;

    /// The load store opens the destination's own backend, not GCS for every export.
    #[test]
    fn the_load_store_opens_each_destinations_own_backend() {
        let dest = |t: DestinationType, extra: DestinationConfig| DestinationConfig {
            destination_type: t,
            bucket: Some("b".into()),
            ..extra
        };
        crate::host_env::set("RIVET_OP_TEST_KEY", "a2V5");
        let s3 = dest(
            DestinationType::S3,
            DestinationConfig {
                endpoint: Some("http://127.0.0.1:1".into()),
                region: Some("us-east-1".into()),
                ..Default::default()
            },
        );
        let az = dest(
            DestinationType::Azure,
            DestinationConfig {
                account_name: Some("a".into()),
                account_key_env: Some("RIVET_OP_TEST_KEY".into()),
                ..Default::default()
            },
        );
        let gcs = dest(
            DestinationType::Gcs,
            DestinationConfig {
                endpoint: Some("http://127.0.0.1:1".into()),
                allow_anonymous: true,
                ..Default::default()
            },
        );
        let scheme = |c: &DestinationConfig| operator_for(c).unwrap().info().scheme().to_string();
        assert_eq!(scheme(&s3), "s3");
        assert_eq!(scheme(&az), "azblob");
        assert_eq!(scheme(&gcs), "gcs");
    }

    /// A named `credentials_file` that is not a usable key is refused by code before any credential is built.
    #[test]
    fn a_named_credentials_file_that_is_no_key_is_refused_before_any_identity_is_built() {
        let dir = tempfile::tempdir().unwrap();
        let empty = dir.path().join("empty.json");
        std::fs::write(&empty, b"").unwrap();
        let broken = dir.path().join("broken.json");
        std::fs::write(&broken, b"{\"type\": \"service_acc").unwrap();
        let user = dir.path().join("user.json");
        std::fs::write(
            &user,
            br#"{"type":"authorized_user","client_id":"i","client_secret":"s","refresh_token":"r"}"#,
        )
        .unwrap();
        let other = dir.path().join("other.json");
        std::fs::write(&other, b"{}").unwrap();
        for (label, path) in [
            ("a directory", dir.path().to_path_buf()),
            ("an empty file", empty),
            ("malformed JSON", broken),
            ("an authorized_user file", user),
            ("a JSON object that is no key", other),
        ] {
            let cfg = crate::config::DestinationConfig {
                destination_type: crate::config::DestinationType::Gcs,
                bucket: Some("b".into()),
                credentials_file: Some(path.display().to_string()),
                ..Default::default()
            };
            let err = GcsBackend::build_operator(&cfg).expect_err(label);
            crate::error::assert_coded(&err, "RIVET_DEST_CREDENTIALS_INVALID", 1);
            let shown = format!("{err:#}");
            assert!(
                shown.contains("credentials_file") && shown.contains(&path.display().to_string()),
                "{label}: the refusal names the field and the path: {shown}"
            );
        }
    }

    /// On a disk an object is put whole, a new one never over another, and nothing is left beside it.
    #[test]
    fn a_local_object_is_put_whole_and_a_new_one_never_over_another() {
        let dir = tempfile::tempdir().unwrap();
        let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
        let held = || std::fs::read(dir.path().join("t/a")).unwrap();
        assert!(store.put_new("t/a", b"one").unwrap());
        assert!(
            !store.put_new("t/a", b"two").unwrap(),
            "it holds other bytes"
        );
        assert_eq!(held(), b"one");
        assert!(
            store.put_new("t/a", b"one").unwrap(),
            "it holds these bytes"
        );
        store.put("t/a", b"three").unwrap();
        assert_eq!(held(), b"three");
        let names = std::fs::read_dir(dir.path().join("t")).unwrap();
        assert_eq!(names.count(), 1, "no temporary file stays");
        std::fs::write(dir.path().join("file"), b"").unwrap();
        let refused = store.put_new("file/a", b"x").unwrap_err();
        crate::error::assert_coded(&refused, "RIVET_DEST_REQUEST_FAILED", 1);
        assert!(store.put("file/a", b"x").is_err());
    }

    /// A publish that leaves the temporary file has it removed, and one that lost the directory reports its own failure.
    #[test]
    fn a_failed_publish_leaves_nothing_and_says_why() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("a");
        let failed = local_put(&target, b"x", |_, _, _| Err(std::io::Error::other("full")));
        assert_eq!(failed.unwrap_err().to_string(), "full");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        local_put(&target, b"x", |_, tmp, to| std::fs::rename(tmp, to)).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"x");
        let kept = local_put(&target, b"x", |_, tmp, _| {
            std::fs::remove_file(tmp)?;
            std::fs::create_dir(tmp)
        });
        assert!(
            kept.is_err(),
            "a temporary object that cannot be removed is reported"
        );
    }

    /// A bucket is asked to refuse an object that is there; its refusal is an answer, and any other failure an error.
    #[test]
    fn a_new_object_in_a_bucket_is_put_on_the_condition_that_none_is_there() {
        use crate::test_stub::http::Stand;
        let answer = |status: u16, held: &'static str| {
            let stand = Stand::start(move |request, _| match request.method.as_str() {
                "GET" if request.query.contains("alt=media") => (200, held.to_string()),
                "GET" => (200, format!(r#"{{"size":"{}"}}"#, held.len())),
                _ => (status, r#"{"size":"4"}"#.to_string()),
            });
            let store = GcsStore::new(&DestinationConfig {
                destination_type: crate::config::DestinationType::Gcs,
                bucket: Some("b".into()),
                allow_anonymous: true,
                endpoint: Some(stand.endpoint().to_string()),
                ..Default::default()
            })
            .unwrap();
            let put = store.put_new("t/a", b"mine");
            let sent = stand.seen().remove(0);
            assert!(sent.query.contains("ifGenerationMatch=0"), "{sent:?}");
            put
        };
        assert!(answer(200, "").unwrap());
        assert!(!answer(412, "other").unwrap());
        assert!(
            answer(412, "mine").unwrap(),
            "a repeated request finds its own bytes"
        );
        assert!(answer(403, "mine").is_err());
    }

    #[test]
    fn read_each_within_keeps_order_and_never_reads_an_object_over_the_cap() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("small"), b"abc").unwrap();
        std::fs::write(dir.path().join("big"), vec![b'x'; 100]).unwrap();
        let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
        let paths = ["big".to_string(), "small".to_string()];
        let got = store
            .read_each_within(&paths, 10, |p, body| {
                Ok((p.to_string(), body.map(|b| b.len())))
            })
            .unwrap();
        assert_eq!(got, vec![("big".into(), Err(100)), ("small".into(), Ok(3))]);
        let none = store
            .read_each_within(&[], 10, |_, b| Ok(b.is_ok()))
            .unwrap();
        assert!(none.is_empty());
    }

    /// A streamed object arrives at most 4 MB at a time, so its reader never holds it whole.
    #[test]
    fn a_streamed_object_never_arrives_more_than_four_megabytes_at_a_time() {
        use std::io::Read as _;
        const MB: usize = 1024 * 1024;
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("part"), vec![b'x'; 9 * MB]).unwrap();
        let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
        let (tail, seen) = store.read_tail("part", 8).unwrap();
        assert_eq!(tail, [b'x'; 8]);
        let (mut body, size) = store.stream("part", &seen).unwrap().unwrap();
        assert_eq!(size, 9 * 1024 * 1024);
        let mut whole = vec![0_u8; 9 * MB];
        let reads = std::iter::from_fn(|| Some(body.read(&mut whole).unwrap()).filter(|n| *n > 0));
        let reads: Vec<usize> = reads.collect();
        assert!(reads.iter().all(|n| *n <= 4 * MB), "{reads:?}");
        assert_eq!(reads.iter().sum::<usize>(), 9 * MB);
    }

    /// A store over a stand-in bucket.
    fn store_of(stand: &crate::test_stub::http::Stand) -> GcsStore {
        GcsStore::new(&DestinationConfig {
            destination_type: DestinationType::Gcs,
            bucket: Some("b".into()),
            allow_anonymous: true,
            endpoint: Some(stand.endpoint().to_string()),
            ..Default::default()
        })
        .unwrap()
    }

    /// The end of an object takes one request and says the whole object's size and tag; its stream then takes one request, and one more for what is past the first four megabytes.
    #[test]
    fn an_object_is_checked_and_streamed_without_asking_for_its_size() {
        use crate::test_stub::http::Stand;
        use std::io::Read as _;
        let bytes: Vec<u8> = (0..3 * STREAM_HEAD)
            .map(|i| u8::try_from(i % 251).unwrap())
            .collect();
        for (size, requests) in [(3, 1), (STREAM_HEAD, 1), (3 * STREAM_HEAD, 2)] {
            let held = bytes[..size].to_vec();
            let stand = Stand::bucket(true, move |_| ("one", held.clone()));
            let store = store_of(&stand);
            let (tail, seen) = store.read_tail("p", 4).unwrap();
            assert_eq!(tail, bytes[size - size.min(4)..size], "{size}");
            assert_eq!((seen.size(), seen.is_tagged()), (to_u64(size), true));
            assert_eq!(stand.seen().len(), 1, "{:#?}", stand.seen());
            let (mut body, told) = store.stream("p", &seen).unwrap().unwrap();
            let mut whole = Vec::new();
            body.read_to_end(&mut whole).unwrap();
            assert!(whole == bytes[..size] && told == to_u64(size), "{size}");
            assert_eq!(stand.seen().len(), 1 + requests, "{:#?}", stand.seen());
        }
    }

    /// An object written again since it was seen is not streamed, whether the store holds to the condition or ignores it; one from a store without tags is.
    #[test]
    fn an_object_written_again_is_not_the_one_that_was_seen() {
        use crate::test_stub::http::Stand;
        for (holds, tags, opens) in [
            (true, ["one", "two"], false),
            (false, ["one", "two"], false),
            (false, ["one", ""], false),
            (true, ["", ""], true),
        ] {
            let stand = Stand::bucket(holds, move |nth| (tags[nth.min(1)], b"bytes".to_vec()));
            let store = store_of(&stand);
            let (_, seen) = store.read_tail("p", 4).unwrap();
            assert_eq!(seen.is_tagged(), !tags[0].is_empty());
            let opened = store.stream("p", &seen).unwrap();
            assert_eq!(opened.is_some(), opens, "{holds} {tags:?}");
        }
    }

    /// An object written again after its first bytes were streamed ends in an error, never in bytes of both.
    #[test]
    fn an_object_written_again_while_it_is_streamed_is_an_error() {
        let stand = crate::test_stub::http::Stand::bucket(true, |nth| match nth {
            0 | 1 => ("one", vec![1; STREAM_HEAD + 9]),
            _ => ("two", vec![2; STREAM_HEAD + 9]),
        });
        let store = store_of(&stand);
        let (_, seen) = store.read_tail("p", 4).unwrap();
        let (mut body, _) = store.stream("p", &seen).unwrap().unwrap();
        let mut got = Vec::new();
        assert!(std::io::Read::read_to_end(&mut body, &mut got).is_err());
        assert!(got.iter().all(|b| *b == 1), "{}", got.len());
    }

    /// An object of no bytes has an empty end, and one that is not there is an error.
    #[test]
    fn the_end_of_an_empty_object_is_empty_and_of_a_missing_one_an_error() {
        let stand = crate::test_stub::http::Stand::bucket(true, |_| ("one", Vec::new()));
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("p"), b"").unwrap();
        let disk = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
        for store in [&store_of(&stand), &disk] {
            let (tail, seen) = store.read_tail("p", 4).unwrap();
            assert_eq!((tail.len(), seen.size()), (0, 0));
        }
        let none = crate::test_stub::http::Stand::start(|_, _| (404, String::new()));
        for store in [&store_of(&none), &disk] {
            let gone = store.read_tail("gone", 4).unwrap_err();
            crate::error::assert_coded(&gone, "RIVET_DEST_REQUEST_FAILED", 1);
        }
    }

    #[test]
    fn an_object_exactly_at_the_cap_is_read_whole() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("edge"), vec![b'x'; 10]).unwrap();
        let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
        let got = store
            .read_each_within(&["edge".to_string()], 10, |_, body| {
                Ok(body.map(|b| b.len()))
            })
            .unwrap();
        assert_eq!(got, vec![Ok(10)]);
    }

    /// Only NotFound means "deleted since it was listed"; any other stat or open error fails the read.
    #[cfg(unix)]
    #[test]
    fn an_unreadable_object_is_an_error_not_a_skip() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let sealed = dir.path().join("sealed");
        std::fs::create_dir(&sealed).unwrap();
        std::fs::write(sealed.join("m"), b"abc").unwrap();
        std::fs::write(dir.path().join("locked"), b"abc").unwrap();
        let set = |p: &std::path::Path, mode| {
            std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode)).unwrap()
        };
        set(&sealed, 0o000);
        set(&dir.path().join("locked"), 0o000);
        let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
        let read = |p: &str| store.read_each_within(&[p.to_string()], 10, |_, b| Ok(b.is_ok()));
        let (stat_denied, open_denied) = (read("sealed/m"), read("locked"));
        set(&sealed, 0o755);
        set(&dir.path().join("locked"), 0o644);
        assert!(
            stat_denied.is_err(),
            "a stat that fails for another reason: {stat_denied:?}"
        );
        assert!(
            open_denied.is_err(),
            "an open that fails for another reason: {open_denied:?}"
        );
    }

    /// A key listed and then deleted (a retired running marker) is skipped, not fatal.
    #[test]
    fn read_each_within_skips_a_path_deleted_after_it_was_listed() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("kept"), b"abc").unwrap();
        let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
        let paths = ["gone".to_string(), "kept".to_string()];
        let got = store
            .read_each_within(&paths, 10, |p, body| Ok((p.to_string(), body.is_ok())))
            .unwrap();
        assert_eq!(got, vec![("kept".into(), true)]);
    }

    /// The streamed read's own cap — the guard for an object that grew between the stat and the read (the stat branch is covered above).
    #[test]
    fn a_body_that_grows_past_the_cap_while_streaming_is_refused() {
        let mut buf = Vec::new();
        assert_eq!(push_within(&mut buf, b"abc", 5), None);
        assert_eq!(
            push_within(&mut buf, b"de", 5),
            None,
            "exactly the cap still fits"
        );
        assert_eq!(
            push_within(&mut buf, b"f", 5),
            Some(6),
            "one byte over is refused"
        );
    }

    #[test]
    fn every_store_drives_its_operator_on_the_one_process_runtime() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_str().unwrap();
        let a = GcsStore::open_fs(root).unwrap();
        let b = GcsStore::open_fs(root).unwrap();
        assert!(
            Arc::ptr_eq(a.runtime(), b.runtime()),
            "a runtime per store drops pooled HTTP connections another worker still uses"
        );
        drop(a);
        b.list_files("")
            .expect("a dropped sibling store must not take the runtime with it");
    }

    /// Write `bytes` to `root/rel`, creating parent dirs — a stand-in for objects landing under a bucket prefix.
    fn write_at(root: &std::path::Path, rel: &str, bytes: &[u8]) {
        let p = root.join(rel);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, bytes).unwrap();
    }

    #[test]
    fn list_files_is_recursive_file_only_and_bucket_relative() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write_at(root, "base/a.parquet", b"a");
        write_at(root, "base/b.parquet", b"b");
        write_at(root, "base/sub/c.parquet", b"c");
        write_at(root, "base/manifest.json", b"{}");
        write_at(root, "other/d.parquet", b"d");

        let store = GcsStore::open_fs(root.to_str().unwrap()).unwrap();
        let mut got = store.list_files("base").unwrap();
        got.sort();
        assert_eq!(
            got,
            vec![
                "base/a.parquet".to_string(),
                "base/b.parquet".to_string(),
                "base/manifest.json".to_string(),
                "base/sub/c.parquet".to_string(),
            ],
            "every file under the prefix, recursively, keyed bucket-relative — dirs excluded, siblings excluded"
        );

        let mut with_slash = store.list_files("base/").unwrap();
        with_slash.sort();
        assert_eq!(
            with_slash, got,
            "a trailing-slash prefix lists the same files"
        );
    }

    #[test]
    fn dir_boundary_never_lets_a_prefix_reach_a_sibling_that_extends_its_name() {
        assert_eq!(dir_boundary("exports/orders"), "exports/orders/");
        assert_eq!(dir_boundary("exports/orders/"), "exports/orders/");
        assert_eq!(dir_boundary(""), "", "the bucket root stays the root");
        assert!(
            !"exports/orders_archive/a.parquet".starts_with(&dir_boundary("exports/orders")),
            "a string-prefix store must not list the sibling"
        );
    }

    #[test]
    fn read_returns_the_object_bytes() {
        let dir = tempfile::tempdir().unwrap();
        write_at(dir.path(), "p/hello.bin", b"payload");
        let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
        assert_eq!(store.read("p/hello.bin").unwrap(), b"payload");
    }

    #[test]
    fn read_range_returns_the_requested_slice() {
        let dir = tempfile::tempdir().unwrap();
        write_at(dir.path(), "exports/a.bin", b"0123456789");
        let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
        assert_eq!(store.read_range("exports/a.bin", 3, 4).unwrap(), b"3456");
        assert_eq!(store.read_range("exports/a.bin", 8, 2).unwrap(), b"89");
    }

    #[test]
    fn remove_deletes_one_object_and_missing_is_a_no_op() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write_at(root, "p/a.parquet", b"a");
        write_at(root, "p/b.parquet", b"b");
        let store = GcsStore::open_fs(root.to_str().unwrap()).unwrap();

        store.remove("p/a.parquet").unwrap();
        assert_eq!(
            store.list_files("p").unwrap(),
            vec!["p/b.parquet".to_string()],
            "only the named object is gone; its sibling survives"
        );
        store.remove("p/a.parquet").unwrap();
    }

    #[test]
    fn stat_size_reports_the_object_length() {
        let dir = tempfile::tempdir().unwrap();
        write_at(dir.path(), "p/a.parquet", b"abcd");
        let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
        assert_eq!(store.stat_size("p/a.parquet").unwrap(), 4);
    }

    #[test]
    fn list_files_on_a_missing_prefix_is_empty_not_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let store = GcsStore::open_fs(dir.path().to_str().unwrap()).unwrap();
        assert!(
            store
                .list_files("no/such/prefix")
                .expect("listing a missing prefix must succeed")
                .is_empty()
        );
    }
}

#[cfg(test)]
mod token_endpoint_tests {
    use crate::destination::gcs;
    use crate::destination::transport::{GoogleIdentity, through_rivet_http};
    use crate::gcp_auth::AdcCredentials;
    use crate::test_stub::http::{
        SECRET_ECHO, Stand, TOKEN_BODY, UNAVAILABLE, json, url_of, within,
    };
    use anyhow::Result;

    /// The store's reply to an upload it took.
    const STORED: &str = r#"{"name":"k","bucket":"b","size":"1","updated":"2026-11-06T10:00:00Z","timeCreated":"2026-11-06T10:00:00Z","etag":"e","md5Hash":"","generation":"1"}"#;

    /// Writes through opendal's GCS service and the production retry layer whose backoffs a test build shortens to a millisecond.
    fn gcs_write_through_production_layers(
        creds: AdcCredentials,
        stand: &Stand,
        max_times: usize,
    ) -> Result<()> {
        let endpoint = stand.endpoint().to_string();
        within(move || {
            let loader = crate::gcp_auth::isolated_loader_for_test(creds);
            let builder = opendal::services::Gcs::default()
                .bucket("b")
                .endpoint(&endpoint)
                .skip_signature();
            let op = through_rivet_http(
                opendal::Operator::new(builder).unwrap(),
                &crate::config::DestinationConfig::default(),
                Some(GoogleIdentity::Adc(Box::new(loader))),
            )
            .unwrap()
            .layer(crate::destination::cloud::retry_layer(
                max_times,
                &crate::error::retry::spent,
            ));
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(op.write("k", vec![1u8]))
                .map(|_| ())
                .map_err(anyhow::Error::uncoded)
        })
    }

    fn gcs_stand(token: impl Fn(usize) -> (u16, String) + Send + 'static) -> Stand {
        Stand::start(move |seen, nth| {
            if seen.path.ends_with("/token") {
                token(nth)
            } else {
                json(200, STORED)
            }
        })
    }

    /// A named key that cannot sign stops the write with its own cause, and no request leaves unsigned or under another identity.
    #[test]
    fn a_key_file_that_cannot_sign_sends_no_request() {
        let stand = gcs_stand(|_| json(200, TOKEN_BODY));
        let dir = tempfile::tempdir().unwrap();
        let key = dir.path().join("k.json");
        std::fs::write(&key, br#"{"client_email":"a@b.c","private_key":"no key"}"#).unwrap();
        let cfg = crate::config::DestinationConfig {
            destination_type: crate::config::DestinationType::Gcs,
            bucket: Some("b".into()),
            endpoint: Some(stand.endpoint().to_string()),
            credentials_file: Some(key.display().to_string()),
            ..Default::default()
        };
        let op = gcs::operator_for(&cfg).unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let err = rt.block_on(op.write("k", vec![1u8])).unwrap_err();
        assert!(
            format!("{:#}", anyhow::Error::uncoded(err)).contains("loading credential"),
            "the cause is the credential"
        );
        assert_eq!(stand.asked("/"), 0);
    }

    fn a_refused_grant_through_opendal_stops_invalid_and_asks_once(max_times: usize) {
        let stand = gcs_stand(|_| json(401, SECRET_ECHO));
        let err = gcs_write_through_production_layers(
            AdcCredentials::user_at_for_test(&url_of(&stand)),
            &stand,
            max_times,
        )
        .expect_err("a refused grant");
        crate::error::assert_coded(&err, "RIVET_DEST_CREDENTIALS_INVALID", 1);
        assert!(!format!("{err:#}").contains("ECHOED-SECRET"), "{err:#}");
        assert_eq!(stand.asked("/token"), 1, "RetryLayer max {max_times}");
    }

    fn an_endpoint_that_never_recovers_through_opendal_stops_unavailable(max_times: usize) {
        let stand = gcs_stand(|_| json(500, SECRET_ECHO));
        let url = url_of(&stand);
        let err = gcs_write_through_production_layers(
            AdcCredentials::user_at_for_test(&url),
            &stand,
            max_times,
        )
        .expect_err("an endpoint that never recovers");
        crate::error::assert_coded(&err, UNAVAILABLE, 2);
        let text = format!("{err:#}");
        assert!(text.contains(&url) && text.contains("500"), "{text}");
        assert!(!text.contains("ECHOED-SECRET"), "{text}");
        assert_eq!(stand.asked("/token"), 6, "RetryLayer max {max_times}");
    }

    #[test]
    fn a_refused_grant_through_opendal_and_the_export_retry_layer_stops_invalid_and_asks_once() {
        a_refused_grant_through_opendal_stops_invalid_and_asks_once(5);
    }

    #[test]
    fn a_refused_grant_through_opendal_and_the_load_retry_layer_stops_invalid_and_asks_once() {
        a_refused_grant_through_opendal_stops_invalid_and_asks_once(3);
    }

    #[test]
    fn a_transient_token_reply_through_opendal_mints_and_the_write_lands() {
        let stand = gcs_stand(|nth| match nth {
            0 => json(500, SECRET_ECHO),
            _ => json(200, TOKEN_BODY),
        });
        gcs_write_through_production_layers(
            AdcCredentials::user_at_for_test(&url_of(&stand)),
            &stand,
            5,
        )
        .expect("the write lands after the token endpoint recovers");
        assert_eq!(stand.asked("/token"), 2);
    }

    /// The store answers 503 to the first upload and takes the second one.
    #[test]
    fn a_transient_store_reply_is_retried_and_the_write_lands() {
        let uploads = std::sync::atomic::AtomicUsize::new(0);
        let stand = Stand::start(move |seen, _| {
            if seen.path.ends_with("/token") {
                json(200, TOKEN_BODY)
            } else if uploads.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 0 {
                json(503, "{}")
            } else {
                json(200, STORED)
            }
        });
        let counted = crate::destination::cloud::transient_retries_total();
        gcs_write_through_production_layers(
            AdcCredentials::user_at_for_test(&url_of(&stand)),
            &stand,
            5,
        )
        .expect("the write lands after the store recovers");
        assert_eq!(stand.asked("/upload/"), 2);
        assert!(
            crate::destination::cloud::transient_retries_total() > counted,
            "the run summary counts the retry"
        );
    }

    #[test]
    fn an_endpoint_that_never_recovers_through_opendal_and_the_export_retry_layer_stops_unavailable()
     {
        an_endpoint_that_never_recovers_through_opendal_stops_unavailable(5);
    }

    #[test]
    fn an_endpoint_that_never_recovers_through_opendal_and_the_load_retry_layer_stops_unavailable()
    {
        an_endpoint_that_never_recovers_through_opendal_stops_unavailable(3);
    }
}
