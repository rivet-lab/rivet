//! **Layer: Execution** — shared base for OpenDAL-backed cloud destinations.

use crate::error::codes;
use anyhow::OrCode as _;
use std::marker::PhantomData;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::Duration;

use opendal::Operator;
use opendal::blocking;
use opendal::layers::RetryLayer;

use crate::config::DestinationConfig;
use crate::destination::uploads::{Upload, Uploads};
use crate::error::Result;

/// Process-wide count of transient destination-side retry ATTEMPTS the [`RetryLayer`] scheduled.
pub(crate) static TRANSIENT_RETRIES: AtomicU64 = AtomicU64::new(0);

/// Total transient destination retry attempts made so far in this process.
pub fn transient_retries_total() -> u64 {
    TRANSIENT_RETRIES.load(Ordering::Relaxed)
}

/// The run-summary value for `n` transient destination retries.
pub fn transient_retries_summary(n: u64) -> Option<String> {
    (n > 0).then(|| format!("{n} transient retry attempts (RUST_LOG=debug for detail)"))
}

/// Fold a CHILD process's retry total into this process's counter.
pub fn add_transient_retries(n: u64) {
    TRANSIENT_RETRIES.fetch_add(n, Ordering::Relaxed);
}

/// The first wait of the object-store retry layer, before jitter.
const OBJECT_RETRY_MIN_DELAY: Duration = Duration::from_millis(200);
/// The longest wait of the object-store retry layer, before jitter.
const OBJECT_RETRY_MAX_DELAY: Duration = Duration::from_secs(10);

/// The retry layer every object-store operator carries, each delay it takes from `wait`; `max_times == 0` makes a single attempt.
pub(crate) fn retry_layer(
    max_times: usize,
    wait: &dyn Fn(Duration) -> Duration,
) -> RetryLayer<impl opendal::layers::RetryInterceptor> {
    RetryLayer::new()
        .with_max_times(max_times)
        .with_min_delay(wait(OBJECT_RETRY_MIN_DELAY))
        .with_max_delay(wait(OBJECT_RETRY_MAX_DELAY))
        .with_jitter()
        .with_notify(RivetRetryNotify)
}

/// Rivet's [`opendal::layers::RetryInterceptor`]: keep the truth, drop the spam.
pub(crate) struct RivetRetryNotify;

impl opendal::layers::RetryInterceptor for RivetRetryNotify {
    fn intercept(&self, event: opendal::layers::RetryEvent<'_>) {
        note_retry(event.err, event.retry_after);
    }
}

/// What the first retry of a process says: the host that does not resolve with the setting to correct, or the store's error.
fn first_retry_words(err: &opendal::Error, dur: Duration) -> String {
    let secs = dur.as_secs_f64();
    match crate::error::failed_connect_of(err) {
        Some(failed) => format!("{}; retrying in {secs:.1}s", failed.told()),
        None => format!(
            "transient error, retrying in {secs:.1}s (further retries log at DEBUG; the run summary reports the total): {err}"
        ),
    }
}

/// Count one absorbed retry; only the first of the process warns.
fn note_retry(err: &opendal::Error, dur: Duration) {
    let n = TRANSIENT_RETRIES.fetch_add(1, Ordering::Relaxed);
    if n == 0 {
        log::warn!(target: "rivet::destination::cloud", "destination: {}", first_retry_words(err, dur));
    } else {
        log::debug!(target: "rivet::destination::cloud",
            "destination: transient error, retrying in {:.1}s: {err}",
            dur.as_secs_f64(),
        );
    }
}

/// Default ceiling on RAM held in one-shot upload buffers.
const DEFAULT_ONESHOT_BUDGET_MB: u64 = 64;

/// Bytes of one piece of a streamed part: the least S3 and GCS take for a piece that is not the last.
const PIECE_BYTES: i64 = 5 << 20;
/// Pieces a stream holds beside those on their way: one that waits to be sent and one being filled.
const PIECES_HELD: i64 = 2;
/// The most pieces of one stream on their way at once.
const MOST_IN_FLIGHT: i64 = 16;

/// The room one budget size gives the uploads of this process.
struct UploadRoom {
    /// Bytes of parts sent whole, in one request.
    oneshot: AtomicI64,
    /// Bytes of pieces that streams send at once: half as much again, apart, so a stream never makes a part that fits the budget stream too.
    streams: AtomicI64,
}

/// The process-wide upload room for a budget size, shared by every destination configured with it.
fn upload_room(config: &DestinationConfig) -> Result<&'static UploadRoom> {
    static ROOMS: std::sync::LazyLock<
        std::sync::Mutex<std::collections::HashMap<u64, &'static UploadRoom>>,
    > = std::sync::LazyLock::new(Default::default);
    let mb = config
        .oneshot_budget_mb
        .unwrap_or(DEFAULT_ONESHOT_BUDGET_MB);
    let bytes = i64::try_from(u128::from(mb) * 1024 * 1024).map_err(|_too_big| {
        crate::error::coded(
            crate::error::codes::CONFIG_VALUE_OUT_OF_RANGE,
            format!("destination.oneshot_budget_mb {mb} is more bytes than rivet can count"),
        )
    })?;
    let mut rooms = ROOMS.lock().unwrap_or_else(|e| e.into_inner());
    Ok(rooms.entry(mb).or_insert_with(|| {
        Box::leak(Box::new(UploadRoom {
            oneshot: AtomicI64::new(bytes),
            streams: AtomicI64::new(bytes / 2),
        }))
    }))
}

/// Releases the reserved bytes back to the pool it was taken from on drop.
struct OneShotReservation<'a>(&'a AtomicI64, i64);
impl Drop for OneShotReservation<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(self.1, Ordering::Relaxed);
    }
}

/// Optimistic atomic reserve: subtract `size`; if that would overdraw, undo and fail.
fn take_from(budget: &AtomicI64, size: i64) -> bool {
    if budget.fetch_sub(size, Ordering::Relaxed) >= size {
        true
    } else {
        budget.fetch_add(size, Ordering::Relaxed);
        false
    }
}

/// A backend's contribution to a cloud destination.
pub(crate) trait CloudBackend {
    /// URI scheme logged after a successful upload (`"s3"`, `"gs"`, `"az"`).
    const SCHEME: &'static str;

    /// Build the configured, **un-layered** async operator from `config`.
    fn build_operator(config: &DestinationConfig) -> Result<Operator>;

    /// Is the `content_md5` a LISTING reports actually the object's MD5?
    const LIST_MD5_IS_TRUSTWORTHY: bool = true;

    /// The error kinds a listing ends with when the bucket or container itself is absent.
    const ABSENT_CONTAINER: &'static [opendal::ErrorKind] = &[opendal::ErrorKind::NotFound];

    /// The unfinished uploads of the bucket of `config`, or `None` where the store drops them itself.
    fn uploads(config: &DestinationConfig) -> Result<Option<Uploads>>;
}

/// OpenDAL-backed object-store destination, generic over the backend `B`.
pub(crate) struct CloudDestination<B: CloudBackend> {
    _runtime: Arc<tokio::runtime::Runtime>,
    op: blocking::Operator,
    config: DestinationConfig,
    prefix: String,
    /// The bucket or container, as the config names it.
    container: String,
    /// Set once a listing has answered for the container (see [`CloudDestination::require_container`]).
    container_answered: std::sync::OnceLock<()>,
    /// The upload room this destination draws from (see [`upload_room`]).
    room: &'static UploadRoom,
    _backend: PhantomData<fn() -> B>,
}

/// Default retry budget for real exports: OpenDAL retries individual HTTP calls this many times before giving up to the chunk worker's outer loop.
const DEFAULT_MAX_RETRIES: usize = 5;

/// A destination prefix as the store's keys spell it: no empty segment and no `.`, since a key is written without them, and a slash at the end.
fn normalize_prefix(p: &str) -> String {
    let segments = p.split('/').filter(|segment| !matches!(*segment, "" | "."));
    segments.map(|segment| format!("{segment}/")).collect()
}

/// Whether the error a listing's first page ended with says the container is absent.
fn listing_says_container_absent<B: CloudBackend>(
    first_page_error: Option<opendal::ErrorKind>,
) -> bool {
    first_page_error.is_some_and(|kind| B::ABSENT_CONTAINER.contains(&kind))
}

/// The opendal kind of one error in a chain.
fn opendal_kind(e: &(dyn std::error::Error + 'static)) -> Option<opendal::ErrorKind> {
    crate::error::retry::opendal_error(e).map(opendal::Error::kind)
}

/// Whether a failed write may have hit an absent container.
fn write_error_may_mean_absent_container<B: CloudBackend>(err: &anyhow::Error) -> bool {
    err.chain()
        .any(|c| opendal_kind(c).is_some_and(|k| B::ABSENT_CONTAINER.contains(&k)))
}

/// What an operator reads when the configured bucket or container does not exist.
fn container_absent_message(scheme: &str, container: &str) -> String {
    format!(
        "{scheme}://{container}: the bucket or container does not exist (the store answered 404 to a \
         listing of it). Create it, or correct `destination.bucket`"
    )
}

/// The one tokio runtime every object-store operator runs on.
pub(crate) fn io_runtime() -> Result<Arc<tokio::runtime::Runtime>> {
    static RUNTIME: std::sync::OnceLock<Arc<tokio::runtime::Runtime>> = std::sync::OnceLock::new();
    if let Some(rt) = RUNTIME.get() {
        return Ok(Arc::clone(rt));
    }
    let built = Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .thread_name("rivet-io")
            .enable_all()
            .build()
            .map_err(io_runtime_unavailable)?,
    );
    Ok(Arc::clone(RUNTIME.get_or_init(|| built)))
}

/// The OS refused the object-store runtime a thread or a descriptor.
fn io_runtime_unavailable(e: std::io::Error) -> anyhow::Error {
    crate::error::coded(
        crate::error::codes::DEST_IO_RUNTIME_UNAVAILABLE,
        format!("failed to create the object-store tokio runtime: {e}"),
    )
}

impl<B: CloudBackend> CloudDestination<B> {
    pub(crate) fn new(config: &DestinationConfig) -> Result<Self> {
        Self::new_with_retries(config, DEFAULT_MAX_RETRIES)
    }

    /// Build the destination with an explicit OpenDAL retry budget.
    pub(crate) fn new_with_retries(config: &DestinationConfig, max_times: usize) -> Result<Self> {
        let runtime = io_runtime()?;
        let _guard = runtime.enter();

        let async_op =
            B::build_operator(config)?.layer(retry_layer(max_times, &crate::error::retry::spent));
        let op = blocking::Operator::new(async_op).or_code(&codes::DEST_REQUEST_FAILED)?;

        let prefix = normalize_prefix(config.prefix.as_deref().unwrap_or_default());

        Ok(Self {
            _runtime: runtime,
            op,
            config: config.clone(),
            prefix,
            container: config.bucket.clone().unwrap_or_default(),
            container_answered: std::sync::OnceLock::new(),
            room: upload_room(config)?,
            _backend: PhantomData,
        })
    }

    /// Fail when the bucket or container itself is absent, which a 404 on a key cannot tell from an absent key.
    fn require_container(&self) -> Result<()> {
        if self.container_answered.get().is_some() {
            return Ok(());
        }
        self.refuse_an_absent_container()?;
        self.container_answered.get_or_init(|| ());
        Ok(())
    }

    /// Ask the store now whether the bucket or container exists, whatever it answered before.
    fn refuse_an_absent_container(&self) -> Result<()> {
        let first_page = self
            .op
            .lister_options(
                &self.prefix,
                opendal::options::ListOptions {
                    limit: Some(1),
                    ..Default::default()
                },
            )
            .and_then(|mut entries| entries.next().transpose());
        if let Some(e) = first_page.as_ref().err() {
            log::debug!(target: "rivet::destination::cloud", "{}://{}: container probe: {e}", B::SCHEME, self.container);
        }
        if listing_says_container_absent::<B>(first_page.as_ref().err().map(opendal::Error::kind)) {
            crate::rivet_bail!(
                crate::error::codes::DEST_CONTAINER_NOT_FOUND,
                "{}",
                container_absent_message(B::SCHEME, &self.container)
            );
        }
        Ok(())
    }

    /// Reserve `size` bytes for a one-shot buffer from this destination's budget if it allows, else `None` (caller streams).
    fn reserve_oneshot(&self, size: u64) -> Option<OneShotReservation<'_>> {
        let size = i64::try_from(size).unwrap_or(i64::MAX);
        take_from(&self.room.oneshot, size).then(|| OneShotReservation(&self.room.oneshot, size))
    }

    /// How many pieces of a part of `size` bytes go out at once, with the room that holds them; one piece at a time needs no room.
    fn reserve_stream(&self, size: u64) -> (usize, Option<OneShotReservation<'_>>) {
        let pieces = i64::try_from(size.div_ceil(PIECE_BYTES.unsigned_abs())).unwrap_or(i64::MAX);
        let streams = &self.room.streams;
        (2..=MOST_IN_FLIGHT.min(pieces))
            .rev()
            .find_map(|at_once| {
                let room = (at_once + PIECES_HELD) * PIECE_BYTES;
                let held = take_from(streams, room).then(|| OneShotReservation(streams, room))?;
                Some((usize::try_from(at_once).ok()?, Some(held)))
            })
            .unwrap_or((1, None))
    }
}

impl<B: CloudBackend> CloudDestination<B> {
    /// `err` as `RIVET_DEST_CONTAINER_NOT_FOUND` when the operation failed with a kind the backend reports an absent container by and the bucket itself is absent now (it may have gone since it last answered).
    fn absent_container_or(&self, err: anyhow::Error) -> anyhow::Error {
        if seeded!("missing-bucket-uncoded-on-write", true, false) {
            return err;
        }
        match write_error_may_mean_absent_container::<B>(&err)
            .then(|| self.refuse_an_absent_container())
        {
            Some(Err(absent)) => absent,
            _ => err,
        }
    }

    /// Upload one local part to `remote_key` under the prefix.
    fn write_part(
        &self,
        local_path: &Path,
        remote_key: &str,
    ) -> Result<crate::destination::WriteOutcome> {
        let key = format!("{}{}", self.prefix, remote_key);
        let size = std::fs::metadata(local_path)
            .or_code(&codes::DEST_REQUEST_FAILED)?
            .len();
        let outcome = if let Some(_reservation) = self.reserve_oneshot(size) {
            let body = std::fs::read(local_path).or_code(&codes::DEST_REQUEST_FAILED)?;
            let meta = self
                .op
                .write(&key, body)
                .or_code(&codes::DEST_REQUEST_FAILED)?;
            crate::destination::WriteOutcome {
                content_md5: meta.content_md5().map(str::to_string),
            }
        } else {
            let mut src = std::fs::File::open(local_path).or_code(&codes::DEST_REQUEST_FAILED)?;
            let (in_flight, _room) = self.reserve_stream(size);
            let options = opendal::options::WriteOptions {
                chunk: usize::try_from(PIECE_BYTES).ok(),
                concurrent: in_flight,
                ..Default::default()
            };
            let writer = self
                .op
                .writer_options(&key, options)
                .or_code(&codes::DEST_REQUEST_FAILED)?;
            let mut dst = Upload::new(writer);
            std::io::copy(&mut src, &mut dst).or_code(&codes::DEST_REQUEST_FAILED)?;
            dst.close().or_code(&codes::DEST_REQUEST_FAILED)?;
            crate::destination::WriteOutcome::opaque()
        };
        log::info!(target: "rivet::destination::cloud", "uploaded {}://{} ({size} bytes)", B::SCHEME, key);
        Ok(outcome)
    }
}

impl<B: CloudBackend> crate::destination::Destination for CloudDestination<B> {
    fn write(
        &self,
        local_path: &Path,
        remote_key: &str,
    ) -> Result<crate::destination::WriteOutcome> {
        self.write_part(local_path, remote_key)
            .map_err(|e| self.absent_container_or(e))
    }

    fn capabilities(&self) -> crate::destination::DestinationCapabilities {
        crate::destination::DestinationCapabilities {
            commit_protocol: crate::destination::WriteCommitProtocol::FinalizeOnClose,
            idempotent_overwrite: true,
            retry_safe: true,
            partial_write_risk: false,
        }
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<crate::destination::ObjectMeta>> {
        let full = format!("{}{}", self.prefix, prefix);
        let listed = if full.is_empty() || full.ends_with('/') {
            self.op
                .list_options(
                    &full,
                    opendal::options::ListOptions {
                        recursive: true,
                        ..Default::default()
                    },
                )
                .map_err(|e| {
                    self.absent_container_or(anyhow::Error::surfaced(
                        &codes::DEST_REQUEST_FAILED,
                        e,
                    ))
                })?
        } else {
            self.op
                .list_options(
                    &format!("{}/", full),
                    opendal::options::ListOptions {
                        recursive: true,
                        ..Default::default()
                    },
                )
                .map_err(|e| {
                    self.absent_container_or(anyhow::Error::surfaced(
                        &codes::DEST_REQUEST_FAILED,
                        e,
                    ))
                })?
        };
        let mut out = Vec::with_capacity(listed.len());
        for entry in listed {
            if entry.metadata().mode() != opendal::EntryMode::FILE {
                continue;
            }
            let abs = entry.path().to_string();
            let rel = abs
                .strip_prefix(self.prefix.as_str())
                .unwrap_or(abs.as_str())
                .to_string();
            out.push(crate::destination::ObjectMeta {
                key: rel,
                size_bytes: entry.metadata().content_length(),
                content_md5: if B::LIST_MD5_IS_TRUSTWORTHY {
                    entry.metadata().content_md5().map(str::to_string)
                } else {
                    None
                },
                changed_at: entry.metadata().last_modified().map(Into::into),
            });
        }
        Ok(out)
    }

    fn read(&self, key: &str) -> Result<Vec<u8>> {
        let full = format!("{}{}", self.prefix, key);
        let buf = self.op.read(&full).map_err(|e| {
            self.absent_container_or(anyhow::Error::surfaced(&codes::DEST_REQUEST_FAILED, e))
        })?;
        Ok(buf.to_vec())
    }

    fn remove(&self, key: &str) -> Result<()> {
        self.op
            .delete(&format!("{}{}", self.prefix, key))
            .or_code(&codes::DEST_REQUEST_FAILED)?;
        Ok(())
    }

    fn r#move(&self, from: &str, to: &str) -> Result<()> {
        let from_full = format!("{}{}", self.prefix, from);
        let to_full = format!("{}{}", self.prefix, to);
        self.op
            .copy(&from_full, &to_full)
            .or_code(&codes::DEST_REQUEST_FAILED)?;
        self.op
            .delete(&from_full)
            .or_code(&codes::DEST_REQUEST_FAILED)?;
        Ok(())
    }

    fn abort_unfinished_uploads(&self, owned: &dyn Fn(&str) -> bool) -> Result<usize> {
        match B::uploads(&self.config)? {
            Some(uploads) => uploads.abort(&self.prefix, owned),
            None => Ok(0),
        }
    }

    fn head(&self, key: &str) -> Result<Option<crate::destination::ObjectMeta>> {
        let full = format!("{}{}", self.prefix, key);
        match self.op.stat(&full) {
            Ok(meta) => Ok(Some(crate::destination::ObjectMeta {
                key: key.to_string(),
                size_bytes: meta.content_length(),
                content_md5: meta.content_md5().map(str::to_string),
                changed_at: meta.last_modified().map(Into::into),
            })),
            Err(e) if e.kind() == opendal::ErrorKind::NotFound => {
                seeded!(
                    "missing-bucket-read-as-no-manifest",
                    (),
                    self.require_container()?
                );
                Ok(None)
            }
            Err(e) => Err(anyhow::Error::surfaced(&codes::DEST_REQUEST_FAILED, e)),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::destination::cloud;
    use crate::destination::cloud::{
        AtomicI64, CloudDestination, OneShotReservation, Ordering, PIECE_BYTES, normalize_prefix,
        take_from, upload_room,
    };
    use crate::destination::gcs;
    /// The first retry of a request to a host that does not resolve leads with the host and the setting to correct; any other names the store's error.
    #[test]
    fn the_first_retry_leads_with_an_unknown_host() {
        let wait = std::time::Duration::from_millis(300);
        let failed = crate::unreachable::connect_failed(
            crate::error::Surface::OwnStore,
            "https://store.corp.example:9000/b",
            crate::error::ConnectCause::HostUnknown,
            crate::error::Said {
                words: "dns".into(),
                retry: crate::error::retry::PERMANENT,
            },
        );
        let err = opendal::Error::new(opendal::ErrorKind::Unexpected, "send");
        assert!(
            cloud::first_retry_words(&err, wait).starts_with("transient error, retrying in 0.3s")
        );
        assert_eq!(
            cloud::first_retry_words(&err.set_source(failed.into_chain()), wait),
            "cannot resolve host `store.corp.example` — check the host name in `endpoint:`, and that this machine's DNS knows it; retrying in 0.3s"
        );
    }

    /// Only the first transient retry of the process warns; every later one is DEBUG, so a retry storm cannot flood the log.
    #[test]
    fn a_transient_retry_after_the_first_does_not_warn() {
        use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
        install_warn_capture();
        let first = "intercept-probe-first-7f3a";
        let later = "intercept-probe-later-7f3a";
        let wait = std::time::Duration::from_millis(400);
        cloud::note_retry(
            &opendal::Error::new(opendal::ErrorKind::Unexpected, first),
            wait,
        );
        cloud::note_retry(
            &opendal::Error::new(opendal::ErrorKind::Unexpected, later),
            wait,
        );
        assert!(
            captured_warnings_mentioning(first).len() <= 1,
            "{:?}",
            captured_warnings_mentioning(first)
        );
        assert_eq!(
            captured_warnings_mentioning(later),
            Vec::<String>::new(),
            "a retry after the process's first is logged at DEBUG, not WARN"
        );
    }

    /// The delays the retry layer is built with, as it passes them: the first and the longest wait, and the retries a load store takes.
    #[test]
    fn the_production_object_store_retry_schedule_is_these_delays() {
        use std::time::Duration;
        let passed = std::cell::RefCell::new(Vec::new());
        let _layer = cloud::retry_layer(3, &|d| {
            passed.borrow_mut().push(d);
            d
        });
        assert_eq!(
            passed.into_inner(),
            vec![Duration::from_millis(200), Duration::from_secs(10)]
        );
        assert_eq!(gcs::LOAD_STORE_RETRIES, 3);
    }

    /// The RELEASE half: a finished reservation must return its bytes, or the pool drains for the life of the process and every later part silently streams.
    #[test]
    fn a_finished_reservation_returns_its_bytes_so_the_next_part_can_one_shot() {
        let pool = AtomicI64::new(8 * 1024 * 1024);
        let whole = 8 * 1024 * 1024;

        assert!(
            take_from(&pool, whole),
            "the whole budget is available to start with"
        );
        {
            let _held = OneShotReservation(&pool, whole);
            assert!(
                !take_from(&pool, whole),
                "while the whole budget is held, a second part of the same size must stream"
            );
        }
        assert!(
            take_from(&pool, whole),
            "after the first reservation finished, the next part must one-shot again"
        );
    }

    use crate::config::{DestinationConfig, DestinationType};
    use crate::destination::gcs::GcsBackend;

    /// The prefix a listing is cut by is the one opendal writes the keys under, so a listed key is relative whatever slashes the config has.
    #[test]
    fn normalize_prefix_appends_a_trailing_slash_only_when_needed() {
        for (written, want) in [
            ("exports/mydata", "exports/mydata/"),
            ("exports/mydata/", "exports/mydata/"),
            ("exports//mydata//", "exports/mydata/"),
            ("/lead/x", "lead/x/"),
            (" /lead/x/", " /lead/x/"),
            ("./lead/./x", "lead/x/"),
            ("a", "a/"),
            ("", ""),
            ("/", ""),
        ] {
            let prefix = normalize_prefix(written);
            assert_eq!(prefix, want, "{written:?}");
            let key = opendal::raw::normalize_path(&format!("{written}/part.parquet"));
            assert_eq!(
                key.strip_prefix(&prefix),
                Some("part.parquet"),
                "{written:?}"
            );
        }
    }

    #[test]
    fn new_with_retries_zero_builds_no_retry_probe_destination() {
        let cfg = DestinationConfig {
            destination_type: DestinationType::Gcs,
            bucket: Some("rivet-fastfail-probe".into()),
            allow_anonymous: true,
            endpoint: Some("http://127.0.0.1:4443".into()),
            ..Default::default()
        };
        CloudDestination::<GcsBackend>::new_with_retries(&cfg, 0)
            .expect("no-retry probe destination must build");
    }

    /// A GCS destination config with the given budget (no network is touched).
    fn gcs_cfg(budget_mb: Option<u64>) -> DestinationConfig {
        DestinationConfig {
            destination_type: DestinationType::Gcs,
            bucket: Some("rivet-oneshot-pool".into()),
            allow_anonymous: true,
            endpoint: Some("http://127.0.0.1:4443".into()),
            oneshot_budget_mb: budget_mb,
            ..Default::default()
        }
    }

    #[test]
    fn an_unset_budget_is_the_64mb_pool_and_a_value_sizes_its_own() {
        assert!(
            std::ptr::eq(
                upload_room(&gcs_cfg(None)).unwrap(),
                upload_room(&gcs_cfg(Some(64))).unwrap()
            ),
            "unset must be the historical process-wide 64 MB pool"
        );
        assert_eq!(
            upload_room(&gcs_cfg(Some(0)))
                .unwrap()
                .oneshot
                .load(Ordering::Relaxed),
            0
        );
        assert_eq!(
            upload_room(&gcs_cfg(Some(131)))
                .unwrap()
                .oneshot
                .load(Ordering::Relaxed),
            131 * 1024 * 1024
        );
    }

    #[test]
    fn configured_budget_moves_the_oneshot_switch_point() {
        let part = 40 * 1024 * 1024;
        let small =
            CloudDestination::<GcsBackend>::new_with_retries(&gcs_cfg(Some(33)), 0).unwrap();
        assert!(
            small.reserve_oneshot(part).is_none(),
            "a 40 MB part streams under a 33 MB budget"
        );
        let big = CloudDestination::<GcsBackend>::new_with_retries(&gcs_cfg(Some(129)), 0).unwrap();
        assert!(
            big.reserve_oneshot(part).is_some(),
            "the same part one-shots under a 129 MB budget"
        );
    }

    /// A refused reservation must not touch the pool.
    #[test]
    fn a_refused_reservation_leaves_the_pool_unchanged() {
        let dest = CloudDestination::<GcsBackend>::new_with_retries(&gcs_cfg(Some(71)), 0).unwrap();
        assert!(dest.reserve_oneshot(72 * 1024 * 1024).is_none());
        assert_eq!(
            upload_room(&gcs_cfg(Some(71)))
                .unwrap()
                .oneshot
                .load(Ordering::Relaxed),
            71 * 1024 * 1024,
            "a part that streams must not grow the one-shot budget"
        );
    }

    /// One CDC export builds a destination per table.
    #[test]
    fn destinations_with_the_same_budget_share_one_pool() {
        let whole = 67 * 1024 * 1024;
        let a = CloudDestination::<GcsBackend>::new_with_retries(&gcs_cfg(Some(67)), 0).unwrap();
        let b = CloudDestination::<GcsBackend>::new_with_retries(&gcs_cfg(Some(67)), 0).unwrap();
        let other =
            CloudDestination::<GcsBackend>::new_with_retries(&gcs_cfg(Some(68)), 0).unwrap();

        let _held = a
            .reserve_oneshot(whole)
            .expect("a takes the whole 67 MB pool");
        assert!(
            b.reserve_oneshot(1).is_none(),
            "b shares a's drained pool: the budget must not multiply per destination"
        );
        assert!(
            other.reserve_oneshot(whole).is_some(),
            "a different budget value is a different pool"
        );
    }

    #[test]
    fn oneshot_budget_reserves_until_exhausted_then_streams() {
        let budget = AtomicI64::new(100);
        assert!(take_from(&budget, 60), "first fits");
        assert!(take_from(&budget, 30), "second fits (10 left)");
        assert!(!take_from(&budget, 30), "third overdraws → stream");
        assert_eq!(
            budget.load(Ordering::Relaxed),
            10,
            "budget intact after overdraw"
        );
        budget.fetch_add(60, Ordering::Relaxed);
        assert!(take_from(&budget, 30), "fits again after release");
    }

    #[test]
    fn part_larger_than_whole_budget_never_reserves() {
        let budget = AtomicI64::new(64);
        assert!(
            !take_from(&budget, 1_000),
            "part bigger than budget streams"
        );
        assert_eq!(budget.load(Ordering::Relaxed), 64, "budget untouched");
    }

    /// What a store that takes an upload in pieces saw: the pieces by number, and the most it was sent at once.
    #[derive(Default)]
    struct Pieces {
        by_number: std::collections::BTreeMap<usize, Vec<u8>>,
        now: usize,
        most: usize,
        refused: bool,
        completed: usize,
    }

    /// The target of the next request on `stream`, in lower case, and its body.
    fn next_request(stream: &std::net::TcpStream) -> (String, Vec<u8>) {
        use std::io::{BufRead, Read};
        let mut reader = std::io::BufReader::new(stream.try_clone().unwrap());
        let mut head = Vec::<String>::new();
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line.trim_end().is_empty() {
                break;
            }
            head.push(line.to_ascii_lowercase());
        }
        let size = head
            .iter()
            .find_map(|l| l.strip_prefix("content-length:"))
            .map_or(0, |n| n.trim().parse().unwrap());
        let mut body = vec![0; size];
        reader.read_exact(&mut body).unwrap();
        let target = head[0].split_whitespace().nth(1).unwrap().to_string();
        (target, body)
    }

    /// One request of an upload in pieces: each piece takes the store 100 ms, and the second one is refused once.
    fn answer_piece(stream: &mut std::net::TcpStream, seen: &std::sync::Mutex<Pieces>) {
        use std::io::Write;
        let (target, body) = next_request(stream);
        let number = target
            .split_once("partnumber=")
            .map(|(_, n)| n.split('&').next().unwrap().parse::<usize>().unwrap());
        let mut status = 200;
        if let Some(number) = number {
            {
                let mut seen = seen.lock().unwrap();
                seen.now += 1;
                seen.most = seen.most.max(seen.now);
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
            let mut seen = seen.lock().unwrap();
            seen.now -= 1;
            if number == 2 && !seen.refused {
                seen.refused = true;
                status = 503;
            } else {
                seen.by_number.insert(number, body);
            }
        } else if target.contains("uploadid=") {
            seen.lock().unwrap().completed += 1;
        }
        let answer = "<InitiateMultipartUploadResult><Bucket>exports</Bucket><Key>k</Key><UploadId>u</UploadId></InitiateMultipartUploadResult>";
        write!(
            stream,
            "HTTP/1.1 {status} X\r\nETag: \"e\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{answer}",
            answer.len()
        )
        .unwrap();
    }

    /// A part over the one-shot budget goes out in several pieces at once, arrives whole when one is refused, gives its room back, and takes none from the parts sent in one request.
    #[test]
    fn a_streamed_part_sends_as_many_pieces_at_once_as_the_budget_holds() {
        use crate::destination::Destination;
        let bytes: Vec<u8> = (0u32..16_000_000).flat_map(u32::to_le_bytes).collect();
        let part = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(part.path(), &bytes).unwrap();
        for (budget_mb, at_once) in [(0, 1), (39, 1), (40, 2), (60, 4)] {
            let listener = crate::test_stub::bind();
            let mut config = gcs_cfg(Some(budget_mb));
            config.endpoint = Some(format!("http://{}", listener.local_addr().unwrap()));
            let seen = std::sync::Arc::new(std::sync::Mutex::new(Pieces::default()));
            let log = std::sync::Arc::clone(&seen);
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let log = std::sync::Arc::clone(&log);
                    std::thread::spawn(move || answer_piece(&mut stream.unwrap(), &log));
                }
            });
            let dest = CloudDestination::<GcsBackend>::new_with_retries(&config, 3).unwrap();
            dest.write(part.path(), "k").unwrap();
            let seen = seen.lock().unwrap();
            assert!(seen.refused && seen.completed == 1);
            assert!(
                seen.by_number.values().flatten().eq(&bytes),
                "budget {budget_mb}"
            );
            assert_eq!(seen.most, at_once, "budget {budget_mb}");
            let stream = dest.reserve_stream(1 << 30);
            assert!(
                dest.reserve_oneshot(budget_mb << 20).is_some(),
                "a stream takes no room from a part that fits the budget"
            );
            drop(stream);
            let free = dest.room.streams.load(Ordering::Relaxed);
            assert_eq!(free, i64::try_from(budget_mb << 19).unwrap());
        }
    }

    /// A store with no smallest piece of its own still gets a part in pieces of `PIECE_BYTES`, not in the small reads of the file.
    #[test]
    fn a_store_with_no_smallest_piece_gets_whole_pieces() {
        use crate::destination::{Destination, azure::AzureBackend};
        use std::io::Write;
        let piece = usize::try_from(PIECE_BYTES).unwrap();
        let part = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(part.path(), vec![7; 2 * piece + 9]).unwrap();
        crate::host_env::set("RIVET_TEST_AZURE_PIECES_KEY", "a2V5");
        let listener = crate::test_stub::bind();
        let config = DestinationConfig {
            destination_type: DestinationType::Azure,
            allow_anonymous: false,
            account_name: Some("rivet".into()),
            account_key_env: Some("RIVET_TEST_AZURE_PIECES_KEY".into()),
            endpoint: Some(format!("http://{}", listener.local_addr().unwrap())),
            ..gcs_cfg(Some(0))
        };
        let (sizes, seen) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let (target, body) = next_request(&stream);
                if target.contains("blockid=") {
                    sizes.send(body.len()).unwrap();
                }
                let answer = "HTTP/1.1 201 X\r\nETag: \"e\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                stream.write_all(answer.as_bytes()).unwrap();
            }
        });
        let dest = CloudDestination::<AzureBackend>::new_with_retries(&config, 0).unwrap();
        dest.write(part.path(), "k").unwrap();
        assert_eq!(seen.try_iter().collect::<Vec<_>>(), [piece, piece, 9]);
    }

    /// The retry interceptor must COUNT every transient retry it absorbs.
    #[test]
    fn retry_interceptor_counts_every_absorbed_retry() {
        use crate::destination::cloud::transient_retries_total;
        use std::time::Duration;
        let before = transient_retries_total();
        let err = opendal::Error::new(opendal::ErrorKind::Unexpected, "transient blip");
        cloud::note_retry(&err, Duration::from_millis(200));
        cloud::note_retry(&err, Duration::from_millis(400));
        assert!(
            transient_retries_total() >= before + 2,
            "both retries must be counted"
        );
    }

    /// The summary line must state what was MEASURED — retry ATTEMPTS — and must never claim the retries recovered.
    #[test]
    fn transient_retries_line_reports_attempts_and_never_claims_recovery() {
        use crate::destination::cloud::transient_retries_summary;
        assert_eq!(
            transient_retries_summary(0),
            None,
            "no row at all when the destination never retried"
        );
        for n in [1u64, 7] {
            let line = transient_retries_summary(n).expect("a row once retries > 0");
            assert!(
                line.contains(&format!("{n} transient retry attempts")),
                "line must report the attempt COUNT: {line:?}"
            );
            assert!(
                !line.to_ascii_lowercase().contains("recover"),
                "line must not claim recovery — the interceptor cannot observe \
                 the outcome of the attempt it counted: {line:?}"
            );
            assert!(
                line.contains("RUST_LOG=debug"),
                "line must still point at the per-attempt detail: {line:?}"
            );
        }
    }

    /// A store that answers every object stat with `stat_status` and every listing with `list_status`, recording each listing's request target.
    fn stub_store(
        stat_status: u16,
        list_status: u16,
    ) -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        stub_store_answering(stat_status, &[list_status])
    }

    /// A store answering `stat_status` to every key and `list_statuses` to listings in order, the last one from then on.
    fn stub_store_answering(
        stat_status: u16,
        list_statuses: &[u16],
    ) -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        use std::io::{Read, Write};
        let mut list_statuses: std::collections::VecDeque<u16> =
            list_statuses.iter().copied().collect();
        let listener = crate::test_stub::bind();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let listings = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = std::sync::Arc::clone(&listings);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let mut head = [0u8; 4096];
                let n = stream.read(&mut head).unwrap_or(0);
                let request = String::from_utf8_lossy(&head[..n]).into_owned();
                let target = request.split_whitespace().nth(1).unwrap_or("");
                let is_listing = target.contains("/o?") && !target.starts_with("/upload/");
                let (status, body) = if is_listing {
                    seen.lock().unwrap().push(target.to_string());
                    let status = list_statuses.front().copied().unwrap_or(stat_status);
                    if list_statuses.len() > 1 {
                        list_statuses.pop_front();
                    }
                    (
                        status,
                        r#"{"items":[{"name":"p/part.parquet","size":"5","md5Hash":"bWQ1","etag":"e","updated":"2026-10-16T00:00:00.000Z","contentType":"application/octet-stream"}],"prefixes":["p/dir/"]}"#,
                    )
                } else {
                    (stat_status, "{}")
                };
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
            }
        });
        (endpoint, listings)
    }

    fn stub_destination(endpoint: &str) -> CloudDestination<GcsBackend> {
        CloudDestination::<GcsBackend>::new_with_retries(
            &DestinationConfig {
                destination_type: DestinationType::Gcs,
                bucket: Some("exports".into()),
                prefix: Some("p".into()),
                allow_anonymous: true,
                endpoint: Some(endpoint.into()),
                ..Default::default()
            },
            0,
        )
        .unwrap()
    }

    /// A write the store answers 404 is the missing bucket's coded error when the bucket is absent, and the store's own error otherwise.
    #[test]
    fn a_write_into_a_missing_container_is_refused_by_code() {
        use crate::destination::Destination;
        let part = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(part.path(), b"bytes").unwrap();
        let (endpoint, _) = stub_store(404, 404);
        let err = stub_destination(&endpoint)
            .write(part.path(), "part.parquet")
            .expect_err("the bucket is absent");
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_DEST_CONTAINER_NOT_FOUND")
        );
        assert!(err.to_string().starts_with("gs://exports:"), "{err:#}");

        let (endpoint, listings) = stub_store(404, 200);
        let err = stub_destination(&endpoint)
            .write(part.path(), "part.parquet")
            .expect_err("the store refused the write");
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_DEST_REQUEST_FAILED"),
            "{err:#}"
        );
        assert_eq!(
            listings.lock().unwrap().len(),
            1,
            "the 404 asked about the bucket"
        );

        let (endpoint, listings) = stub_store(500, 404);
        let err = stub_destination(&endpoint)
            .write(part.path(), "part.parquet")
            .expect_err("the store failed the write");
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_DEST_REQUEST_FAILED"),
            "{err:#}"
        );
        assert!(
            listings.lock().unwrap().is_empty(),
            "only a 404 asks about the bucket"
        );
    }

    /// A container that answered once may be gone by the next failed operation.
    #[test]
    fn an_operation_that_fails_after_the_container_once_answered_asks_the_store_again() {
        use crate::destination::Destination;
        let part = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(part.path(), b"bytes").unwrap();
        let (endpoint, listings) = stub_store_answering(404, &[200, 404]);
        let dest = stub_destination(&endpoint);
        assert_eq!(
            dest.head("manifest.json").unwrap(),
            None,
            "the container answered"
        );
        assert_eq!(listings.lock().unwrap().len(), 1);
        for (what, err) in [
            (
                "write",
                dest.write(part.path(), "part.parquet")
                    .map(|_| ())
                    .unwrap_err(),
            ),
            ("list", dest.list_prefix("").map(|_| ()).unwrap_err()),
            ("read", dest.read("part.parquet").map(|_| ()).unwrap_err()),
        ] {
            assert_eq!(
                crate::error::error_code(&err),
                Some("RIVET_DEST_CONTAINER_NOT_FOUND"),
                "{what}: {err:#}"
            );
            assert_eq!(
                crate::error::retry::classify_error(&err),
                crate::error::retry::RetryClass::Permanent,
                "{what}"
            );
        }
        assert_eq!(
            listings.lock().unwrap().len(),
            1 + 1 + 2 + 1,
            "the write and the read each asked again; the listing failed and asked again"
        );
        assert!(
            dest.remove("part.parquet").is_ok(),
            "a delete the store answers 404 is complete by opendal's contract: nothing to classify"
        );
    }

    /// The load store lists a part with its size and, but for S3, whose ETag is no MD5, the MD5 the store computed.
    #[test]
    fn a_load_store_lists_a_part_with_its_size_and_a_trusted_md5() {
        use crate::destination::gcs::{GcsStore, lists_md5};
        let (endpoint, _) = stub_store(404, 200);
        let mut config = DestinationConfig {
            destination_type: DestinationType::Gcs,
            bucket: Some("exports".into()),
            allow_anonymous: true,
            endpoint: Some(endpoint),
            ..Default::default()
        };
        let listed = GcsStore::new(&config).unwrap().list_objects("p").unwrap();
        let part = crate::destination::ObjectMeta {
            key: "p/part.parquet".into(),
            size_bytes: 5,
            content_md5: Some("bWQ1".into()),
            changed_at: Some(std::time::UNIX_EPOCH + std::time::Duration::from_hours(497_808)),
        };
        assert_eq!(listed, [part]);
        for (store, trusted) in [
            (DestinationType::Gcs, true),
            (DestinationType::Azure, true),
            (DestinationType::S3, false),
            (DestinationType::Local, false),
        ] {
            config.destination_type = store;
            assert_eq!(lists_md5(&config), trusted, "{store:?}");
        }
    }

    /// A listing walks the prefix recursively (no delimiter), under the configured prefix as it is, and hands back files only, keys relative to that prefix.
    #[test]
    fn a_listing_is_recursive_under_the_prefix_and_hands_back_relative_file_keys() {
        use crate::destination::Destination;
        let (endpoint, listings) = stub_store(404, 200);
        let dest = stub_destination(&endpoint);
        let listed = dest.list_prefix("").unwrap();
        let asked = listings.lock().unwrap().clone();
        assert_eq!(asked.len(), 1, "{asked:?}");
        assert!(
            asked[0].contains("prefix=p%2F&") || asked[0].ends_with("prefix=p%2F"),
            "the configured prefix as it is, one slash: {asked:?}"
        );
        assert!(!asked[0].contains("delimiter"), "recursive: {asked:?}");
        assert_eq!(
            listed.len(),
            1,
            "the directory entry is not an object: {listed:?}"
        );
        assert_eq!(listed[0].key, "part.parquet");
        assert_eq!(listed[0].size_bytes, 5);
        assert_eq!(listed[0].content_md5.as_deref(), Some("bWQ1"));
        let under = dest.list_prefix("dir").unwrap();
        let asked = listings.lock().unwrap().clone();
        assert!(
            asked[1].contains("prefix=p%2Fdir%2F") && !asked[1].contains("delimiter"),
            "a sub-prefix gets its slash and is walked recursively too: {asked:?}"
        );
        assert_eq!(under.len(), 1);
    }

    /// `head` answers "absent" only for a key: a bucket that does not exist is an error with its own code.
    #[test]
    fn head_refuses_a_missing_container_and_reads_a_missing_key_as_absent() {
        use crate::destination::Destination;
        let (endpoint, _) = stub_store(404, 404);
        let err = stub_destination(&endpoint)
            .head("manifest.json")
            .expect_err("a 404 listing means the bucket is absent");
        assert_eq!(
            err.to_string(),
            "gs://exports: the bucket or container does not exist (the store answered 404 to a \
             listing of it). Create it, or correct `destination.bucket`"
        );
        assert_eq!(
            crate::error::error_code(&err),
            Some("RIVET_DEST_CONTAINER_NOT_FOUND")
        );
        assert_eq!(crate::error::classify_exit(&err), 1);

        let (endpoint, listings) = stub_store(404, 200);
        let dest = stub_destination(&endpoint);
        assert_eq!(dest.head("manifest.json").unwrap(), None);
        assert_eq!(dest.head("_SUCCESS").unwrap(), None);
        let asked = listings.lock().unwrap().clone();
        assert_eq!(
            asked.len(),
            1,
            "the container is asked about once per destination: {asked:?}"
        );
        assert!(
            asked[0].contains("maxResults=1") && asked[0].contains("prefix=p%2F"),
            "the probe asks for one result under the prefix: {asked:?}"
        );

        let (endpoint, listings) = stub_store(403, 404);
        stub_destination(&endpoint)
            .head("manifest.json")
            .expect_err("a stat the store refuses is an error, never an absent key");
        assert!(
            listings.lock().unwrap().is_empty(),
            "only a 404 on the key asks about the container"
        );

        let (endpoint, _) = stub_store(404, 403);
        assert_eq!(
            stub_destination(&endpoint).head("manifest.json").unwrap(),
            None,
            "a listing the principal may not make says nothing about the bucket"
        );
    }

    /// Which listing errors mean an absent container is the backend's to say: S3's `NoSuchBucket` is `ConfigInvalid`.
    #[test]
    fn each_backend_names_the_listing_errors_of_an_absent_container() {
        use crate::destination::azure::AzureBackend;
        use crate::destination::cloud::listing_says_container_absent as absent;
        use crate::destination::s3::S3Backend;
        use opendal::ErrorKind::{ConfigInvalid, NotFound, PermissionDenied};
        assert!(absent::<GcsBackend>(Some(NotFound)));
        assert!(absent::<AzureBackend>(Some(NotFound)));
        assert!(absent::<S3Backend>(Some(NotFound)));
        assert!(absent::<S3Backend>(Some(ConfigInvalid)));
        assert!(!absent::<GcsBackend>(Some(ConfigInvalid)));
        assert!(!absent::<AzureBackend>(Some(ConfigInvalid)));
        assert!(!absent::<S3Backend>(Some(PermissionDenied)));
        assert!(!absent::<S3Backend>(None));
    }

    /// A write is probed for an absent container when an error in its chain, or the opendal error a std-writer `io::Error` wraps, has one of the backend's absent-container kinds.
    #[test]
    fn a_failed_write_is_probed_by_the_backends_absent_container_kinds() {
        use crate::destination::azure::AzureBackend;
        use crate::destination::cloud::write_error_may_mean_absent_container as probed;
        use crate::destination::s3::S3Backend;
        use opendal::ErrorKind::{ConfigInvalid, NotFound, PermissionDenied};
        let op = |k| anyhow::Error::uncoded(opendal::Error::new(k, "write")).context("upload");
        let wrapped = |k| {
            anyhow::Error::uncoded(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                opendal::Error::new(k, "write"),
            ))
        };
        assert!(
            probed::<S3Backend>(&op(ConfigInvalid)),
            "S3 NoSuchBucket on a one-shot PUT"
        );
        assert!(
            probed::<S3Backend>(&wrapped(ConfigInvalid)),
            "S3 NoSuchBucket on a streamed part"
        );
        assert!(probed::<GcsBackend>(&op(NotFound)));
        assert!(probed::<AzureBackend>(&wrapped(NotFound)));
        assert!(!probed::<GcsBackend>(&op(ConfigInvalid)));
        assert!(!probed::<AzureBackend>(&wrapped(PermissionDenied)));
        let local = anyhow::Error::uncoded(std::io::Error::from(std::io::ErrorKind::NotFound));
        assert!(
            !probed::<GcsBackend>(&local),
            "a missing LOCAL part file is not a store answer"
        );
    }
}

#[cfg(test)]
mod error_code_tests {
    use crate::destination::cloud;

    #[test]
    fn a_runtime_the_os_refuses_is_reported_by_code() {
        let err = cloud::io_runtime_unavailable(std::io::Error::other(
            "Resource temporarily unavailable",
        ));
        crate::error::assert_coded(&err, "RIVET_DEST_IO_RUNTIME_UNAVAILABLE", 1);
    }
}
