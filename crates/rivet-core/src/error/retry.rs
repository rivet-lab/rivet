//! Classification of an error for retry: transient or permanent, reconnect needed, extra delay.

use anyhow::Driver;
pub use anyhow::RetryClass;

pub const PERMANENT: RetryClass = RetryClass::Permanent;
pub const TRANSIENT_RECONNECT: RetryClass = RetryClass::Transient {
    needs_reconnect: true,
    extra_delay_ms: 0,
};
pub const TRANSIENT_SAME_CONN: RetryClass = RetryClass::Transient {
    needs_reconnect: false,
    extra_delay_ms: 0,
};
pub fn transient(needs_reconnect: bool, extra_delay_ms: u64) -> RetryClass {
    RetryClass::Transient {
        needs_reconnect,
        extra_delay_ms,
    }
}

/// One failed attempt and its budget; `attempt` is zero-based, so `attempt == max_retries` is the last permitted one.
pub struct Attempt<'a> {
    /// Zero-based index of the attempt that just failed.
    pub attempt: u32,
    /// Budget from the tuning profile.
    pub max_retries: u32,
    /// The failure being judged.
    pub error: &'a anyhow::Error,
}

/// Should another attempt be made: budget left and an error that can recover.
pub fn should_retry(a: Attempt<'_>) -> bool {
    a.attempt < a.max_retries && classify_error(a.error).is_transient()
}

/// The retry class an `io::ErrorKind` proves; `None` when the kind names no known failure.
pub fn classify_io_kind(kind: std::io::ErrorKind) -> Option<RetryClass> {
    use std::io::ErrorKind::{
        AlreadyExists, BrokenPipe, ConnectionAborted, ConnectionRefused, ConnectionReset,
        DirectoryNotEmpty, FileTooLarge, HostUnreachable, Interrupted, InvalidData,
        InvalidFilename, InvalidInput, IsADirectory, NetworkDown, NetworkUnreachable,
        NotADirectory, NotConnected, NotFound, PermissionDenied, ReadOnlyFilesystem, StorageFull,
        TimedOut, UnexpectedEof, Unsupported, WouldBlock,
    };
    #[expect(clippy::wildcard_enum_match_arm)]
    match kind {
        ConnectionReset | ConnectionAborted | ConnectionRefused | NotConnected | BrokenPipe
        | HostUnreachable | NetworkUnreachable | NetworkDown | TimedOut | UnexpectedEof
        | Interrupted | WouldBlock => Some(TRANSIENT_RECONNECT),
        NotFound | PermissionDenied | AlreadyExists | NotADirectory | IsADirectory
        | DirectoryNotEmpty | ReadOnlyFilesystem | StorageFull | FileTooLarge | InvalidInput
        | InvalidData | InvalidFilename | Unsupported => {
            seeded!(
                "io-error-classified-by-its-path-text",
                None,
                Some(PERMANENT)
            )
        }
        _ => None,
    }
}

/// A driver error that wraps the socket's `io::Error`: the kind decides, and a kind the table leaves open is a lost connection.
pub fn classify_wire_io(err: &(dyn std::error::Error + 'static)) -> Option<RetryClass> {
    err.source()
        .and_then(|source| source.downcast_ref::<std::io::Error>())
        .and_then(|io| {
            classify_io_kind(io.kind()).or(seeded!(
                "connection-cut-mid-row-not-retried",
                None,
                Some(TRANSIENT_RECONNECT)
            ))
        })
}

/// The `io::ErrorKind` one link of an error chain gives for its socket: std's own, or the one `driver` keeps.
pub(crate) fn socket_kind(
    driver: &Driver,
    e: &(dyn std::error::Error + 'static),
) -> Option<std::io::ErrorKind> {
    e.downcast_ref::<std::io::Error>()
        .map(std::io::Error::kind)
        .or_else(|| (driver.socket)(e))
}

/// The class a typed marker on the error fixes: a deterministic wait is permanent, a failed connect follows its cause.
fn classify_marker(err: &anyhow::Error) -> Option<RetryClass> {
    if err
        .downcast_ref::<crate::error::StatementDurationTimeout>()
        .is_some()
        || err.downcast_ref::<crate::error::JobWaitTimeout>().is_some()
    {
        return Some(PERMANENT);
    }
    crate::error::connect_failure(err).map(crate::error::ConnectFailed::retry)
}

/// The retry class of an error by its types and numbers alone: what a stop kept of its cause, a typed marker, then the first driver, store or socket error in the chain; an error that carries none is permanent.
pub fn classify_error(err: &anyhow::Error) -> RetryClass {
    if seeded!("stop-class", false, true)
        && let Some(kept) = crate::error::kept_verdict(err)
    {
        return kept;
    }
    if crate::error::stop_class(err).is_some() {
        return PERMANENT;
    }
    if let Some(class) = classify_marker(err) {
        return class;
    }
    let driver = crate::error::driver_of(err);
    match err.chain().find_map(|e| classify_link(driver, e)) {
        Some(class) => class,
        None if seeded_words_say_retry!(err) => TRANSIENT_RECONNECT,
        None => PERMANENT,
    }
}

/// [`classify_error`] for an error of `driver` on its own, before it is wrapped.
pub fn classify_driver(driver: &Driver, err: &(dyn std::error::Error + 'static)) -> RetryClass {
    std::iter::successors(Some(err), |e| e.source())
        .find_map(|e| classify_link(driver, e))
        .unwrap_or(PERMANENT)
}

/// The class one link of an error chain fixes by its type, as `driver` or the store, HTTP and socket types tell it; `None` for any other link.
fn classify_link(driver: &Driver, e: &(dyn std::error::Error + 'static)) -> Option<RetryClass> {
    if let Some(class) = (driver.retry)(e) {
        return Some(class);
    }
    if let Some(store) = opendal_error(e) {
        return seeded!(
            "missing-container-retried-as-timeout",
            None,
            Some(classify_opendal(store))
        );
    }
    if e.downcast_ref::<reqwest::Error>()
        .is_some_and(reqwest::Error::is_timeout)
    {
        return Some(TRANSIENT_SAME_CONN);
    }
    e.downcast_ref::<std::io::Error>()
        .and_then(|io| classify_io_kind(io.kind()))
}

/// The verdict of a server number no arm names: final, or none in a seeded build that reads the words of such an error.
pub fn final_number() -> Option<RetryClass> {
    seeded!(
        "stop-class-number",
        None,
        seeded!(
            "retry-dns-bare-substring",
            None,
            seeded!("retry-resolver-phrase-in-text-arm", None, Some(PERMANENT))
        )
    )
}

/// The opendal error one link of an error chain is, or the one an `io::Error` from opendal's std writer wraps.
pub fn opendal_error<'a>(e: &'a (dyn std::error::Error + 'static)) -> Option<&'a opendal::Error> {
    e.downcast_ref::<opendal::Error>().or_else(|| {
        e.downcast_ref::<std::io::Error>()?
            .get_ref()?
            .downcast_ref::<opendal::Error>()
    })
}

/// What an object store's typed answer says about the operator's setup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreVerdict {
    /// The store refused the credential or its rights.
    Denied,
    /// The store does not hold what was asked for.
    NotFound,
}

/// The setup verdict of the first object-store error in the chain that carries one; `None` when it names neither.
pub fn store_verdict(err: &anyhow::Error) -> Option<StoreVerdict> {
    let e = err.chain().find_map(opendal_error)?;
    if e.kind() == opendal::ErrorKind::PermissionDenied {
        Some(StoreVerdict::Denied)
    } else if e.kind() == opendal::ErrorKind::NotFound {
        Some(StoreVerdict::NotFound)
    } else {
        None
    }
}

/// Whether a coded stop from the credential loader sits in an opendal error's source chain.
fn carries_coded_stop(e: &opendal::Error) -> bool {
    let mut cur = std::error::Error::source(e);
    while let Some(c) = cur {
        if c.is::<crate::error::CodedError>() {
            return true;
        }
        cur = c.source();
    }
    false
}

/// opendal's verdict on a store answer: a temporary one is a blip the destination side rides out, any other is final.
fn classify_opendal(e: &opendal::Error) -> RetryClass {
    if seeded!(
        "opendal-temporary-flag-overrides-nested-refusal",
        false,
        carries_coded_stop(e)
    ) {
        return PERMANENT;
    }
    if e.is_temporary() {
        transient(false, 500)
    } else {
        PERMANENT
    }
}

/// Is `err` the source refusing to convert a value to a column's type, by the server's own code or what a coded stop kept of it?
pub fn is_value_conversion(err: &anyhow::Error) -> bool {
    let driver = crate::error::driver_of(err);
    err.chain().any(|e| refuses_a_value(driver, e))
}

/// Whether one link of an error chain is a server's refusal to convert a value.
fn refuses_a_value(driver: &Driver, e: &(dyn std::error::Error + 'static)) -> bool {
    e.downcast_ref::<crate::error::CodedError>().map_or_else(
        || (driver.refuses_value)(e),
        crate::error::CodedError::refuses_value,
    )
}

/// Is this error worth another attempt at all?
pub fn is_transient(err: &anyhow::Error) -> bool {
    classify_error(err).is_transient()
}

/// Whether `err` is a server that did not answer for now: worth another attempt, or an object store's after the last of them.
pub fn is_outage(err: &anyhow::Error) -> bool {
    is_transient(err)
        || err.chain().find_map(opendal_error).is_some_and(|e| {
            let unanswered = [
                opendal::ErrorKind::Unexpected,
                opendal::ErrorKind::RateLimited,
            ];
            e.is_persistent() && unanswered.contains(&e.kind())
        })
}

/// The shortest wait between polls or retries of an HTTP request.
pub(crate) const POLL_MIN: std::time::Duration = std::time::Duration::from_millis(200);
/// The longest wait between polls or retries of an HTTP request.
pub(crate) const POLL_MAX: std::time::Duration = std::time::Duration::from_secs(5);

/// Consecutive transient failures (429 / 5xx / connection error) tolerated on one HTTP request before the caller gives up.
pub const MAX_TRANSIENT_RETRIES: u32 = 5;

/// Backoff for poll or retry `attempt`: exponential from [`POLL_MIN`], capped at [`POLL_MAX`].
fn poll_interval(attempt: u32) -> std::time::Duration {
    let scaled = POLL_MIN * (1u32 << attempt.min(16));
    scaled.min(POLL_MAX)
}

/// HTTP statuses worth retrying an idempotent request on: rate limiting and any server-side fault.
pub fn is_transient_status(code: u16) -> bool {
    code == 429 || (500..600).contains(&code)
}

/// Whether to wait before `attempt`: every retry backs off, the first try does not.
pub fn should_back_off(attempt: u32) -> bool {
    attempt > 0
}

/// The cap on any one wait between attempts: none in production.
#[cfg(not(any(test, feature = "testkit")))]
const WAIT_CAP: Option<std::time::Duration> = None;
/// The cap on any one wait between attempts: a millisecond in a test build.
#[cfg(any(test, feature = "testkit"))]
const WAIT_CAP: Option<std::time::Duration> = Some(std::time::Duration::from_millis(1));

/// The wait spent for a scheduled `delay` under `cap`.
fn capped(delay: std::time::Duration, cap: Option<std::time::Duration>) -> std::time::Duration {
    cap.map_or(delay, |c| delay.min(c))
}

/// The wait rivet actually spends for a scheduled `delay`; the one place a test shortens it.
pub fn spent(delay: std::time::Duration) -> std::time::Duration {
    capped(delay, WAIT_CAP)
}

/// Block the thread for the wait before poll or retry `attempt`.
pub fn wait_before(attempt: u32) {
    std::thread::sleep(spent(poll_interval(attempt)));
}

/// Await the wait before poll or retry `attempt`.
pub(crate) async fn wait_before_async(attempt: u32) {
    tokio::time::sleep(spent(poll_interval(attempt))).await;
}

#[cfg(test)]
mod tests {
    use crate::error::retry;

    /// The store's typed answer is read through the context layers; any other kind leaves the question open.
    #[test]
    fn a_store_verdict_is_the_kind_of_the_store_error() {
        use crate::error::retry::{StoreVerdict, store_verdict};
        use opendal::ErrorKind;
        let of = |kind| {
            let e = opendal::Error::new(kind, "status: 403 not found");
            store_verdict(&anyhow::Error::uncoded(e).context("probe"))
        };
        assert_eq!(of(ErrorKind::PermissionDenied), Some(StoreVerdict::Denied));
        assert_eq!(of(ErrorKind::NotFound), Some(StoreVerdict::NotFound));
        assert_eq!(of(ErrorKind::Unexpected), None);
        assert_eq!(store_verdict(&crate::test_anyhow!("not found")), None);
    }

    /// The production HTTP retry schedule, listed: the waits before attempts 0..=6, the retry count, the floor and ceiling; a unit test waits a millisecond.
    #[test]
    fn the_production_http_retry_schedule_is_these_delays() {
        use std::time::Duration;
        let ms = Duration::from_millis;
        let waits: Vec<Duration> = (0..=6)
            .map(|a| retry::capped(retry::poll_interval(a), None))
            .collect();
        assert_eq!(
            waits,
            [
                ms(200),
                ms(400),
                ms(800),
                ms(1_600),
                ms(3_200),
                ms(5_000),
                ms(5_000)
            ]
        );
        assert_eq!(retry::poll_interval(1_000), retry::POLL_MAX);
        assert!(retry::poll_interval(0) < retry::poll_interval(2));
        assert_eq!(retry::MAX_TRANSIENT_RETRIES, 5);
        assert_eq!((retry::POLL_MIN, retry::POLL_MAX), (ms(200), ms(5_000)));
        let retried: Duration = (1..=retry::MAX_TRANSIENT_RETRIES)
            .filter(|a| retry::should_back_off(*a))
            .map(|a| retry::capped(retry::poll_interval(a), None))
            .sum();
        assert_eq!(retried, ms(400 + 800 + 1_600 + 3_200 + 5_000));
        assert!(!retry::should_back_off(0));
        assert_eq!(retry::spent(retry::POLL_MAX), ms(1));
        let waited = std::time::Instant::now();
        retry::wait_before(1);
        assert!(waited.elapsed() >= ms(1), "{:?}", waited.elapsed());
        let waited = std::time::Instant::now();
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .map(|rt| rt.block_on(retry::wait_before_async(1)))
            .unwrap();
        assert!(waited.elapsed() >= ms(1), "{:?}", waited.elapsed());
    }

    /// An `io::Error` decides by its kind whatever its text says; a kind that proves nothing is permanent.
    #[test]
    fn an_io_error_kind_decides_before_its_text() {
        use std::io::{Error, ErrorKind};
        let class = |kind, text: &str| {
            classify_error(&anyhow::Error::uncoded(Error::new(kind, text.to_string())))
        };
        for kind in [
            ErrorKind::ConnectionReset,
            ErrorKind::ConnectionAborted,
            ErrorKind::ConnectionRefused,
            ErrorKind::NotConnected,
            ErrorKind::BrokenPipe,
            ErrorKind::HostUnreachable,
            ErrorKind::NetworkUnreachable,
            ErrorKind::NetworkDown,
            ErrorKind::TimedOut,
            ErrorKind::UnexpectedEof,
            ErrorKind::Interrupted,
            ErrorKind::WouldBlock,
        ] {
            assert!(class(kind, "x").is_transient(), "{kind:?}");
        }
        for kind in [
            ErrorKind::NotFound,
            ErrorKind::PermissionDenied,
            ErrorKind::NotADirectory,
        ] {
            assert!(
                !class(kind, "dns connection reset").is_transient(),
                "{kind:?}"
            );
        }
        assert!(!class(ErrorKind::Other, "connection reset by peer").is_transient());
    }

    /// A permanent error whose text holds an operator-chosen name containing `dns` is not a resolver failure.
    #[test]
    fn a_name_holding_dns_in_a_permanent_error_is_never_retried() {
        for msg in [
            "relation \"dns_log\" does not exist",
            "Unknown column 'addns' in 'field list'",
            "FUNCTION rivet.dnsrecords does not exist",
            "Cannot open database \"dns_db\" requested by the login. The login failed.",
            "export 'dns_log': the destination bucket dnsrecords refused the write",
            "schema \"dns_zones\" is not usable for this export",
            "dataset addns.events is read-only",
        ] {
            let c = classify_error(&test_anyhow!("{msg}"));
            assert_eq!(c, PERMANENT, "{msg}");
            let wrapped = test_anyhow!("{msg}").context("export 'dns_records': the read stopped");
            assert_eq!(classify_error(&wrapped), PERMANENT, "{wrapped:#}");
        }
    }

    /// A resolver's phrase quoted by a query error, as data or as an operator's name, is no failed host.
    #[test]
    fn a_resolver_phrase_in_a_query_error_is_never_retried() {
        for msg in [
            "Conversion failed when converting the varchar value 'dial tcp: lookup db.internal: no such host' to data type int.",
            "Conversion failed when converting the varchar value 'failed to lookup address information' to data type int.",
            "FUNCTION rivet.no such host does not exist",
            "'no such host' is not a recognized built-in function name.",
            "relation \"name or service not known\" does not exist",
            "Unknown column 'dns error' in 'field list'",
            "table \"name resolution\" is read-only",
        ] {
            assert_eq!(classify_error(&test_anyhow!("{msg}")), PERMANENT, "{msg}");
            let wrapped = test_anyhow!("{msg}").context("export 'orders': the read stopped");
            assert_eq!(classify_error(&wrapped), PERMANENT, "{wrapped:#}");
        }
    }

    /// The words a retry was once read from decide nothing: an error with no driver, store or socket type in its chain is permanent.
    #[test]
    fn no_word_of_an_error_decides_a_retry() {
        for msg in [
            "FATAL: sorry, too many clients already",
            "the database system is starting up",
            "MySQL server has gone away",
            "lost connection to server",
            "connection reset by peer",
            "connection refused",
            "no route to host",
            "broken pipe",
            "ssl handshake failed",
            "i/o timeout",
            "statement timed out",
            "lock wait timeout exceeded",
            "deadlock detected",
            "could not serialize access",
            "Unexpected (temporary) at write",
            "dispatch task is gone",
            "oracle: ORA-03113: end-of-file on communication channel",
            "oracle: ORA-00020: maximum number of processes (150) exceeded",
        ] {
            let bare = test_anyhow!("{msg}");
            assert_eq!(classify_error(&bare), PERMANENT, "{msg}");
            let stop = crate::error::coded(crate::error::codes::SOURCE_QUERY_FAILED, msg);
            assert_eq!(classify_error(&stop), PERMANENT, "{msg}");
        }
    }

    /// A stop keeps the verdict of the error it was built over, whatever its own words say.
    #[test]
    fn a_stop_over_a_cause_keeps_its_verdict_and_not_its_words() {
        let code = crate::error::codes::STATE_NOT_WRITABLE;
        let over = |cause: &anyhow::Error, text: &str| {
            classify_error(&crate::error::coded_over(code, text, cause))
        };
        assert_eq!(
            over(&transient_err(), "permission denied"),
            TRANSIENT_RECONNECT
        );
        assert_eq!(
            over(&permanent_err(), "connection reset by peer"),
            PERMANENT
        );
        let fixed = crate::error::coded_over(
            crate::error::codes::STATE_CURSOR_OWNER_MISMATCH,
            "the cursor is owned elsewhere",
            &transient_err(),
        );
        assert_eq!(classify_error(&fixed), PERMANENT);
    }

    /// A HTTP request that ran out of its time is retried on the same connection, by the client's own verdict.
    #[test]
    fn a_http_request_past_its_time_is_transient_by_the_clients_verdict() {
        let held = crate::test_stub::bind();
        let url = format!("http://{}", held.local_addr().unwrap());
        let err = crate::http::blocking_client(Vec::new())
            .unwrap()
            .timeout(std::time::Duration::from_millis(100))
            .build()
            .unwrap()
            .get(url)
            .send()
            .unwrap_err();
        assert_eq!(
            classify_error(&anyhow::Error::uncoded(err)),
            TRANSIENT_SAME_CONN
        );
    }

    /// A stop built over a value-conversion refusal still tells it, and a text that quotes the number tells nothing.
    #[test]
    fn a_stop_keeps_the_value_refusal_of_its_cause() {
        let code = crate::error::codes::SOURCE_QUERY_FAILED;
        let kept = crate::error::CodedError::new(code, "x").refusing_value(true);
        let kept = anyhow::Error::new(kept);
        assert!(is_value_conversion(&kept));
        let twice = crate::error::coded_over(code, "outer", &kept);
        assert!(is_value_conversion(&twice.context("export 'o'")));
        assert!(!is_value_conversion(&test_anyhow!(
            "(code: 8114, state: 5) ORA-01722: invalid number"
        )));
    }

    /// A connect retry needs both budget left and a recoverable error.
    #[test]
    fn a_connect_retry_needs_both_budget_and_a_recoverable_error() {
        assert!(
            should_retry(Attempt {
                attempt: 0,
                max_retries: 3,
                error: &transient_err()
            }),
            "budget left and a recoverable error is the whole retry case"
        );
        assert!(
            !should_retry(Attempt {
                attempt: 3,
                max_retries: 3,
                error: &transient_err()
            }),
            "attempt is zero-based, so attempt == max_retries is the LAST permitted attempt — \
             retrying from it runs max_retries + 1 times"
        );
        assert!(
            !should_retry(Attempt {
                attempt: 2,
                max_retries: 3,
                error: &permanent_err()
            }),
            "an auth failure is retried into the same wall; the operator waits out the full \
             backoff for an answer the first attempt already had"
        );
        assert!(
            !should_retry(Attempt {
                attempt: 0,
                max_retries: 0,
                error: &transient_err()
            }),
            "max_retries: 0 means exactly one attempt, recoverable or not"
        );
    }

    fn transient_err() -> anyhow::Error {
        anyhow::Error::uncoded(std::io::Error::from(std::io::ErrorKind::ConnectionReset))
    }

    fn permanent_err() -> anyhow::Error {
        test_anyhow!("permission denied for table users")
    }

    use crate::error::retry::{
        Attempt, PERMANENT, TRANSIENT_RECONNECT, TRANSIENT_SAME_CONN, classify_driver,
        classify_error, classify_marker, is_value_conversion, should_retry, socket_kind, transient,
    };
    use anyhow::Driver;

    /// The typed [`StatementDurationTimeout`] marker is permanent through anyhow context, before any text scan.
    #[test]
    fn test_statement_duration_timeout_typed_marker_is_permanent() {
        use crate::error::StatementDurationTimeout;
        let typed: anyhow::Error = StatementDurationTimeout::mssql(300).into();
        assert_eq!(
            classify_error(&typed),
            PERMANENT,
            "typed duration-timeout marker must be permanent"
        );
        let wrapped = typed.context("export 'orders': chunk 4 failed");
        assert_eq!(
            classify_error(&wrapped),
            PERMANENT,
            "typed marker must survive anyhow context wrapping"
        );
        let msg = format!("{}", StatementDurationTimeout::mssql(300));
        assert!(
            msg.contains("mode: chunked") && msg.contains("statement_timeout_s"),
            "Display must keep the actionable hint: {msg}"
        );

        let my: anyhow::Error = StatementDurationTimeout::mysql(300).into();
        assert_eq!(
            classify_error(&my),
            PERMANENT,
            "the mysql duration-timeout marker must be permanent too"
        );
        let mymsg = format!("{}", StatementDurationTimeout::mysql(300));
        assert!(
            mymsg.contains("mode: chunked")
                && mymsg.contains("chunk_size_memory_mb")
                && mymsg.contains("statement_timeout_s"),
            "the mysql Display must name the wide-table escape too: {mymsg}"
        );
    }

    /// The postgres marker rivet raises for a bounded read is permanent, coded, and names the setting.
    #[test]
    fn the_postgres_duration_timeout_marker_is_permanent_and_coded() {
        use crate::error::StatementDurationTimeout;
        let pg: anyhow::Error = StatementDurationTimeout::postgres(10).into();
        assert_eq!(classify_error(&pg), PERMANENT);
        crate::error::assert_coded(&pg, "RIVET_SOURCE_STATEMENT_TIMEOUT", 1);
        let msg = format!("{pg}");
        assert!(
            msg.starts_with("postgres: statement timeout after 10s (tuning.statement_timeout_s)"),
            "{msg}"
        );
        let asked = StatementDurationTimeout::of_a_question(pg);
        crate::error::assert_coded(&asked, "RIVET_SOURCE_STATEMENT_TIMEOUT", 1);
        let msg = format!("{asked:#}");
        assert!(
            msg.starts_with("postgres: statement timeout after 10s")
                && msg.contains("index the column")
                && !msg.contains("mode: chunked"),
            "{msg}"
        );
    }

    #[test]
    fn a_typed_drift_stop_is_never_retried_even_if_its_text_says_dns() {
        let err: anyhow::Error = crate::error::coded(
            crate::error::codes::RUN_SCHEMA_DRIFT,
            "schema drift detected for export 'dns_records': column added",
        );
        assert!(!classify_error(&err).is_transient());
    }

    /// A store's final answer is classified by opendal's verdict, not by words in its header dump: Azurite's 404 carries `keep-alive: timeout=5`.
    #[test]
    fn an_object_store_answer_is_classified_by_opendal_s_verdict_not_its_text() {
        let azurite_404 = || {
            opendal::Error::new(
                opendal::ErrorKind::NotFound,
                "AzblobError { code: \"ContainerNotFound\" }",
            )
            .with_context("response", "headers: {\"keep-alive\": \"timeout=5\"}")
        };
        let raw = anyhow::Error::uncoded(azurite_404()).context("upload");
        assert!(format!("{raw:#}").contains("timeout"), "{raw:#}");
        assert_eq!(classify_error(&raw), PERMANENT, "{raw:#}");
        let streamed = anyhow::Error::uncoded(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            azurite_404(),
        ));
        assert_eq!(classify_error(&streamed), PERMANENT, "{streamed:#}");
        let denied = anyhow::Error::uncoded(opendal::Error::new(
            opendal::ErrorKind::PermissionDenied,
            "request timeout policy",
        ));
        assert_eq!(classify_error(&denied), PERMANENT);
        let blip = anyhow::Error::uncoded(
            opendal::Error::new(opendal::ErrorKind::Unexpected, "send http request")
                .set_temporary(),
        );
        assert_eq!(classify_error(&blip), transient(false, 500));
    }

    /// Each typed marker alone is permanent, so no operand of the marker chain can be dropped.
    #[test]
    fn each_typed_permanent_marker_alone_is_permanent_through_the_marker_seam() {
        use crate::error::{JobWaitTimeout, StatementDurationTimeout};
        let markers = [
            anyhow::Error::uncoded(StatementDurationTimeout::postgres(10)),
            anyhow::Error::uncoded(JobWaitTimeout::bigquery(
                "job_1",
                900,
                crate::error::JobLeft::Cancelled,
            )),
        ];
        for marker in &markers {
            assert_eq!(classify_marker(marker), Some(PERMANENT), "{marker:#}");
        }
        assert_eq!(classify_marker(&test_anyhow!("plain")), None);
    }

    /// What a driver says of its own link is read through every wrapper, and an error of no driver is not asked.
    #[test]
    fn a_link_is_read_by_the_driver_that_raised_it() {
        use crate::error::{AbsentObject, absent_object, codes, recoded};
        static LOUD: Driver = Driver {
            retry: |e| e.is::<std::fmt::Error>().then_some(TRANSIENT_SAME_CONN),
            socket: |e| {
                e.is::<std::fmt::Error>()
                    .then_some(std::io::ErrorKind::TimedOut)
            },
            absent: |e| e.is::<std::fmt::Error>().then_some(AbsentObject::Database),
            refuses_value: |e| e.is::<std::fmt::Error>(),
            ..anyhow::NO_DRIVER
        };
        let raised = || anyhow::Error::met(&codes::SOURCE_QUERY_FAILED, &LOUD, std::fmt::Error);
        let stop = recoded(&raised(), codes::RUN_UNITS_FAILED, "page 3");
        for err in [raised(), raised().context("export 'o'"), stop] {
            assert_eq!(classify_error(&err), TRANSIENT_SAME_CONN, "{err:#}");
            assert_eq!(absent_object(&err), Some(AbsentObject::Database), "{err:#}");
            assert!(is_value_conversion(&err), "{err:#}");
        }
        assert_eq!(
            classify_driver(&LOUD, &std::fmt::Error),
            TRANSIENT_SAME_CONN
        );
        assert_eq!(
            socket_kind(&LOUD, &std::fmt::Error),
            Some(std::io::ErrorKind::TimedOut)
        );
        let unread = anyhow::Error::surfaced(&codes::SOURCE_QUERY_FAILED, std::fmt::Error);
        assert_eq!(classify_error(&unread), PERMANENT);
        assert_eq!(absent_object(&unread), None);
        assert!(!is_value_conversion(&unread));
    }
}
