//! Classification of an error for retry: transient or permanent, reconnect needed, extra delay.

/// How an error may be retried.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryClass {
    /// Fatal error: retrying will not help (auth failure, bad SQL, etc.).
    Permanent,
    /// Worth another attempt. Carries advice for the caller.
    Transient {
        /// If true, the existing source connection is suspect and the caller must open a fresh one before retrying.
        needs_reconnect: bool,
        /// Extra delay (ms) on top of the exponential backoff, for capacity and rate-limit errors.
        extra_delay_ms: u64,
    },
}

impl RetryClass {
    pub fn is_transient(self) -> bool {
        matches!(self, RetryClass::Transient { .. })
    }

    pub fn needs_reconnect(self) -> bool {
        matches!(
            self,
            RetryClass::Transient {
                needs_reconnect: true,
                ..
            }
        )
    }

    pub fn extra_delay_ms(self) -> u64 {
        match self {
            RetryClass::Transient { extra_delay_ms, .. } => extra_delay_ms,
            RetryClass::Permanent => 0,
        }
    }
}

pub const PERMANENT: RetryClass = RetryClass::Permanent;
pub const TRANSIENT_RECONNECT: RetryClass = RetryClass::Transient {
    needs_reconnect: true,
    extra_delay_ms: 0,
};
const TRANSIENT_SAME_CONN: RetryClass = RetryClass::Transient {
    needs_reconnect: false,
    extra_delay_ms: 0,
};
fn transient(needs_reconnect: bool, extra_delay_ms: u64) -> RetryClass {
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
pub(crate) fn classify_io_kind(kind: std::io::ErrorKind) -> Option<RetryClass> {
    use std::io::ErrorKind::*;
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
fn classify_wire_io(err: &(dyn std::error::Error + 'static)) -> Option<RetryClass> {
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

/// The `io::ErrorKind` one link of an error chain gives for its socket, as each driver keeps it.
pub(crate) fn socket_kind(e: &(dyn std::error::Error + 'static)) -> Option<std::io::ErrorKind> {
    use mysql::error::DriverError;
    if let Some(io) = e.downcast_ref::<std::io::Error>() {
        return Some(io.kind());
    }
    if let Some(tiberius::error::Error::Io { kind, .. }) = e.downcast_ref() {
        return Some(*kind);
    }
    if let Some(mongo) = e.downcast_ref::<mongodb::error::Error>()
        && let mongodb::error::ErrorKind::Io(io) = &*mongo.kind
    {
        return Some(io.kind());
    }
    let my = e.downcast_ref::<mysql::Error>()?;
    if let mysql::Error::IoError(io) = my {
        return Some(io.kind());
    }
    if let mysql::Error::DriverError(DriverError::CouldNotConnect(Some((_, _, kind)))) = my {
        return Some(*kind);
    }
    matches!(
        my,
        mysql::Error::DriverError(DriverError::ConnectTimeout | DriverError::Timeout)
    )
    .then_some(std::io::ErrorKind::TimedOut)
}

/// Whether the socket under `err` says nothing listens at the address or no route leads to it.
pub fn is_address_dead(err: &anyhow::Error) -> bool {
    use std::io::ErrorKind::{ConnectionRefused, HostUnreachable, NetworkUnreachable};
    err.chain()
        .find_map(socket_kind)
        .is_some_and(|k| matches!(k, ConnectionRefused | HostUnreachable | NetworkUnreachable))
}

/// The class a typed marker on the error fixes: a deterministic wait or TLS failure is permanent, a server never reached reconnects.
fn classify_marker(err: &anyhow::Error) -> Option<RetryClass> {
    if err
        .downcast_ref::<crate::error::StatementDurationTimeout>()
        .is_some()
        || err.downcast_ref::<crate::error::JobWaitTimeout>().is_some()
        || err
            .downcast_ref::<crate::error::TlsHandshakeFailed>()
            .is_some()
    {
        return Some(PERMANENT);
    }
    let target = err.downcast_ref::<crate::error::UnreachableTarget>()?;
    match target.kind() {
        crate::error::UnreachableKind::Unresolvable
            if seeded!("unresolvable-host-verdict-dropped", false, true) =>
        {
            Some(TRANSIENT_RECONNECT)
        }
        crate::error::UnreachableKind::Unresolvable => None,
        crate::error::UnreachableKind::Refused | crate::error::UnreachableKind::NoAnswer => {
            Some(TRANSIENT_RECONNECT)
        }
    }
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
    match err.chain().find_map(classify_link) {
        Some(class) => class,
        None if seeded_words_say_retry!(err) => TRANSIENT_RECONNECT,
        None => PERMANENT,
    }
}

/// [`classify_error`] for a driver's error on its own, before it is wrapped.
pub fn classify_driver(err: &(dyn std::error::Error + 'static)) -> RetryClass {
    std::iter::successors(Some(err), |e| e.source())
        .find_map(classify_link)
        .unwrap_or(PERMANENT)
}

/// The class one link of an error chain fixes by its type; `None` for a link that is no driver's, store's or socket's error.
fn classify_link(e: &(dyn std::error::Error + 'static)) -> Option<RetryClass> {
    if let Some(pg) = e.downcast_ref::<postgres::Error>() {
        return classify_pg_error(pg);
    }
    if let Some(my) = e.downcast_ref::<mysql::Error>() {
        return classify_mysql_error(my);
    }
    if let Some(ms) = e.downcast_ref::<tiberius::error::Error>() {
        return classify_mssql_error(ms);
    }
    if let Some(mongo) = e.downcast_ref::<mongodb::error::Error>() {
        return classify_mongo_error(mongo);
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

/// The class of a PostgreSQL driver error: the server's SQLSTATE, else the state of its connection.
fn classify_pg_error(pg: &postgres::Error) -> Option<RetryClass> {
    if let Some(db) = pg.as_db_error() {
        return Some(classify_pg_sqlstate(db.code()));
    }
    if pg.is_closed() {
        return Some(TRANSIENT_RECONNECT);
    }
    classify_wire_io(pg)
}

/// The verdict of a server number no arm names: final, or none in a seeded build that reads the words of such an error.
fn final_number() -> Option<RetryClass> {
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

/// The class of a SQL Server error number: a deadlock victim (1205), a lock request (1222) and a wait for query memory (8645) that timed out clear on their own; any other number is final.
fn mssql_number_class(code: u32) -> Option<RetryClass> {
    match code {
        1205 | 1222 | 8645 => Some(TRANSIENT_SAME_CONN),
        _ => final_number(),
    }
}

/// The class of a SQL Server driver error: the server's own number, else the kind of the socket's error, where an unknown kind is a lost connection.
fn classify_mssql_error(err: &tiberius::error::Error) -> Option<RetryClass> {
    #[expect(clippy::wildcard_enum_match_arm)]
    match err {
        tiberius::error::Error::Server(token) => mssql_number_class(token.code()),
        tiberius::error::Error::Io { kind, .. } => seeded!(
            "connection-cut-mid-row-not-retried",
            None,
            classify_io_kind(*kind).or(Some(TRANSIENT_RECONNECT))
        ),
        _ => None,
    }
}

/// The class of an Oracle number: a lost or killed session reconnects, a session or process cap waits, a lock or resource wait that timed out and a deadlock clear on their own; any other number is final.
#[cfg(feature = "oracle")]
pub fn oracle_number_class(code: usize) -> RetryClass {
    match code {
        28 | 3113 | 3114 | 3135 | 12170 | 12535 | 12537 | 12541 | 12606 | 12608 | 12609 => {
            TRANSIENT_RECONNECT
        }
        18 | 20 | 2391 | 12516 | 12519 | 12520 => transient(true, 15_000),
        51 | 54 | 2049 | 30006 => TRANSIENT_SAME_CONN,
        60 => transient(false, 1_000),
        _ => seeded!("stop-class-number", TRANSIENT_RECONNECT, PERMANENT),
    }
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

/// Classify a Postgres SQLSTATE code (<https://www.postgresql.org/docs/current/errcodes-appendix.html>).
fn classify_pg_sqlstate(code: &postgres::error::SqlState) -> RetryClass {
    use postgres::error::SqlState;

    // Class 08: connection exception
    if code.code().starts_with("08") {
        return TRANSIENT_RECONNECT;
    }

    if *code == SqlState::ADMIN_SHUTDOWN
        || *code == SqlState::CRASH_SHUTDOWN
        || *code == SqlState::CANNOT_CONNECT_NOW
    {
        return transient(true, 15_000);
    }

    if *code == SqlState::TOO_MANY_CONNECTIONS {
        return transient(true, 15_000);
    }

    if *code == SqlState::T_R_SERIALIZATION_FAILURE {
        return transient(false, 1_000);
    }
    if *code == SqlState::T_R_DEADLOCK_DETECTED {
        return transient(false, 1_000);
    }

    if *code == SqlState::LOCK_NOT_AVAILABLE {
        return TRANSIENT_SAME_CONN;
    }

    if *code == SqlState::QUERY_CANCELED {
        return PERMANENT;
    }

    // Class 53: insufficient resources
    if code.code().starts_with("53") {
        return transient(false, 5_000);
    }

    // Class 28: invalid authorization
    if code.code().starts_with("28") {
        return PERMANENT;
    }

    // Class 42: syntax error or access rule violation
    if code.code().starts_with("42") {
        return PERMANENT;
    }

    PERMANENT
}

/// Is `err` the source refusing to convert a value to a column's type, by the server's own code or what a coded stop kept of it?
pub fn is_value_conversion(err: &anyhow::Error) -> bool {
    err.chain().any(refuses_a_value)
}

/// Whether one link of an error chain is a server's refusal to convert a value.
fn refuses_a_value(e: &(dyn std::error::Error + 'static)) -> bool {
    use postgres::error::SqlState;
    if let Some(coded) = e.downcast_ref::<crate::error::CodedError>() {
        return coded.refuses_value();
    }
    if let Some(pg) = e.downcast_ref::<postgres::Error>() {
        return pg.code().is_some_and(|code| {
            [
                SqlState::INVALID_TEXT_REPRESENTATION,
                SqlState::INVALID_DATETIME_FORMAT,
                SqlState::DATETIME_FIELD_OVERFLOW,
                SqlState::NUMERIC_VALUE_OUT_OF_RANGE,
            ]
            .contains(code)
        });
    }
    e.downcast_ref::<tiberius::error::Error>()
        .and_then(tiberius::error::Error::code)
        .is_some_and(mssql_refuses_a_value)
}

/// Whether a SQL Server number refuses a value: 8114 (data type), 245 (value), 241 (date or time), 8115 (overflow).
fn mssql_refuses_a_value(code: u32) -> bool {
    matches!(code, 241 | 245 | 8114 | 8115)
}

/// Whether an Oracle number refuses a value: ORA-01722 (number), ORA-01858 and ORA-01861 (date format), ORA-01841 (year).
#[cfg(feature = "oracle")]
pub fn oracle_refuses_a_value(code: usize) -> bool {
    matches!(code, 1722 | 1841 | 1858 | 1861)
}

/// Classify a MySQL error by numeric code (<https://dev.mysql.com/doc/mysql-errors/8.0/en/server-error-reference.html>), else by the state of its connection.
fn classify_mysql_error(err: &mysql::Error) -> Option<RetryClass> {
    #[expect(clippy::wildcard_enum_match_arm)]
    match err {
        mysql::Error::MySqlError(me) => match me.code {
            // ER_LOCK_DEADLOCK
            1213 => Some(transient(false, 1_000)),
            // ER_LOCK_WAIT_TIMEOUT
            1205 => Some(TRANSIENT_SAME_CONN),
            // ER_CON_COUNT_ERROR, ER_SERVER_SHUTDOWN
            1040 | 1053 => Some(transient(true, 15_000)),
            // ER_NET_READ_ERROR .. ER_NET_WRITE_INTERRUPTED, ER_CLIENT_INTERACTION_TIMEOUT
            1158..=1161 | 4031 => Some(TRANSIENT_RECONNECT),
            _ => final_number(),
        },
        mysql::Error::IoError(_) => Some(TRANSIENT_RECONNECT),
        mysql::Error::CodecError(codec) => classify_wire_io(codec),
        mysql::Error::DriverError(_) => {
            socket_kind(err).map(|kind| classify_io_kind(kind).unwrap_or(TRANSIENT_RECONNECT))
        }
        _ => None,
    }
}

/// Classify a MongoDB driver error by its kind and the retryable-read command codes of the MongoDB spec.
fn classify_mongo_error(err: &mongodb::error::Error) -> Option<RetryClass> {
    use mongodb::error::ErrorKind;
    const RETRYABLE_READ_CODES: &[i32] = &[
        6,     // HostUnreachable
        7,     // HostNotFound
        89,    // NetworkTimeout
        91,    // ShutdownInProgress
        134,   // ReadConcernMajorityNotAvailableYet
        189,   // PrimarySteppedDown
        262,   // ExceededTimeLimit
        9001,  // SocketException
        10107, // NotWritablePrimary
        11600, // InterruptedAtShutdown
        11602, // InterruptedDueToReplStateChange
        13435, // NotPrimaryNoSecondaryOk
        13436, // NotPrimaryOrSecondary
    ];
    #[expect(clippy::wildcard_enum_match_arm)]
    match &*err.kind {
        ErrorKind::Io(_) | ErrorKind::DnsResolve { .. } => Some(TRANSIENT_RECONNECT),
        ErrorKind::ServerSelection { .. } => Some(TRANSIENT_RECONNECT),
        ErrorKind::ConnectionPoolCleared { .. } => Some(TRANSIENT_RECONNECT),
        ErrorKind::InvalidResponse { .. } => seeded!(
            "connection-cut-mid-row-not-retried",
            None,
            Some(TRANSIENT_RECONNECT)
        ),
        ErrorKind::Command(ce) if RETRYABLE_READ_CODES.contains(&ce.code) => {
            Some(TRANSIENT_RECONNECT)
        }
        // LockTimeout
        ErrorKind::Command(ce) if ce.code == 24 => Some(TRANSIENT_SAME_CONN),
        ErrorKind::Authentication { .. } => Some(PERMANENT),
        _ => None,
    }
}

/// Is this error worth another attempt at all?
pub fn is_transient(err: &anyhow::Error) -> bool {
    classify_error(err).is_transient()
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

    /// A SQL Server error is classed by the server's number or the socket's kind; a socket kind std does not name is a lost connection.
    #[test]
    fn a_sql_server_driver_error_is_classed_by_its_type() {
        use std::io::ErrorKind as K;
        use tiberius::error::Error as E;
        let io = |kind| E::Io {
            kind,
            message: "x".to_string(),
        };
        for kind in [
            K::ConnectionReset,
            K::UnexpectedEof,
            K::BrokenPipe,
            K::Other,
        ] {
            let err = anyhow::Error::uncoded(io(kind));
            assert_eq!(classify_error(&err), TRANSIENT_RECONNECT, "{kind:?}");
            assert_eq!(classify_driver(&io(kind)), TRANSIENT_RECONNECT, "{kind:?}");
        }
        for refused in [
            io(K::InvalidData),
            E::Tls("connection reset".to_string()),
            E::Protocol("timed out".into()),
            E::Conversion("deadlock".into()),
        ] {
            assert_eq!(classify_driver(&refused), PERMANENT, "{refused}");
        }
    }

    /// Each SQL Server number maps to its class by number, and one the table does not list is final.
    #[test]
    fn each_mssql_number_maps_to_its_class() {
        for code in [1205, 1222, 8645] {
            let class = mssql_number_class(code);
            assert_eq!(class, Some(TRANSIENT_SAME_CONN), "{code}");
        }
        for code in [
            0, 1, 102, 156, 206, 207, 208, 229, 230, 231, 1204, 1223, 4060, 18456,
        ] {
            assert_eq!(mssql_number_class(code), Some(PERMANENT), "{code}");
        }
    }

    /// A PostgreSQL driver error is told by the server's SQLSTATE, and one without it by its closed connection.
    #[test]
    fn a_pg_driver_error_is_told_by_its_sqlstate_or_its_closed_connection() {
        use crate::test_stub::pg_wire::{Answer, answering_server, recording_server};
        let met = |url: String, reads: usize| {
            let mut client = postgres::Client::connect(&url, postgres::NoTls).expect("connected");
            let mut last = None;
            for _ in 0..reads {
                last = client.query("SELECT 1", &[]).err();
            }
            classify_error(&anyhow::Error::uncoded(last.expect("the read fails")))
        };
        let (deadlock, _queries) = answering_server(Answer::Error("40P01"));
        assert_eq!(met(deadlock, 1), transient(false, 1_000));
        let (gone, _queries) = recording_server();
        assert_eq!(met(gone, 2), TRANSIENT_RECONNECT);
    }

    /// A MongoDB lock wait that timed out keeps the connection; another command number is final.
    #[test]
    fn a_mongo_lock_timeout_waits_on_the_same_connection() {
        let met = |code: i32| {
            let refused = serde_json::from_value(serde_json::json!({ "code": code }));
            let refused = mongodb::error::ErrorKind::Command(refused.expect("a command error"));
            classify_error(&anyhow::Error::uncoded(mongodb::error::Error::from(
                refused,
            )))
        };
        assert_eq!(met(24), TRANSIENT_SAME_CONN);
        assert_eq!(met(26), PERMANENT);
    }

    /// Each Oracle number maps to its class by number, and one the table does not list is final.
    #[cfg(feature = "oracle")]
    #[test]
    fn each_oracle_number_maps_to_its_class() {
        for code in [
            28, 3113, 3114, 3135, 12170, 12535, 12537, 12541, 12606, 12608, 12609,
        ] {
            assert_eq!(oracle_number_class(code), TRANSIENT_RECONNECT, "{code}");
        }
        for code in [18, 20, 2391, 12516, 12519, 12520] {
            assert_eq!(oracle_number_class(code), transient(true, 15_000), "{code}");
        }
        for code in [51, 54, 2049, 30006] {
            assert_eq!(oracle_number_class(code), TRANSIENT_SAME_CONN, "{code}");
        }
        assert_eq!(oracle_number_class(60), transient(false, 1_000));
        for code in [
            0, 1, 900, 903, 904, 923, 933, 936, 942, 943, 1013, 1017, 1031, 1555, 12514,
        ] {
            assert_eq!(oracle_number_class(code), PERMANENT, "{code}");
        }
    }

    /// A MySQL connect that found no server is classed by the socket's kind the driver kept.
    #[test]
    fn a_mysql_dial_failure_is_classed_by_the_kind_the_driver_kept() {
        use mysql::error::DriverError as D;
        use std::io::ErrorKind as K;
        let class = |e| classify_error(&anyhow::Error::uncoded(mysql::Error::DriverError(e)));
        let dial = |kind| D::CouldNotConnect(Some(("db:3306".into(), "x".into(), kind)));
        for kind in [K::ConnectionRefused, K::TimedOut, K::Other] {
            assert_eq!(class(dial(kind)), TRANSIENT_RECONNECT, "{kind:?}");
        }
        assert_eq!(class(D::ConnectTimeout), TRANSIENT_RECONNECT);
        assert_eq!(class(D::Timeout), TRANSIENT_RECONNECT);
        for refused in [
            dial(K::InvalidInput),
            D::CouldNotConnect(None),
            D::TlsNotSupported,
            D::PacketOutOfSync,
        ] {
            assert_eq!(class(refused), PERMANENT);
        }
    }

    /// An address is dead when the socket's kind says so, on every driver that keeps one, and not when a live peer cut the connection.
    #[test]
    fn a_dead_address_is_told_by_the_kind_of_the_socket() {
        use std::io::ErrorKind as K;
        let bare = |kind| anyhow::Error::uncoded(std::io::Error::from(kind));
        let mssql = |kind| {
            anyhow::Error::uncoded(tiberius::error::Error::Io {
                kind,
                message: String::new(),
            })
        };
        let mongo =
            |kind| anyhow::Error::uncoded(mongodb::error::Error::from(std::io::Error::from(kind)));
        let mysql = |kind: K| anyhow::Error::uncoded(mysql::Error::IoError(kind.into()));
        for kind in [
            K::ConnectionRefused,
            K::HostUnreachable,
            K::NetworkUnreachable,
        ] {
            for err in [bare(kind), mssql(kind), mongo(kind), mysql(kind)] {
                assert!(is_address_dead(&err), "{err:#}");
            }
        }
        for kind in [K::ConnectionReset, K::BrokenPipe, K::TimedOut] {
            for err in [bare(kind), mssql(kind), mongo(kind), mysql(kind)] {
                assert!(!is_address_dead(&err), "{err:#}");
            }
        }
        assert!(!is_address_dead(&test_anyhow!("connection refused")));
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

    /// A value-conversion refusal is recognised by the server's number, and a stop built over it still tells.
    #[test]
    fn a_value_conversion_is_recognised_by_its_number() {
        for code in [241, 245, 8114, 8115] {
            assert!(mssql_refuses_a_value(code), "{code}");
        }
        for code in [208, 242, 8113, 82450] {
            assert!(!mssql_refuses_a_value(code), "{code}");
        }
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

    /// Each Oracle number that refuses a value is told, and its neighbours are not.
    #[cfg(feature = "oracle")]
    #[test]
    fn an_oracle_value_conversion_is_recognised_by_its_number() {
        for code in [1722, 1841, 1858, 1861] {
            assert!(oracle_refuses_a_value(code), "{code}");
        }
        for code in [942, 1721, 1840, 1860] {
            assert!(!oracle_refuses_a_value(code), "{code}");
        }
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

    use super::*;

    /// 55P03 lock_timeout and 40P01 deadlock are transient, 57014 statement_timeout is permanent.
    #[test]
    fn pg_sqlstate_lock_timeout_transient_but_statement_timeout_permanent() {
        use postgres::error::SqlState;
        assert_eq!(
            classify_pg_sqlstate(&SqlState::LOCK_NOT_AVAILABLE),
            TRANSIENT_SAME_CONN,
            "PG 55P03 lock_timeout must stay retryable"
        );
        assert_eq!(
            classify_pg_sqlstate(&SqlState::QUERY_CANCELED),
            PERMANENT,
            "PG 57014 statement_timeout must not be retried"
        );
        assert!(
            classify_pg_sqlstate(&SqlState::T_R_DEADLOCK_DETECTED).is_transient(),
            "PG 40P01 deadlock must stay retryable"
        );
    }

    /// MySQL ER_QUERY_TIMEOUT (3024) is permanent by its code, whatever its message says.
    #[test]
    fn test_mysql_query_timeout_code_3024_is_permanent() {
        let err = mysql::Error::MySqlError(mysql::error::MySqlError {
            state: "HY000".to_string(),
            message: "Query interrupted: timed out".to_string(),
            code: 3024,
        });
        let c = classify_error(&anyhow::Error::uncoded(err));
        assert_eq!(
            c, PERMANENT,
            "MySQL ER_QUERY_TIMEOUT (3024) is a deterministic duration timeout — must be permanent regardless of message wording"
        );
    }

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
    }

    #[test]
    fn a_typed_drift_stop_is_never_retried_even_if_its_text_says_dns() {
        let err: anyhow::Error = crate::error::coded(
            crate::error::codes::RUN_SCHEMA_DRIFT,
            "schema drift detected for export 'dns_records': column added",
        );
        assert!(!classify_error(&err).is_transient());
    }

    /// Each server-shutdown SQLSTATE reconnects after the long delay, on its own.
    #[test]
    fn each_pg_shutdown_sqlstate_reconnects_after_a_delay() {
        use postgres::error::SqlState;
        for code in [
            SqlState::ADMIN_SHUTDOWN,
            SqlState::CRASH_SHUTDOWN,
            SqlState::CANNOT_CONNECT_NOW,
        ] {
            assert_eq!(
                classify_pg_sqlstate(&code),
                transient(true, 15_000),
                "{code:?}"
            );
        }
    }

    /// Each MySQL server code maps to its class by code, whatever the message says.
    #[test]
    fn each_mysql_code_maps_to_its_class() {
        let class = |code: u16| {
            classify_mysql_error(&mysql::Error::MySqlError(mysql::error::MySqlError {
                state: "HY000".to_string(),
                message: "x".to_string(),
                code,
            }))
        };
        assert_eq!(class(1213), Some(transient(false, 1_000)));
        assert_eq!(class(1205), Some(TRANSIENT_SAME_CONN));
        for code in [1040, 1053] {
            assert_eq!(class(code), Some(transient(true, 15_000)), "{code}");
        }
        for code in [
            1045, 1044, 1049, 1146, 1064, 3024, 1051, 1052, 1054, 1142, 1143,
        ] {
            assert_eq!(class(code), Some(PERMANENT), "{code}");
        }
        for code in [1158, 1159, 1160, 1161, 4031] {
            assert_eq!(class(code), Some(TRANSIENT_RECONNECT), "{code}");
        }
        for code in [1157, 1162, 9999] {
            assert_eq!(class(code), Some(PERMANENT), "{code}");
        }
    }

    /// A permanent MySQL number exits 1 whatever transient word the object it quotes holds.
    #[test]
    fn a_permanent_mysql_number_exits_1_whatever_the_name_it_quotes_holds() {
        for (code, message) in [
            (1054, "Unknown column 'login_timeout' in 'field list'"),
            (1054, "Unknown column 'dns_cache' in 'field list'"),
            (1051, "Unknown table 'login_timeouts'"),
            (1052, "Column 'deadlock_flag' in field list is ambiguous"),
            (
                1142,
                "SELECT command denied to user 'dns_user'@'h' for table 'login_timeouts'",
            ),
            (
                1143,
                "SELECT command denied to user 'u'@'h' for column 'deadlock_flag' in table 't'",
            ),
        ] {
            let inner =
                anyhow::Error::uncoded(mysql::Error::MySqlError(mysql::error::MySqlError {
                    state: "42S22".to_string(),
                    message: message.to_string(),
                    code,
                }));
            let out = crate::error::recoded(
                &inner,
                crate::error::codes::SOURCE_QUERY_FAILED,
                "export 'o': the read stopped",
            );
            assert_eq!(
                crate::error::classify_exit(&out),
                1,
                "mysql {code}: {out:#}"
            );
        }
    }

    /// A MySQL number rivet does not type is decided exactly as before.
    #[test]
    fn a_mysql_number_that_is_not_typed_is_decided_as_before() {
        for (code, message, exit) in [
            (1062, "Duplicate entry 'a' for key 'k'", 1),
            (1062, "Duplicate entry 'dns_cache' for key 'k'", 1),
            (1213, "Deadlock found when trying to get lock", 2),
            (1053, "Server shutdown in progress", 2),
        ] {
            let inner =
                anyhow::Error::uncoded(mysql::Error::MySqlError(mysql::error::MySqlError {
                    state: "HY000".to_string(),
                    message: message.to_string(),
                    code,
                }));
            let out = crate::error::recoded(
                &inner,
                crate::error::codes::SOURCE_QUERY_FAILED,
                "export 'o': the read stopped",
            );
            assert_eq!(
                crate::error::classify_exit(&out),
                exit,
                "mysql {code}: {message}"
            );
        }
    }

    /// Only 57014 is the duration cancel; a resource SQLSTATE past it keeps its own class.
    #[test]
    fn only_query_canceled_is_permanent_among_late_pg_states() {
        use postgres::error::SqlState;
        assert_eq!(classify_pg_sqlstate(&SqlState::QUERY_CANCELED), PERMANENT);
        assert_eq!(
            classify_pg_sqlstate(&SqlState::DISK_FULL),
            transient(false, 5_000)
        );
        for code in [SqlState::CONNECTION_EXCEPTION, SqlState::CONNECTION_FAILURE] {
            assert_eq!(classify_pg_sqlstate(&code), TRANSIENT_RECONNECT, "{code:?}");
        }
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

    /// A connection lost while a packet is half read is retried; every other codec error keeps its class.
    #[test]
    fn mysql_codec_errors_keep_their_class_except_a_connection_lost_mid_packet() {
        use mysql_common::proto::codec::error::PacketCodecError;
        use std::io::{Error as E, ErrorKind as K};
        let full = |e: mysql::Error| classify_error(&anyhow::Error::uncoded(e));
        let codec = mysql::Error::CodecError;
        let cut = E::other("bytes remaining on stream");
        assert_eq!(full(codec(PacketCodecError::Io(cut))), TRANSIENT_RECONNECT);
        assert_eq!(
            full(codec(PacketCodecError::Io(E::from(K::ConnectionReset)))),
            TRANSIENT_RECONNECT
        );
        for kept in [
            codec(PacketCodecError::Io(E::from(K::InvalidData))),
            codec(PacketCodecError::PacketTooLarge),
            codec(PacketCodecError::PacketsOutOfSync),
            codec(PacketCodecError::BadCompressedPacketHeader),
        ] {
            assert_eq!(full(kept), PERMANENT);
        }
        for io in [K::ConnectionReset, K::InvalidData] {
            assert_eq!(
                full(mysql::Error::IoError(E::from(io))),
                TRANSIENT_RECONNECT
            );
        }
    }

    /// The error the driver builds from a reply cut inside its document is retried on a fresh connection; a document that does not decode is not.
    #[test]
    fn a_mongo_reply_cut_inside_its_document_is_retried_and_an_undecodable_one_is_not() {
        use mongodb::bson::{RawDocument, doc, from_document};
        let whole = mongodb::bson::to_vec(&doc! { "ok": 1.0 }).unwrap();
        let cut = RawDocument::from_bytes(&whole[..whole.len() - 2]).unwrap_err();
        let cut = mongodb::error::Error::from(cut);
        assert_eq!(
            classify_error(&anyhow::Error::uncoded(cut)),
            TRANSIENT_RECONNECT
        );
        let undecodable = from_document::<Vec<i32>>(doc! { "a": 1 }).unwrap_err();
        let undecodable = mongodb::error::Error::from(undecodable);
        assert_eq!(
            classify_error(&anyhow::Error::uncoded(undecodable)),
            PERMANENT
        );
    }

    /// Each typed marker alone is permanent, so no operand of the marker chain can be dropped.
    #[test]
    fn each_typed_permanent_marker_alone_is_permanent_through_the_marker_seam() {
        use crate::error::{JobWaitTimeout, StatementDurationTimeout, TlsHandshakeFailed, codes};
        let markers = [
            anyhow::Error::uncoded(StatementDurationTimeout::postgres(10)),
            anyhow::Error::uncoded(JobWaitTimeout::bigquery("job_1", 900)),
            test_anyhow!("handshake").context(TlsHandshakeFailed::new(
                "tls failed".to_string(),
                codes::SOURCE_CONNECT_FAILED,
            )),
        ];
        for marker in &markers {
            assert_eq!(classify_marker(marker), Some(PERMANENT), "{marker:#}");
        }
        assert_eq!(classify_marker(&test_anyhow!("plain")), None);
    }
}
