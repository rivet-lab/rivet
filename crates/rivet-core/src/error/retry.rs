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

/// The retry class an `io::ErrorKind` proves; `None` leaves the decision to the text.
fn classify_io_kind(kind: std::io::ErrorKind) -> Option<RetryClass> {
    use std::io::ErrorKind::*;
    #[expect(clippy::wildcard_enum_match_arm)]
    match kind {
        ConnectionReset | ConnectionAborted | ConnectionRefused | NotConnected | BrokenPipe
        | TimedOut | UnexpectedEof | Interrupted | WouldBlock => Some(TRANSIENT_RECONNECT),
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

/// The retry class of the filesystem or socket error in the cause chain of `err`; `None` when it has none or its kind leaves the decision open.
pub fn io_class(err: &(dyn std::error::Error + 'static)) -> Option<RetryClass> {
    std::iter::successors(Some(err), |e| e.source())
        .find_map(|e| e.downcast_ref::<std::io::Error>())
        .and_then(|io| classify_io_kind(io.kind()))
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

/// The class a typed marker on the error fixes: a deterministic wait or TLS failure is permanent, a host that does not resolve reconnects.
fn classify_marker(err: &anyhow::Error) -> Option<RetryClass> {
    if err
        .downcast_ref::<super::StatementDurationTimeout>()
        .is_some()
        || err.downcast_ref::<super::JobWaitTimeout>().is_some()
        || err.downcast_ref::<super::TlsHandshakeFailed>().is_some()
    {
        return Some(PERMANENT);
    }
    let target = err.downcast_ref::<super::UnreachableTarget>()?;
    match target.kind() {
        super::UnreachableKind::Unresolvable
            if seeded!("unresolvable-host-verdict-dropped", false, true) =>
        {
            Some(TRANSIENT_RECONNECT)
        }
        super::UnreachableKind::Unresolvable
        | super::UnreachableKind::Refused
        | super::UnreachableKind::NoAnswer => None,
    }
}

/// Whether the error is a PostgreSQL or MySQL server's own reply, which no phrase in its text can turn into a host that was never reached.
pub(crate) fn is_server_reply(err: &anyhow::Error) -> bool {
    err.downcast_ref::<postgres::Error>()
        .is_some_and(|pg| pg.as_db_error().is_some())
        || err
            .downcast_ref::<mysql::Error>()
            .is_some_and(|my| matches!(my, mysql::Error::MySqlError(_)))
}

/// The retry class of an error: its typed verdict or server code first, its text only when it carries neither.
pub fn classify_error(err: &anyhow::Error) -> RetryClass {
    if seeded!("stop-class", false, true)
        && let Some(kept) = crate::error::kept_verdict(err)
    {
        return kept;
    }
    // A typed stop (drift, integrity, a non-environment code) is permanent, whatever its text says.
    if crate::error::stop_class(err).is_some() {
        return PERMANENT;
    }
    if let Some(class) = classify_marker(err) {
        return class;
    }

    // --- Postgres: check SQLSTATE via the `postgres::Error` downcasted type ---
    if let Some(pg) = err.downcast_ref::<postgres::Error>() {
        if let Some(db) = pg.as_db_error() {
            return classify_pg_sqlstate(db.code());
        }
        // Connection-level (non-DB) postgres errors → reconnect
        if pg.is_closed() {
            return TRANSIENT_RECONNECT;
        }
        if let Some(class) = classify_wire_io(pg) {
            return class;
        }
    }

    // --- MySQL: check numeric error code ---
    if let Some(result) = err
        .downcast_ref::<mysql::Error>()
        .and_then(classify_mysql_error)
    {
        return result;
    }

    // --- SQL Server: the server's own number, before any word of its text ---
    if let Some(class) = err
        .chain()
        .find_map(|e| e.downcast_ref::<tiberius::error::Error>())
        .and_then(classify_mssql_error)
    {
        return class;
    }

    // --- MongoDB: network / server-selection / retryable-read command codes ---
    if let Some(result) = err
        .downcast_ref::<mongodb::error::Error>()
        .and_then(classify_mongo_error)
    {
        return result;
    }

    // --- Object store: opendal's own verdict, before any text scan ---
    // The store's answer is final by TYPE: a 404 whose response headers happen to
    // carry `keep-alive: timeout=5` (Azurite) must not read as a timeout.
    if let Some(class) = err.chain().find_map(opendal_error).map(classify_opendal)
        && seeded!("missing-container-retried-as-timeout", false, true)
    {
        return class;
    }

    // --- A filesystem or socket error: its kind decides, before a path in the text can ---
    // The text names paths and tables an operator chose; a temp dir named `.tmprDnsA7` read
    // as a `dns` failure and turned a missing directory into a retry (exit 2 for 1).
    if let Some(class) = io_class(err.as_ref()) {
        return class;
    }

    // --- Fallback: string-based classification ---
    let msg = format!("{:#}", err).to_lowercase();

    if is_oracle_lost_session(&msg) {
        return TRANSIENT_RECONNECT;
    }

    // Auth / credential errors are never transient — fix config, not retry
    if msg.contains("loading credential")
        || msg.contains("loadcredential")
        || msg.contains("metadata.google.internal")
        || msg.contains("permission denied")
        || msg.contains("access denied")
        || msg.contains("invalid_grant")
        || msg.contains("token has been expired or revoked")
    {
        return PERMANENT;
    }

    // OpenDAL self-classified transient errors: when the underlying service
    // (GCS, S3, ...) returns a retryable failure OpenDAL renders the error
    // with the `(temporary)` qualifier — e.g.:
    //   "Unexpected (temporary) at write, context: { … } => send http request,
    //    source: error sending request: client error (SendRequest):
    //    dispatch task is gone: runtime dropped the dispatch task"
    // These are exactly what the chunk retry loop is designed to ride out;
    // before this branch was added, hyper/h2 task drops on long uploads
    // surfaced as permanent errors and aborted the chunk after a single try.
    if msg.contains("(temporary)")
        || msg.contains("dispatch task is gone")
        || msg.contains("runtime dropped the dispatch task")
        || (msg.contains("client error (sendrequest)") && msg.contains("send http request"))
    {
        // Treat as a brief network blip — no reconnect of a SQL session is
        // needed (this is the destination side) and a small extra delay
        // gives the http client time to reset its connection pool.
        return transient(false, 500);
    }

    // Network errors -- need reconnect
    if msg.contains("connection reset")
        || msg.contains("broken pipe")
        || msg.contains("connection refused")
        || msg.contains("no route to host")
        || msg.contains("network is unreachable")
        || seeded_resolver_text_arm!(&msg)
        || msg.contains("ssl handshake")
        || msg.contains("i/o timeout")
        || msg.contains("unexpected eof")
        || msg.contains("closed the connection unexpectedly")
        || msg.contains("got an error reading communication packets")
    {
        return TRANSIENT_RECONNECT;
    }

    // MySQL specific -- need reconnect
    if msg.contains("gone away")
        || msg.contains("lost connection")
        || msg.contains("the server closed the connection")
        || msg.contains("can't connect to mysql server")
    {
        return TRANSIENT_RECONNECT;
    }

    // Statement-DURATION timeout: the query exceeded its own time budget
    // (PG `statement_timeout`, MySQL `max_execution_time`, MSSQL's client-side
    // cap). This is *deterministic* on an unchunked scan — the identical query
    // re-times-out, so a retry just burns another full budget for nothing.
    // Measured: MSSQL full-mode over 2 M wide rows retried 3×300 s = 20 min to
    // fail with 0 rows (REPORT_full_vs_parallel.md). Treat as permanent; the
    // error message carries the actionable fix (split with `mode: chunked`, or
    // raise the budget). Distinct from a *lock-wait* timeout (the lock releases)
    // and a network i/o timeout (a blip) — both stay transient just below.
    if msg.contains("statement timeout after")      // rivet MSSQL message
        || msg.contains("due to statement timeout")  // PG statement_timeout
        || msg.contains("execution time exceeded")   // MySQL max_execution_time
        || msg.contains("max_execution_time")
    {
        return PERMANENT;
    }

    // Lock-wait / network timeout errors -- genuinely transient (the condition
    // clears: a held lock releases, a network blip passes). Retry on same conn.
    if msg.contains("timed out")
        || msg.contains("timeout")
        || msg.contains("canceling statement")
        || msg.contains("lock wait timeout")
    {
        return TRANSIENT_SAME_CONN;
    }

    // Capacity errors -- retry with longer delay
    if msg.contains("too many connections")
        // 53300's OTHER renderings — the max_connections cap says "sorry, too
        // many clients already" / "remaining connection slots are reserved";
        // "too many connections" is only the per-role/per-DB CONNECTION LIMIT
        // arm. Same gap, same fix as the doctor's categorizer.
        || msg.contains("too many clients")
        || msg.contains("connection slots are reserved")
        || msg.contains("the database system is starting up")
        || msg.contains("the database system is shutting down")
        || is_oracle_capacity(&msg)
    {
        return transient(true, 15_000);
    }

    // Deadlock/serialization -- retry once, same connection
    if msg.contains("deadlock") || msg.contains("could not serialize access") {
        return transient(false, 1_000);
    }

    // Not transient
    PERMANENT
}

/// The class of a SQL Server error number: 1205 (deadlock victim) and 1222 (lock request time out) clear on their own, the numbers that name a missing or forbidden object or column are final; any other number is left to the text.
fn mssql_number_class(code: u32) -> Option<RetryClass> {
    match code {
        1205 | 1222 => Some(TRANSIENT_SAME_CONN),
        102 | 156 | 207 | 208 | 229 | 230 if seeded!("stop-class-number", false, true) => {
            Some(PERMANENT)
        }
        _ => None,
    }
}

/// The class of a SQL Server driver error by the server's own number.
fn classify_mssql_error(err: &tiberius::error::Error) -> Option<RetryClass> {
    #[expect(clippy::wildcard_enum_match_arm)]
    match err {
        tiberius::error::Error::Server(token) => mssql_number_class(token.code()),
        _ => None,
    }
}

/// The class of an Oracle server number the driver reports: the numbers that name an invalid statement, identifier, object or privilege are final; any other is left to the text.
#[cfg(feature = "oracle")]
pub fn oracle_number_class(code: usize) -> Option<RetryClass> {
    seeded!(
        "stop-class-number",
        matches!(code, 0),
        matches!(code, 900 | 904 | 933 | 936 | 942 | 1031)
    )
    .then_some(PERMANENT)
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

/// The setup verdict of the first object-store error in the chain that carries one; `None` leaves the question to the text.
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
        if c.is::<super::CodedError>() {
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

/// Oracle refused a session for capacity: a per-user or server session/process cap, or a listener with no free handler.
fn is_oracle_capacity(msg: &str) -> bool {
    const CODES: &[&str] = &[
        "ora-02391", // exceeded simultaneous SESSIONS_PER_USER limit
        "ora-00018", // maximum number of sessions exceeded
        "ora-00020", // maximum number of processes exceeded
        "ora-12516", // TNS:listener could not find available handler
        "ora-12519", // TNS:no appropriate service handler found
        "ora-12520", // TNS:listener could not find available handler for requested type
    ];
    CODES.iter().any(|c| msg.contains(c))
}

/// Is `err` the source refusing to convert a value to a column's type (22P02 and kin, SQL Server 8114/245/241/8115, ORA-01722 and kin)?
pub fn is_value_conversion(err: &anyhow::Error) -> bool {
    use postgres::error::SqlState;
    let pg = err
        .chain()
        .find_map(|e| e.downcast_ref::<postgres::Error>())
        .and_then(postgres::Error::as_db_error);
    if let Some(db) = pg {
        return [
            SqlState::INVALID_TEXT_REPRESENTATION,
            SqlState::INVALID_DATETIME_FORMAT,
            SqlState::DATETIME_FIELD_OVERFLOW,
            SqlState::NUMERIC_VALUE_OUT_OF_RANGE,
        ]
        .contains(db.code());
    }
    let msg = format!("{err:#}").to_lowercase();
    const CODES: &[&str] = &[
        "(code: 8114,", // error converting data type
        "(code: 245,",  // conversion failed converting a value
        "(code: 241,",  // conversion failed converting date/time
        "(code: 8115,", // arithmetic overflow converting
        "ora-01722",    // invalid number
        "ora-01858",    // a non-numeric character where a numeric was expected
        "ora-01861",    // literal does not match format string
        "ora-01841",    // year out of range
    ];
    CODES.iter().any(|c| msg.contains(c))
}

/// A lost or killed Oracle session: the thin driver's dead-connection wording or an ORA code.
fn is_oracle_lost_session(msg: &str) -> bool {
    const CODES: &[&str] = &[
        "ora-00028", // your session has been killed
        "ora-03113", // end-of-file on communication channel
        "ora-03114", // not connected to ORACLE
        "ora-03135", // connection lost contact
        "ora-12537", // TNS:connection closed
        "ora-12170", // TNS:connect timeout occurred
        "ora-12541", // TNS:no listener
    ];
    msg.contains("the database or network closed the connection")
        || CODES.iter().any(|c| msg.contains(c))
}

/// Classify a MySQL error by numeric code (<https://dev.mysql.com/doc/mysql-errors/8.0/en/server-error-reference.html>).
fn classify_mysql_error(err: &mysql::Error) -> Option<RetryClass> {
    #[expect(clippy::wildcard_enum_match_arm)]
    match err {
        mysql::Error::MySqlError(me) => match me.code {
            // ER_LOCK_DEADLOCK
            1213 => Some(transient(false, 1_000)),
            // ER_LOCK_WAIT_TIMEOUT
            1205 => Some(TRANSIENT_SAME_CONN),
            // ER_QUERY_TIMEOUT
            3024 => Some(PERMANENT),
            // ER_CON_COUNT_ERROR, ER_SERVER_SHUTDOWN
            1040 | 1053 => Some(transient(true, 15_000)),
            1045 | 1044 | 1049 | 1146 | 1064 => Some(PERMANENT),
            1051 | 1052 | 1054 | 1142 | 1143 if seeded!("stop-class-number", false, true) => {
                Some(PERMANENT)
            }
            _ => None,
        },
        mysql::Error::IoError(_) => Some(TRANSIENT_RECONNECT),
        mysql::Error::CodecError(codec) => classify_wire_io(codec),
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
    let scaled = POLL_MIN.saturating_mul(1u32 << attempt.min(16));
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
    /// The store's typed answer is read through the context layers; any other kind leaves the question open.
    #[test]
    fn a_store_verdict_is_the_kind_of_the_store_error() {
        use super::{StoreVerdict, store_verdict};
        use opendal::ErrorKind;
        let of = |kind| {
            let e = opendal::Error::new(kind, "status: 403 not found");
            store_verdict(&anyhow::Error::new(e).context("probe"))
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
            .map(|a| super::capped(super::poll_interval(a), None))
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
        assert_eq!(super::poll_interval(1_000), super::POLL_MAX);
        assert!(super::poll_interval(0) < super::poll_interval(2));
        assert_eq!(super::MAX_TRANSIENT_RETRIES, 5);
        assert_eq!((super::POLL_MIN, super::POLL_MAX), (ms(200), ms(5_000)));
        let retried: Duration = (1..=super::MAX_TRANSIENT_RETRIES)
            .filter(|a| super::should_back_off(*a))
            .map(|a| super::capped(super::poll_interval(a), None))
            .sum();
        assert_eq!(retried, ms(400 + 800 + 1_600 + 3_200 + 5_000));
        assert!(!super::should_back_off(0));
        assert_eq!(super::spent(super::POLL_MAX), ms(1));
        let waited = std::time::Instant::now();
        super::wait_before(1);
        assert!(waited.elapsed() >= ms(1), "{:?}", waited.elapsed());
        let waited = std::time::Instant::now();
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .map(|rt| rt.block_on(super::wait_before_async(1)))
            .unwrap();
        assert!(waited.elapsed() >= ms(1), "{:?}", waited.elapsed());
    }

    /// An `io::Error` decides by its kind whatever its text says; a kind that proves nothing leaves it to the text.
    #[test]
    fn an_io_error_kind_decides_before_its_text() {
        use std::io::{Error, ErrorKind};
        let class = |kind, text: &str| {
            classify_error(&anyhow::Error::new(Error::new(kind, text.to_string())))
        };
        for kind in [
            ErrorKind::ConnectionReset,
            ErrorKind::ConnectionAborted,
            ErrorKind::ConnectionRefused,
            ErrorKind::NotConnected,
            ErrorKind::BrokenPipe,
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
        assert!(class(ErrorKind::Other, "connection reset by peer").is_transient());
        assert!(!class(ErrorKind::Other, "x").is_transient());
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

    #[test]
    fn each_transient_needle_arm_classifies_on_its_own() {
        for msg in [
            "FATAL: sorry, too many clients already",
            "FATAL: remaining connection slots are reserved for roles",
        ] {
            let c = classify_error(&test_anyhow!("{msg}"));
            assert!(
                matches!(c, RetryClass::Transient { .. }),
                "{msg} must classify transient, got {c:?}"
            );
        }
    }

    /// A lost or killed Oracle session reconnects and retries, in the form the source renders it.
    #[test]
    fn a_lost_oracle_session_is_transient_and_reconnects() {
        for msg in [
            "oracle: the database or network closed the connection",
            "oracle: ORA-00028: your session has been killed",
            "oracle: ORA-03113: end-of-file on communication channel",
            "oracle: ORA-03114: not connected to ORACLE",
            "oracle: ORA-03135: connection lost contact",
            "oracle: ORA-12537: TNS:connection closed",
            "oracle: ORA-12170: TNS:Connect timeout occurred",
            "oracle: ORA-12541: TNS:no listener",
        ] {
            let c = classify_error(&test_anyhow!("{msg}"));
            assert_eq!(c, TRANSIENT_RECONNECT, "{msg}");
        }
    }

    /// A session or process cap on Oracle clears as other sessions end: retry with the long delay.
    #[test]
    fn an_oracle_session_cap_is_transient_with_the_capacity_delay() {
        for msg in [
            "oracle: ORA-02391: exceeded simultaneous SESSIONS_PER_USER limit",
            "oracle: ORA-00018: maximum number of sessions exceeded",
            "oracle: ORA-00020: maximum number of processes (150) exceeded",
            "oracle: ORA-12516: TNS:listener could not find available handler",
            "oracle: ORA-12519: TNS:no appropriate service handler found",
            "oracle: ORA-12520: TNS:listener could not find available handler",
        ] {
            assert_eq!(
                classify_error(&test_anyhow!("{msg}")),
                transient(true, 15_000),
                "{msg}"
            );
        }
    }

    /// Missing objects, bad credentials and syntax errors stay permanent on Oracle.
    #[test]
    fn a_permanent_oracle_error_is_not_retried() {
        for msg in [
            "oracle: ORA-00942: table or view \"RIVET\".\"NOPE\" does not exist",
            "oracle: ORA-00904: \"NOPE\": invalid identifier",
            "oracle: ORA-01017: invalid credential or not authorized; logon denied",
            "oracle: ORA-00900: invalid SQL statement",
            "oracle: ORA-00923: FROM keyword not found where expected",
            "oracle: ORA-00933: SQL command not properly ended",
        ] {
            let c = classify_error(&test_anyhow!("{msg}"));
            assert_eq!(c, PERMANENT, "{msg}");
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
        test_anyhow!("connection reset by peer")
    }

    fn permanent_err() -> anyhow::Error {
        test_anyhow!("permission denied for table users")
    }

    use super::*;

    #[test]
    fn test_is_transient_matches() {
        assert!(is_transient(&test_anyhow!("statement timed out")));
        assert!(is_transient(&test_anyhow!("connection reset")));
    }

    #[test]
    fn test_is_transient_rejects() {
        assert!(!is_transient(&test_anyhow!("syntax error")));
        assert!(!is_transient(&test_anyhow!("permission denied")));
        assert!(!is_transient(&test_anyhow!("table not found")));
    }

    #[test]
    fn test_classify_network_errors_need_reconnect() {
        let cases = [
            "connection refused",
            "no route to host",
            "network is unreachable",
            "broken pipe",
            "unexpected eof",
            "MySQL server has gone away",
            "lost connection to server",
            "can't connect to mysql server",
            "the server closed the connection",
            "got an error reading communication packets",
            "ssl handshake failed",
        ];
        for msg in cases {
            let c = classify_error(&test_anyhow!("{}", msg));
            assert!(c.is_transient(), "should be transient: {}", msg);
            assert!(c.needs_reconnect(), "should need reconnect: {}", msg);
        }
    }

    #[test]
    fn test_classify_timeout_no_reconnect() {
        let c = classify_error(&test_anyhow!("statement timed out"));
        assert!(c.is_transient());
        assert!(!c.needs_reconnect(), "timeout should not require reconnect");

        let c = classify_error(&test_anyhow!("lock wait timeout exceeded"));
        assert!(c.is_transient());
        assert!(!c.needs_reconnect());
    }

    /// A statement-duration timeout is permanent: the identical query times out again.
    #[test]
    fn test_statement_duration_timeout_is_permanent() {
        let cases = [
            "mssql: statement timeout after 300s (tuning.statement_timeout_s) — use mode: chunked",
            "canceling statement due to statement timeout",
            "Query execution was interrupted, maximum statement execution time exceeded",
        ];
        for msg in cases {
            let c = classify_error(&test_anyhow!("{}", msg));
            assert_eq!(c, PERMANENT, "duration timeout must be permanent: {msg}");
        }
    }

    /// A lock-wait timeout clears on its own, so it stays transient.
    #[test]
    fn test_lock_wait_timeout_stays_transient() {
        let c = classify_error(&test_anyhow!("lock wait timeout exceeded; try restarting"));
        assert!(c.is_transient(), "lock-wait timeout must remain retryable");
        assert!(!c.needs_reconnect());
    }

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
        let c = classify_error(&anyhow::Error::new(err));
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

    /// A driver-native duration-timeout message without a typed marker is permanent by its text.
    #[test]
    fn test_native_duration_timeout_string_still_permanent() {
        for msg in [
            "canceling statement due to statement timeout",
            "Query execution was interrupted, maximum statement execution time exceeded",
        ] {
            assert_eq!(
                classify_error(&test_anyhow!("{}", msg)),
                PERMANENT,
                "native duration-timeout string must stay permanent: {msg}"
            );
        }
    }

    #[test]
    fn test_classify_capacity_errors_extra_delay() {
        let c = classify_error(&test_anyhow!("too many connections"));
        assert!(c.is_transient());
        assert!(c.needs_reconnect());
        assert!(
            c.extra_delay_ms() >= 10_000,
            "capacity errors should have extra delay, got: {}ms",
            c.extra_delay_ms()
        );

        let c = classify_error(&test_anyhow!("the database system is starting up"));
        assert!(c.is_transient());
        assert!(c.extra_delay_ms() >= 10_000);
    }

    #[test]
    fn test_classify_deadlock_retryable() {
        let c = classify_error(&test_anyhow!("deadlock detected"));
        assert!(c.is_transient());
        assert!(
            !c.needs_reconnect(),
            "deadlock should not require reconnect"
        );
        assert!(
            c.extra_delay_ms() >= 1_000,
            "deadlock should have small extra delay"
        );
    }

    #[test]
    fn test_classify_permanent_errors() {
        let cases = [
            "syntax error",
            "permission denied",
            "relation does not exist",
            "column not found",
        ];
        for msg in cases {
            let c = classify_error(&test_anyhow!("{}", msg));
            assert!(!c.is_transient(), "should NOT be transient: {}", msg);
        }
    }

    #[test]
    fn test_classify_opendal_temporary_errors_retryable() {
        let raw = "Unexpected (temporary) at write, context: { url: https://storage.googleapis.com/bucket/k.parquet?partNumber=1&uploadId=abc, called: http_util::Client::send } => send http request, source: error sending request: client error (SendRequest): dispatch task is gone: runtime dropped the dispatch task";
        let c = classify_error(&test_anyhow!("{}", raw));
        assert!(c.is_transient(), "OpenDAL `(temporary)` must be retryable");
        assert!(
            !c.needs_reconnect(),
            "destination-side errors do not affect the SQL session"
        );
        assert!(
            c.extra_delay_ms() > 0,
            "give the http client a moment to reset its pool"
        );
    }

    #[test]
    fn test_classify_dispatch_task_gone_alone_retryable() {
        let c = classify_error(&test_anyhow!(
            "client error (SendRequest): dispatch task is gone: runtime dropped"
        ));
        assert!(
            c.is_transient(),
            "bare hyper dispatch task drop is transient"
        );
    }

    #[test]
    fn test_classify_credential_errors_not_transient() {
        let cases = [
            "loading credential to sign http request",
            "error sending request for url (http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token): dns error",
            "invalid_grant: Token has been expired or revoked",
            "Access Denied: no permission",
        ];
        for msg in cases {
            let c = classify_error(&test_anyhow!("{}", msg));
            assert!(
                !c.is_transient(),
                "credential error should NOT be transient: {}",
                msg
            );
        }
    }

    #[test]
    fn a_typed_drift_stop_is_never_retried_even_if_its_text_says_dns() {
        let err: anyhow::Error = crate::error::SchemaDriftError::new(
            "schema drift detected for export 'dns_records': column added",
        )
        .into();
        assert!(!classify_error(&err).is_transient());
    }

    #[test]
    fn a_coded_stop_is_decided_by_its_code_and_only_a_wrapper_without_a_kept_cause_reads_its_text()
    {
        let permanent = |code, text: &str| {
            !classify_error(&crate::error::CodedError::new(code, text).into()).is_transient()
        };
        assert!(permanent(
            crate::error::codes::STATE_CURSOR_OWNER_MISMATCH,
            "connection reset while the cursor is owned elsewhere"
        ));
        assert!(permanent(
            crate::error::codes::SOURCE_STATEMENT_TIMEOUT,
            "connection reset by peer"
        ));
        let wrapper: anyhow::Error = crate::error::CodedError::new(
            crate::error::codes::STATE_NOT_WRITABLE,
            "connection reset by peer",
        )
        .into();
        assert!(classify_error(&wrapper).is_transient());
    }

    /// Each credential needle classifies PERMANENT on its own, even beside a transient one.
    #[test]
    fn each_credential_needle_is_permanent_beside_a_transient_one() {
        for needle in [
            "loading credential",
            "loadcredential",
            "metadata.google.internal",
            "permission denied",
            "access denied",
            "invalid_grant",
            "token has been expired or revoked",
        ] {
            let c = classify_error(&test_anyhow!("{needle}: connection reset by peer"));
            assert_eq!(c, PERMANENT, "{needle}");
        }
    }

    /// Each OpenDAL transient needle classifies as a brief destination blip on its own.
    #[test]
    fn each_destination_blip_needle_classifies_on_its_own() {
        for msg in [
            "Unexpected (temporary) at write",
            "dispatch task is gone",
            "runtime dropped the dispatch task",
            "send http request, source: client error (SendRequest)",
        ] {
            assert_eq!(
                classify_error(&test_anyhow!("{msg}")),
                transient(false, 500),
                "{msg}"
            );
        }
        for half in ["client error (SendRequest)", "send http request"] {
            assert_ne!(
                classify_error(&test_anyhow!("{half}")),
                transient(false, 500),
                "{half}"
            );
        }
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
        assert_eq!(class(9999), None);
    }

    /// Each SQL Server number maps to its class by number, and an untyped one is left to the text.
    #[test]
    fn each_mssql_number_maps_to_its_class() {
        for code in [1205, 1222] {
            assert_eq!(
                mssql_number_class(code),
                Some(TRANSIENT_SAME_CONN),
                "{code}"
            );
        }
        for code in [102, 156, 207, 208, 229, 230] {
            assert_eq!(mssql_number_class(code), Some(PERMANENT), "{code}");
        }
        for code in [0, 1, 206, 231, 1204, 1223, 4060, 18456] {
            assert_eq!(mssql_number_class(code), None, "{code}");
        }
    }

    /// Each Oracle number maps to its class by number, and an untyped one is left to the text.
    #[cfg(feature = "oracle")]
    #[test]
    fn each_oracle_number_maps_to_its_class() {
        for code in [900, 904, 933, 936, 942, 1031] {
            assert_eq!(oracle_number_class(code), Some(PERMANENT), "{code}");
        }
        for code in [0, 1, 903, 943, 1017, 1555, 3113, 12541, 60] {
            assert_eq!(oracle_number_class(code), None, "{code}");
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
            let inner = anyhow::Error::new(mysql::Error::MySqlError(mysql::error::MySqlError {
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
            let inner = anyhow::Error::new(mysql::Error::MySqlError(mysql::error::MySqlError {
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

    /// Each string needle of the network, duration and lock-wait groups classifies on its own.
    #[test]
    fn each_string_needle_classifies_on_its_own() {
        for (needles, want) in [
            (
                &[
                    "connection reset",
                    "broken pipe",
                    "connection refused",
                    "no route to host",
                    "network is unreachable",
                    "ssl handshake",
                    "i/o timeout",
                    "unexpected eof",
                    "closed the connection unexpectedly",
                    "got an error reading communication packets",
                    "gone away",
                    "lost connection",
                    "the server closed the connection",
                    "can't connect to mysql server",
                ][..],
                TRANSIENT_RECONNECT,
            ),
            (
                &[
                    "statement timeout after",
                    "due to statement timeout",
                    "execution time exceeded",
                    "max_execution_time",
                ][..],
                PERMANENT,
            ),
            (
                &[
                    "timed out",
                    "timeout",
                    "canceling statement",
                    "lock wait timeout",
                ][..],
                TRANSIENT_SAME_CONN,
            ),
        ] {
            for needle in needles {
                assert_eq!(classify_error(&test_anyhow!("{needle}")), want, "{needle}");
            }
        }
        for needle in [
            "statement timeout after",
            "due to statement timeout",
            "execution time exceeded",
            "max_execution_time",
        ] {
            let c = classify_error(&test_anyhow!("{needle}; the query timed out"));
            assert_eq!(c, PERMANENT, "{needle}");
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

    /// A value-conversion refusal is recognised by its engine code, and nothing else is.
    #[test]
    fn a_value_conversion_is_recognised_by_its_engine_code() {
        for msg in [
            "mssql: streaming rows failed: Token error: 'Error converting data type varchar to bigint.' on server s executing  on line 1 (code: 8114, state: 5, class: 16)",
            "Token error: 'Conversion failed when converting the varchar value 'x' to data type int.' (code: 245, state: 1, class: 16)",
            "Token error: 'Conversion failed when converting date and/or time from character string.' (code: 241, state: 1, class: 16)",
            "Token error: 'Arithmetic overflow error converting varchar to data type numeric.' (code: 8115, state: 8, class: 16)",
            "ORA-01722: invalid number",
            "ORA-01858: a non-numeric character was found where a numeric was expected",
            "ORA-01861: literal does not match format string",
            "ORA-01841: (full) year must be between -4713 and +9999",
        ] {
            assert!(is_value_conversion(&test_anyhow!("{msg}")), "{msg}");
        }
        for msg in [
            "Token error: 'Invalid object name.' (code: 208, state: 1, class: 16)",
            "Token error: 'x' (code: 82450, state: 1, class: 16)",
            "ORA-00942: table or view does not exist",
            "connection reset by peer",
        ] {
            assert!(!is_value_conversion(&test_anyhow!("{msg}")), "{msg}");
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
        let raw = anyhow::Error::new(azurite_404()).context("upload");
        assert!(format!("{raw:#}").contains("timeout"), "{raw:#}");
        assert_eq!(classify_error(&raw), PERMANENT, "{raw:#}");
        let streamed = anyhow::Error::new(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            azurite_404(),
        ));
        assert_eq!(classify_error(&streamed), PERMANENT, "{streamed:#}");
        let denied = anyhow::Error::new(opendal::Error::new(
            opendal::ErrorKind::PermissionDenied,
            "request timeout policy",
        ));
        assert_eq!(classify_error(&denied), PERMANENT);
        let blip = anyhow::Error::new(
            opendal::Error::new(opendal::ErrorKind::Unexpected, "send http request")
                .set_temporary(),
        );
        assert_eq!(classify_error(&blip), transient(false, 500));
        assert!(
            classify_error(&test_anyhow!("i/o timeout")).is_transient(),
            "text still decides for a non-store error"
        );
    }

    /// A connection lost while a packet is half read is retried; every other codec error keeps its class.
    #[test]
    fn mysql_codec_errors_keep_their_class_except_a_connection_lost_mid_packet() {
        use mysql_common::proto::codec::error::PacketCodecError;
        use std::io::{Error as E, ErrorKind as K};
        let full = |e: mysql::Error| classify_error(&anyhow::Error::new(e));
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
            classify_error(&anyhow::Error::new(cut)),
            TRANSIENT_RECONNECT
        );
        let undecodable = from_document::<Vec<i32>>(doc! { "a": 1 }).unwrap_err();
        let undecodable = mongodb::error::Error::from(undecodable);
        assert_eq!(classify_error(&anyhow::Error::new(undecodable)), PERMANENT);
    }

    /// Each typed marker alone is permanent, so no operand of the marker chain can be dropped.
    #[test]
    fn each_typed_permanent_marker_alone_is_permanent_through_the_marker_seam() {
        use crate::error::{JobWaitTimeout, StatementDurationTimeout, TlsHandshakeFailed, codes};
        let markers = [
            anyhow::Error::new(StatementDurationTimeout::postgres(10)),
            anyhow::Error::new(JobWaitTimeout::bigquery("job_1", 900)),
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
