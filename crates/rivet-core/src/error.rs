//! **Layer: Cross-cutting**
//!
//! Error type alias plus the **exit-code taxonomy**: a small, stable set of
//! process exit codes so an *unattended scheduler* can branch on the failure
//! *class* instead of grepping stderr. Before this, `main` exited `1` for every
//! error, forcing operators to regex the error text to decide retry-vs-stop.

/// An uncoded error built from `args` the way `anyhow!` builds it, the one home behind `test_anyhow!`.
#[cfg(any(test, feature = "testkit"))]
pub fn test_error(args: std::fmt::Arguments<'_>) -> anyhow::Error {
    if let Some(message) = args.as_str() {
        return anyhow::Error::msg(message);
    }
    let text = std::fmt::format(args);
    anyhow::Error::msg(text)
}

/// An uncoded error, as `anyhow!` builds it from a format string.
#[cfg(any(test, feature = "testkit"))]
#[macro_export]
macro_rules! test_anyhow {
    ($($arg:tt)+) => {
        $crate::facade::error::test_error(format_args!($($arg)+))
    };
}

/// Return an uncoded error, as `bail!` does.
#[cfg(any(test, feature = "testkit"))]
#[macro_export]
macro_rules! test_bail {
    ($($arg:tt)+) => {
        return Err($crate::test_anyhow!($($arg)+))
    };
}

/// Return an uncoded error unless `cond` holds, as `ensure!` does.
#[cfg(any(test, feature = "testkit"))]
#[macro_export]
macro_rules! test_ensure {
    ($cond:expr, $($arg:tt)+) => {
        if !($cond) {
            $crate::test_bail!($($arg)+);
        }
    };
}

mod absent;
mod connect;
mod group;
pub(crate) mod retry;
#[cfg(any(test, feature = "testkit"))]
mod server_said;

pub use absent::{AbsentObject, absent_object};
pub use anyhow::{Driver, NO_DRIVER};
pub use connect::{
    ConnectCause, ConnectFailed, ConnectHints, Said, Surface, connect_failure, failed_connect_of,
    store_connect_failure,
};
pub use group::{FailureGroup, failure_group};
#[cfg(any(test, feature = "testkit"))]
pub use server_said::server_said;

/// Machine-actionable exit-code taxonomy.
///
/// A scheduler keys its retry / alert policy off the numeric exit code:
///
/// | code | class | scheduler action |
/// |------|-------|------------------|
/// | `0`  | success | — (handled separately, not in this enum) |
/// | `1`  | [`Generic`](ExitClass::Generic): config / usage / unclassified error | fix the config; do **not** retry blindly |
/// | `2`  | [`Retryable`](ExitClass::Retryable): transient (connection reset, lock-wait timeout, capacity), or busy (another live rivet holds the lease or lock) | safe to retry the *same* command |
/// | `3`  | [`DataIntegrity`](ExitClass::DataIntegrity): quality gate / reconcile mismatch / `validate` verification failure / duplicate-guard / manifest inconsistency | **STOP** — data may be wrong, do **not** blindly retry |
/// | `4`  | [`SchemaDrift`](ExitClass::SchemaDrift): `on_schema_drift: fail` tripped | the source shape changed — needs human review |
/// | `5`  | [`Refusal`](ExitClass::Refusal): a protective stop (a foreign cursor, a newer state DB, a table rivet does not own) | a human decides; do **not** retry unchanged |
/// | `6`  | [`Internal`](ExitClass::Internal): an invariant did not hold | a bug — report it |
///
/// ## Overlap with clap's usage exit (also `2`)
///
/// clap exits `2` on an argument-parse error (bad flag, missing required arg).
/// That collides numerically with [`Retryable`](ExitClass::Retryable) `= 2`, but
/// the two are distinguishable: clap's exit happens **pre-dispatch**, before any
/// `rivet` work runs, so it prints *only* a clap usage block and **no** `Error:`
/// line. A retryable rivet failure always prints an `Error: …` line (or a JSON
/// object with `"exit_class": 2`). We deliberately do not fight clap by remapping
/// our retryable code — `2 = retryable` matches the spec, and the usage overlap
/// is documented and detectable by the absence of a rivet error line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum ExitClass {
    /// `1` — config / usage / unclassified error. Fix the input; retrying the
    /// identical command will fail the same way.
    Generic,
    /// `2` — transient failure (connection reset, lock-wait timeout, capacity), or a
    /// [`Busy`](ErrorKind::Busy) / [`Transient`](ErrorKind::Transient) stop. Safe to retry the same command after a backoff.
    Retryable,
    /// `3` — data-integrity failure (quality gate, reconcile mismatch, `validate`
    /// verification failure, duplicate-guard, manifest inconsistency). The
    /// exported data may be wrong; **stop** and investigate rather than retry.
    DataIntegrity,
    /// `4` — schema-drift failure (`on_schema_drift: fail` tripped). The source
    /// shape changed; a human must review before re-running.
    SchemaDrift,
    /// `5` — a protective REFUSAL: rivet stopped on purpose so as not to lose, duplicate
    /// or overwrite data. Retrying unchanged refuses again; a human decides.
    Refusal,
    /// `6` — INTERNAL: an invariant rivet relies on did not hold. A bug — report it.
    Internal,
}

impl ExitClass {
    /// The process exit code for this class.
    pub fn code(self) -> i32 {
        match self {
            Self::Generic => 1,
            Self::Retryable => 2,
            Self::DataIntegrity => 3,
            Self::SchemaDrift => 4,
            Self::Refusal => 5,
            Self::Internal => 6,
        }
    }

    /// How stop-worthy this class is when choosing one exit among many failures: integrity > internal > refusal > drift > retryable > generic.
    pub fn stop_rank(self) -> u8 {
        match self {
            ExitClass::Generic => 0,
            ExitClass::Retryable => 1,
            ExitClass::SchemaDrift => 2,
            ExitClass::Refusal => 3,
            ExitClass::Internal => 4,
            ExitClass::DataIntegrity => 5,
        }
    }

    /// The class's name in a scheduler's error object (ADR-0039 D1); the only place the six names are written.
    pub fn name(self) -> &'static str {
        match self {
            ExitClass::Generic => "generic",
            ExitClass::Retryable => "retryable",
            ExitClass::DataIntegrity => "data_integrity",
            ExitClass::SchemaDrift => "schema_drift",
            ExitClass::Refusal => "refusal",
            ExitClass::Internal => "internal",
        }
    }

    /// The class a process exit code names, `None` for a signal or unknown code.
    pub fn from_code(code: i32) -> Option<Self> {
        [
            ExitClass::Generic,
            ExitClass::Retryable,
            ExitClass::DataIntegrity,
            ExitClass::SchemaDrift,
            ExitClass::Refusal,
            ExitClass::Internal,
        ]
        .into_iter()
        .find(|c| c.code() == code)
    }
}

/// Typed marker carrying an **already-decided** process exit code.
///
/// A parallel-export child runs in its own process, classifies its own failure,
/// and exits with that code; the typed marker itself cannot cross the process
/// boundary — only the integer code does. The parent wraps the aggregate failure
/// in this marker so [`classify_exit`] re-derives the SAME class instead of
/// stringifying `"exited with status 3"` and collapsing it to a generic `1`.
#[derive(Debug)]
pub struct PreclassifiedExit(pub i32);

impl std::fmt::Display for PreclassifiedExit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "exit class {}", self.0)
    }
}

impl std::error::Error for PreclassifiedExit {}

impl Coded for PreclassifiedExit {
    fn code(&self) -> Code {
        codes::RUN_UNITS_FAILED
    }
}

/// The server runs this statement and cannot tell its columns before; the types are known when the read begins.
#[derive(Debug)]
pub struct StatementNotDescribed {
    /// Why the server cannot tell, in its own words.
    reason: String,
}

impl StatementNotDescribed {
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }
}

impl std::fmt::Display for StatementNotDescribed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the columns are known only when the query runs: {}",
            self.reason
        )
    }
}

impl std::error::Error for StatementNotDescribed {}

impl Coded for StatementNotDescribed {
    fn code(&self) -> Code {
        codes::SOURCE_QUERY_FAILED
    }
}

/// A statement-duration timeout rivet raised itself (the MSSQL source enforces `tuning.statement_timeout_s` client-side): [`retry::classify_error`] reads the type, so it stays permanent whatever the wording.
#[derive(Debug)]
pub struct StatementDurationTimeout {
    /// Full actionable message shown to the operator. The classifier keys off
    /// the TYPE, not this text — it exists only for Display.
    message: String,
}

impl StatementDurationTimeout {
    /// `error`, whose advice is the one for a question about the rows, where it is a stop at the statement limit: `mode: chunked` splits no such question.
    pub fn of_a_question(error: anyhow::Error) -> anyhow::Error {
        let stop = match error.downcast::<Self>() {
            Ok(stop) => stop,
            Err(other) => return other,
        };
        let met = stop.message.split(" — ").next().unwrap_or_default();
        let message = format!(
            "{met} — a question about the rows, such as the MIN and MAX of a key, cannot be \
             answered within the budget; index the column it asks about, or raise \
             `tuning.statement_timeout_s` (0 = no limit)"
        );
        Self { message }.into()
    }

    /// MSSQL client-side statement-duration timeout (no server-side `SET`).
    pub fn mssql(seconds: u64) -> Self {
        Self {
            message: format!(
                "mssql: statement timeout after {seconds}s (tuning.statement_timeout_s) — \
                 this query cannot finish within the budget; split it with `mode: chunked` \
                 (per-chunk statements stay under the limit) or raise \
                 `tuning.statement_timeout_s`"
            ),
        }
    }

    /// PostgreSQL server-side `statement_timeout` (SQLSTATE 57014) on a read rivet bounded by `tuning.statement_timeout_s`.
    pub fn postgres(seconds: u64) -> Self {
        Self {
            message: format!(
                "postgres: statement timeout after {seconds}s (tuning.statement_timeout_s) — \
                 this query cannot finish within the budget; split it with `mode: chunked` \
                 (per-chunk statements stay under the limit) or raise \
                 `tuning.statement_timeout_s`"
            ),
        }
    }

    /// MongoDB server-side `maxTimeMS` (error 50) on a read rivet bounded by `tuning.statement_timeout_s`.
    pub fn mongo(seconds: u64) -> Self {
        Self {
            message: format!(
                "mongodb: statement timeout after {seconds}s (tuning.statement_timeout_s) — \
                 the server worked on this read longer than that; read the collection in pages \
                 with `source.mongo.page_size` (each page is a read of its own) or raise \
                 `tuning.statement_timeout_s`"
            ),
        }
    }

    /// Oracle statement-duration timeout: the driver call timeout plus a check between rows.
    #[cfg(feature = "oracle")]
    pub fn oracle(seconds: u64) -> Self {
        Self {
            message: format!(
                "oracle: statement timeout after {seconds}s (tuning.statement_timeout_s) — \
                 this query cannot finish within the budget; split it with `mode: chunked` \
                 (per-chunk statements stay under the limit) or raise \
                 `tuning.statement_timeout_s`"
            ),
        }
    }

    /// MySQL server-side `max_execution_time` timeout (ER_QUERY_TIMEOUT / 3024).
    /// Wraps the driver's terse "maximum statement execution time exceeded" with
    /// the actionable fix — including the WIDE-table case (a chunk that still
    /// times out), which the field's `*_version` tables hit and the raw driver
    /// error gave no guidance for.
    pub fn mysql(seconds: u64) -> Self {
        Self {
            message: format!(
                "mysql: statement timeout after {seconds}s (max_execution_time from \
                 tuning.statement_timeout_s) — this query exceeded its time budget (ERROR 3024). \
                 Split it with `mode: chunked` / `chunk_by_key` so per-chunk queries stay under \
                 the limit; if a CHUNK still times out on a WIDE table, lower `chunk_size` or use \
                 `chunk_size_memory_mb:` (width-aware chunking); or raise `tuning.statement_timeout_s`"
            ),
        }
    }
}

impl std::fmt::Display for StatementDurationTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for StatementDurationTimeout {}

impl Coded for StatementDurationTimeout {
    fn code(&self) -> Code {
        codes::SOURCE_STATEMENT_TIMEOUT
    }
}

/// What became of a warehouse job whose wait ran out.
#[derive(Debug)]
pub enum JobLeft {
    /// The warehouse says it ended as cancelled.
    Cancelled,
    /// The cancellation was refused, unanswered or not seen to take effect, for this reason.
    MayStillRun(String),
}

/// A warehouse job rivet stopped WAITING for, having waited out its budget.
///
/// Deliberately NOT a [`Refused`]: that one means "stopped before touching the
/// warehouse", and this is the opposite: the statement was submitted. The type is what
/// the retry classifier keys off ([`retry::classify_error`]), so the permanence of a
/// deterministic timeout cannot be undone by rewording its message; retrying a wait
/// that already expired only doubles the wait.
#[derive(Debug)]
pub struct JobWaitTimeout {
    message: String,
}

impl JobWaitTimeout {
    /// The BigQuery poll loop gave up on `job_id` after `seconds`.
    pub fn bigquery(job_id: &str, seconds: u64, left: JobLeft) -> Self {
        let check = format!(
            "SELECT state, error_result FROM `region-<your dataset's region>`.\
             INFORMATION_SCHEMA.JOBS WHERE job_id = '{job_id}'"
        );
        Self::said(("bigquery", "job"), job_id, seconds, left, &check)
    }

    /// The Snowflake poll loop gave up on statement `handle` after `seconds`.
    pub fn snowflake(handle: &str, seconds: u64, left: JobLeft) -> Self {
        let check = format!(
            "SELECT execution_status, error_message FROM \
             TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_USER()) WHERE query_id = '{handle}'"
        );
        Self::said(("snowflake", "statement"), handle, seconds, left, &check)
    }

    /// The message: which job, how long, and whether it can still write.
    fn said(
        (warehouse, what): (&str, &str),
        id: &str,
        seconds: u64,
        left: JobLeft,
        check: &str,
    ) -> Self {
        let message = match left {
            JobLeft::Cancelled => format!(
                "{warehouse}: {what} `{id}` did not end within {seconds}s, so rivet cancelled it: \
                 it writes nothing more, and the same command can be run again"
            ),
            JobLeft::MayStillRun(why) => format!(
                "{warehouse}: stopped waiting for {what} `{id}` after {seconds}s, and could \
                 not see it cancelled ({why}): the {what} may still be RUNNING, so check it there \
                 before re-running: {check}. An append mode that re-consumes the same runs would \
                 double them"
            ),
        };
        Self { message }
    }
}

impl std::fmt::Display for JobWaitTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for JobWaitTimeout {}

impl Coded for JobWaitTimeout {
    fn code(&self) -> Code {
        codes::LOAD_WAREHOUSE_WAIT_EXPIRED
    }
}

/// Self-consistency failures detected by [`RunManifest::validate_self_consistency`].
///
/// These represent writer bugs, not destination drift; M5 destination-state
/// checks live in the validate command path.
#[derive(Debug, PartialEq)]
pub enum ManifestInconsistency {
    UnsupportedVersion { found: u32, supported: u32 },
    PartCountMismatch { declared: u32, actual: usize },
    RowCountMismatch { declared: i64, actual: i64 },
    RowCountOverflow,
    DuplicatePartId(u32),
    PartIdsExhausted,
}

impl std::fmt::Display for ManifestInconsistency {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnsupportedVersion { found, supported } => write!(
                f,
                "manifest_version {found} is not supported by this build (expected {supported})"
            ),
            Self::PartCountMismatch { declared, actual } => write!(
                f,
                "part_count declares {declared} parts but {actual} committed parts found"
            ),
            Self::RowCountMismatch { declared, actual } => write!(
                f,
                "row_count declares {declared} rows but committed parts sum to {actual}"
            ),
            Self::RowCountOverflow => write!(
                f,
                "the rows of its parts add up past {}, the largest count rivet holds",
                i64::MAX
            ),
            Self::DuplicatePartId(id) => {
                write!(f, "duplicate part_id {id} in manifest.parts")
            }
            Self::PartIdsExhausted => write!(
                f,
                "a part has part_id {}, so no id is left for the next part",
                u32::MAX
            ),
        }
    }
}

impl Coded for ManifestInconsistency {
    fn code(&self) -> Code {
        codes::LOAD_MANIFEST_INCONSISTENT
    }
}

impl std::error::Error for ManifestInconsistency {}

/// A load that stopped before touching the warehouse. The ledger records such a stop as
/// `refused`, which never makes the target rivet's own — a `failed` row can.
#[derive(Debug)]
pub struct Refused(pub anyhow::Error);

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for Refused {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.chain().nth(1)
    }
}

impl Coded for Refused {
    fn code(&self) -> Code {
        code_of(&self.0).unwrap_or(codes::LOAD_RUN_NOT_LOADABLE)
    }
}

impl Refused {
    /// The error that stopped the load: its code and exit class are the stop's own.
    pub(crate) fn cause(&self) -> &anyhow::Error {
        &self.0
    }
}

pub use crate::lenient::best_effort;
pub use anyhow::{Code, Coded, ErrorKind, Retry};

/// Typed marker carrying a **stable error code** (`RIVET_CONFIG_*` /
/// `RIVET_SOURCE_*`), for config / source failures that an operator's tooling
/// greps by code rather than by wording.
///
/// The code rides on the type via
/// downcast (so a reworded message never moves the code), and `Display`
/// reproduces the wrapped message verbatim — the console line is unchanged except
/// for the `[CODE]` prefix `main` adds. [`error_code`] reads `code` for the JSON
/// `code` field + the text prefix.
///
/// Its exit class comes from the code's [`ErrorKind`] (see `stop_class`); an
/// `Environment` kind is left to the transient check.
#[derive(Debug)]
pub struct CodedError {
    code: Code,
    message: String,
    cause: Option<retry::RetryClass>,
    absent: Option<AbsentObject>,
    value_refused: bool,
    group: Option<FailureGroup>,
    rule: Option<Box<dyn std::any::Any + Send + Sync>>,
}

impl CodedError {
    /// Wrap a human-facing message with a registered `RIVET_*` code.
    pub fn new(code: Code, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            cause: None,
            absent: None,
            value_refused: false,
            group: None,
            rule: None,
        }
    }

    /// This stop as the refusal of `rule`, a variant of a refusal-rule enum such as `ConfigRule`.
    pub fn ruled<R: std::any::Any + Send + Sync>(mut self, rule: R) -> Self {
        self.rule = Some(Box::new(rule));
        self
    }

    /// The rule of type `R` this stop is the refusal of, when it carries one.
    pub fn rule<R: std::any::Any + Copy>(&self) -> Option<R> {
        self.rule.as_ref()?.downcast_ref::<R>().copied()
    }

    /// This stop over a cause whose typed verdict is `cause`.
    pub fn over(mut self, cause: retry::RetryClass) -> Self {
        self.cause = Some(cause);
        self
    }

    /// This stop over a cause that names `absent` as an object the server does not hold.
    pub fn naming(mut self, absent: Option<AbsentObject>) -> Self {
        self.absent = absent;
        self
    }

    /// This stop over a cause that is (`refused`) the server's refusal to convert a value.
    pub fn refusing_value(mut self, refused: bool) -> Self {
        self.value_refused = refused;
        self
    }

    /// This stop over a cause the run history files under `group`.
    pub fn in_group(mut self, group: Option<FailureGroup>) -> Self {
        self.group = group;
        self
    }

    /// The cause the run history files this stop under, when the site that raised it kept one.
    pub(crate) fn group(&self) -> Option<FailureGroup> {
        self.group
    }

    /// Whether the cause of this stop is the server's refusal to convert a value.
    pub(crate) fn refuses_value(&self) -> bool {
        self.value_refused
    }

    /// The object the cause of this stop named as absent, when the site that raised it kept one.
    pub(crate) fn absent(&self) -> Option<AbsentObject> {
        self.absent
    }

    /// The verdict of the cause this stop wraps, when the site that raised it kept one.
    pub(crate) fn cause(&self) -> Option<retry::RetryClass> {
        self.cause
    }

    /// The stable `RIVET_*` code id.
    pub fn code(&self) -> &'static str {
        self.code.id
    }

    /// The kind the code is registered as.
    pub fn kind(&self) -> ErrorKind {
        self.code.kind
    }
}

impl std::fmt::Display for CodedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for CodedError {}

impl Coded for CodedError {
    fn code(&self) -> Code {
        self.code
    }
}

/// An error value carrying `code`, for `map_err` / `ok_or_else` / `Err(..)` sites.
pub fn coded(code: Code, message: impl Into<String>) -> anyhow::Error {
    anyhow::Error::new(CodedError::new(code, message))
}

/// The surface code of a library error whose caller puts the real code over it: its own verdict decides the retry.
pub const CARRIED: &Code = &codes::RUN_UNITS_FAILED;

/// [`coded`] over the `io::Error` it reports, kept in the chain so its kind classifies the retry.
pub fn coded_io(code: Code, message: impl Into<String>, source: std::io::Error) -> anyhow::Error {
    anyhow::Error::surfaced(CARRIED, source).context(CodedError::new(code, message))
}

/// [`coded`] over `cause`, whose typed verdict and absent object the stop keeps.
pub fn coded_over(code: Code, message: impl Into<String>, cause: &anyhow::Error) -> anyhow::Error {
    anyhow::Error::new(
        CodedError::new(code, message)
            .over(retry::classify_error(cause))
            .naming(absent_object(cause))
            .refusing_value(retry::is_value_conversion(cause))
            .in_group(seeded!(
                "stop-loses-the-cause-the-history-files",
                None,
                failure_group(cause)
            )),
    )
}

/// [`coded`] over the borrowed error `cause` of `driver`, whose typed verdict the stop keeps.
pub fn coded_from(
    code: Code,
    driver: &Driver,
    message: impl Into<String>,
    cause: &(dyn std::error::Error + 'static),
) -> anyhow::Error {
    anyhow::Error::new(
        CodedError::new(code, message)
            .over(retry::classify_driver(driver, cause))
            .in_group(group::group_of_driver(driver, cause)),
    )
}

/// [`coded_over`] an error `cause` of `driver`, the message `what: cause`.
pub fn coded_driver<E: std::error::Error + Send + Sync + 'static>(
    code: Code,
    driver: &'static Driver,
    what: &str,
    cause: E,
) -> anyhow::Error {
    let message = format!("{what}: {cause}");
    coded_over(code, message, &anyhow::Error::met(CARRIED, driver, cause))
}

/// `err` under `code` with its words unchanged and its retry verdict kept; an error that already carries a code passes through.
pub fn coded_flat(code: Code, err: anyhow::Error) -> anyhow::Error {
    if named_code(&err).is_some() {
        return err;
    }
    let message = format!("{err:#}");
    coded_over(code, message, &err)
}

/// `message` built around `inner`, carrying `inner`'s code when it has one, else `fallback`; the exit follows `inner`'s verdict.
pub fn recoded(inner: &anyhow::Error, fallback: Code, message: impl Into<String>) -> anyhow::Error {
    coded_over(code_of(inner).unwrap_or(fallback), message, inner)
}

/// The rule of type `R` whose refusal `err` is, read from its [`CodedError`].
pub fn rule_of<R: std::any::Any + Copy>(err: &anyhow::Error) -> Option<R> {
    coded_error(stop_cause(err))?.rule()
}

/// Whether `text` states the number `code` on its own, not as a part of a name such as `events_4000` or `day403`.
pub fn states_code(text: &str, code: &str) -> bool {
    let in_a_name = |c: char| c.is_alphanumeric() || c == '_' || c == '-';
    text.split(|c: char| !in_a_name(c)).any(|word| word == code)
}

/// The stable `RIVET_*` code of a failure: the one an error in its chain names, else the one of the surface the library error was met at.
pub fn error_code(err: &anyhow::Error) -> Option<&'static str> {
    registered_code(err).map(|c| c.id)
}

/// [`error_code`] with its kind and action.
pub fn registered_code(err: &anyhow::Error) -> Option<Code> {
    named_code(err).or_else(|| stop_cause(err).surface())
}

/// Whether `err` is of the config codes, raised for what the config names before the source is asked: every command ends with that code.
pub fn is_config_fault(err: &anyhow::Error) -> bool {
    named_code(err).is_some_and(|c| c.id.starts_with("RIVET_CONFIG_"))
        && !seeded!("pre-run-command-hides-a-config-fault", true, false)
}

/// The code an error in the chain names itself, without the surface code of a library error: whether a caller still has to name one.
pub fn named_code(err: &anyhow::Error) -> Option<Code> {
    let err = stop_cause(err);
    if let Some(c) = coded_error(err) {
        return Some(c.code);
    }
    connect_failure(err)
        .map(Coded::code)
        .or_else(|| err.named())
}

/// The registered [`Code`] a failure carries through [`CodedError`] or [`ConnectFailed`], if any; a surface code is not one.
pub fn code_of(err: &anyhow::Error) -> Option<Code> {
    let err = stop_cause(err);
    coded_error(err)
        .map(|c| c.code)
        .or_else(|| connect_failure(err).map(Coded::code))
}

/// The [`CodedError`] in the anyhow context layers, else the first one nested in a std `source()` link (an `opendal::Error` carrying the loader's refusal).
fn coded_error(err: &anyhow::Error) -> Option<&CodedError> {
    err.downcast_ref::<CodedError>().or_else(|| {
        seeded!(
            "token-loader-stop-lost-in-opendal",
            None,
            err.chain().find_map(|e| e.downcast_ref::<CodedError>())
        )
    })
}

/// The process exit code of `err` by [`ExitClass`]: a [`PreclassifiedExit`] verbatim, else its stop class (a code by its kind), else `2` when [`retry::classify_error`] calls it transient, else `1`.
pub fn classify_exit(err: &anyhow::Error) -> i32 {
    let err = stop_cause(err);
    // Each check downcasts through anyhow's context chain.
    // A child process already classified itself and exited with that code; honor
    // it verbatim (parallel-export path) so the parent surfaces the same class.
    if let Some(p) = err.downcast_ref::<PreclassifiedExit>() {
        return p.0;
    }
    if let Some(c) = stop_class(err).or_else(|| surface_class(err)) {
        return c.code();
    }
    if retry::classify_error(err).is_transient() {
        return ExitClass::Retryable.code();
    }
    ExitClass::Generic.code()
}

/// The error under a load's stop-before-write marker, which carries the code and the class.
fn stop_cause(err: &anyhow::Error) -> &anyhow::Error {
    err.downcast_ref::<Refused>().map_or(err, Refused::cause)
}

/// The reader of the driver whose error started the chain of `err`, or of the stop a load was refused by.
pub(crate) fn driver_of(err: &anyhow::Error) -> &'static Driver {
    stop_cause(err).driver()
}

/// The verdict a wrapper code kept of its cause, `None` for any other stop.
pub(crate) fn kept_verdict(err: &anyhow::Error) -> Option<retry::RetryClass> {
    let coded = err.downcast_ref::<CodedError>()?;
    match coded.kind() {
        ErrorKind::Environment(Retry::ByCause) => coded.cause(),
        ErrorKind::Usage
        | ErrorKind::Environment(_)
        | ErrorKind::Refusal
        | ErrorKind::Busy
        | ErrorKind::Transient
        | ErrorKind::Integrity
        | ErrorKind::Drift
        | ErrorKind::Internal => None,
    }
}

/// The class a typed stop marker in the chain fixes regardless of wording; `None` leaves a wrapper that kept no cause to the transient check.
pub(crate) fn stop_class(err: &anyhow::Error) -> Option<ExitClass> {
    if let Some(coded) = coded_error(err) {
        return kind_class(coded.code, coded.cause());
    }
    if connect_failure(err).is_some() {
        return None;
    }
    kind_class(err.named()?, None)
}

/// The class the surface code of a library error fixes when nothing in the chain names a code: it decides the exit, never the retry inside a run.
fn surface_class(err: &anyhow::Error) -> Option<ExitClass> {
    match named_code(err) {
        Some(_) => None,
        None => kind_class(err.surface()?, None),
    }
}

/// The exit class `code` fixes over a cause whose typed verdict is `cause`; `None` leaves it to the transient check.
fn kind_class(code: Code, cause: Option<retry::RetryClass>) -> Option<ExitClass> {
    match code.kind {
        ErrorKind::Refusal => Some(ExitClass::Refusal),
        ErrorKind::Busy if seeded!("busy-stop-not-retryable", true, false) => {
            Some(ExitClass::Refusal)
        }
        ErrorKind::Transient
            if seeded!(
                "transient-warehouse-code-exits-by-text",
                code == codes::LOAD_WAREHOUSE_UNAVAILABLE,
                false
            ) =>
        {
            Some(ExitClass::Generic)
        }
        ErrorKind::Busy | ErrorKind::Transient => Some(ExitClass::Retryable),
        ErrorKind::Internal => Some(ExitClass::Internal),
        ErrorKind::Integrity => Some(ExitClass::DataIntegrity),
        ErrorKind::Drift => Some(ExitClass::SchemaDrift),
        ErrorKind::Environment(_) if seeded!("stop-class", true, false) => None,
        ErrorKind::Usage | ErrorKind::Environment(Retry::Never) => Some(ExitClass::Generic),
        ErrorKind::Environment(Retry::Always) => Some(ExitClass::Retryable),
        ErrorKind::Environment(Retry::ByCause) => cause.map(|c| {
            if c.is_transient() {
                ExitClass::Retryable
            } else {
                ExitClass::Generic
            }
        }),
    }
}

/// Index of the most "stop-worthy" failure in a batch, ranked by
/// [`crate::error::ExitClass::stop_rank`]. The chosen error's typed marker then rides up so `classify_exit`
/// exits the process on the scariest reason rather than whichever export happened
/// to fail first. Returns `None` for an empty slice.
pub fn representative_failure_idx(failures: &[anyhow::Error]) -> Option<usize> {
    let ranked = failures.iter().enumerate();
    ranked.max_by_key(|(_, e)| failure_rank(e)).map(|(i, _)| i)
}

/// The [`ExitClass::stop_rank`] of the class `err` exits by; of equals, a delivery that lacks only `_SUCCESS` ranks below what was not delivered.
fn failure_rank(err: &anyhow::Error) -> (u8, bool) {
    (
        ExitClass::from_code(classify_exit(err)).map_or(0, ExitClass::stop_rank),
        error_code(err) != Some(codes::DEST_SUCCESS_MARKER_NOT_WRITTEN.id),
    )
}

/// Index of the most stop-worthy failure that carries a code or a typed class (the last of equals), `None` when none does.
pub fn worst_typed_failure_idx(failures: &[anyhow::Error]) -> Option<usize> {
    failures
        .iter()
        .enumerate()
        .filter(|(_, e)| {
            named_code(e).is_some()
                || stop_class(e).is_some()
                || e.downcast_ref::<PreclassifiedExit>().is_some()
        })
        .max_by_key(|(_, e)| failure_rank(e))
        .map(|(i, _)| i)
}

/// Stable, greppable error codes carried by [`CodedError`]. A scheduler / CI step
/// matches on these (the JSON `code` field or the `[CODE]` text prefix) instead
/// of the human wording, which is free to change. Every code shares the
/// `RIVET_CONFIG_` or `RIVET_SOURCE_` prefix; the `codes_*` guard tests assert
/// distinctness + the prefix, mirroring the verify-layer `RIVET_VERIFY_*` guard.
pub(crate) mod codes {
    use crate::error::{Code, ErrorKind, Retry};

    /// Declares each code constant and `ALL`, the one list every consumer reads, from one list of entries.
    macro_rules! codes {
        ($($(#[doc = $doc:literal])* $vis:vis const $name:ident: Code = $code:expr;)+) => {
            $($(#[doc = $doc])* $vis const $name: Code = $code;)+

            /// Every registered code: the docs page and the guard tests read this one list.
            pub const ALL: &[Code] = &[$($name),+];
        };
    }

    const fn usage(id: &'static str, action: &'static str) -> Code {
        Code {
            id,
            kind: ErrorKind::Usage,
            action,
        }
    }
    const fn environment(id: &'static str, retry: Retry, action: &'static str) -> Code {
        Code {
            id,
            kind: ErrorKind::Environment(retry),
            action,
        }
    }
    const fn refusal(id: &'static str, action: &'static str) -> Code {
        Code {
            id,
            kind: ErrorKind::Refusal,
            action,
        }
    }
    const fn busy(id: &'static str, action: &'static str) -> Code {
        Code {
            id,
            kind: ErrorKind::Busy,
            action,
        }
    }
    const fn transient(id: &'static str, action: &'static str) -> Code {
        Code {
            id,
            kind: ErrorKind::Transient,
            action,
        }
    }
    const fn integrity(id: &'static str, action: &'static str) -> Code {
        Code {
            id,
            kind: ErrorKind::Integrity,
            action,
        }
    }
    const fn drift(id: &'static str, action: &'static str) -> Code {
        Code {
            id,
            kind: ErrorKind::Drift,
            action,
        }
    }
    const fn internal(id: &'static str, action: &'static str) -> Code {
        Code {
            id,
            kind: ErrorKind::Internal,
            action,
        }
    }

    codes! {
        pub const CONFIG_NO_EXPORTS: Code = usage(
            "RIVET_CONFIG_NO_EXPORTS",
            "declare at least one export under `exports:`",
        );
        pub const CONFIG_CHUNK_COUNT_INVALID: Code = usage(
            "RIVET_CONFIG_CHUNK_COUNT_INVALID",
            "set `chunk_count` to 1 or more",
        );
        pub const CONFIG_CHUNK_BY_DAYS_INVALID: Code = usage(
            "RIVET_CONFIG_CHUNK_BY_DAYS_INVALID",
            "set `chunk_by_days` to 1 or more",
        );
        /// A range-sliced `chunk_column` whose values are not all whole numbers: integer windows would skip the rest.
        pub const CONFIG_CHUNK_COLUMN_NOT_INTEGER: Code = usage(
            "RIVET_CONFIG_CHUNK_COLUMN_NOT_INTEGER",
            "use `chunk_by_key:` (keyset), an integer column, or `mode: full`",
        );
        pub const CONFIG_DUPLICATE_EXPORT: Code = usage(
            "RIVET_CONFIG_DUPLICATE_EXPORT",
            "give every export a unique `name`",
        );
        /// Two `mode: cdc` exports resolved to the same per-engine stream resource
        /// (PostgreSQL slot / MySQL server_id / checkpoint path) — including the
        /// defaults colliding, which is what a naive multi-table CDC config hits.
        pub const CONFIG_CDC_RESOURCE_CONFLICT: Code = usage(
            "RIVET_CONFIG_CDC_RESOURCE_CONFLICT",
            "give each CDC export its own slot / server_id / checkpoint path",
        );
        pub const CONFIG_CDC_ROLLOVER_INVALID: Code = usage(
            "RIVET_CONFIG_CDC_ROLLOVER_INVALID",
            "set `cdc.rollover` to 1 or more, or omit it",
        );
        /// `until_current: false` / `--stream` on an engine that only drains to an open-time bound (Oracle).
        pub const CONFIG_CDC_CONTINUOUS_UNSUPPORTED: Code = usage(
            "RIVET_CONFIG_CDC_CONTINUOUS_UNSUPPORTED",
            "omit `cdc.until_current` (or `--stream`) and run the bounded drain on a schedule",
        );
        pub const CONFIG_CSV_LOAD_UNSUPPORTED: Code = usage(
            "RIVET_CONFIG_CSV_LOAD_UNSUPPORTED",
            "use `format: parquet` for an export with a `load:` section",
        );
        /// A `partition:` form, option or column type the load target cannot take.
        pub const CONFIG_LOAD_PARTITION_UNSUPPORTED: Code = usage(
            "RIVET_CONFIG_LOAD_PARTITION_UNSUPPORTED",
            "partition by a date or time `column` + `granularity`, and drop the options the target refuses",
        );
        /// An export mode is not supported by the configured source type — today
        /// this is a non-SQL source (MongoDB) with any `mode:` other than `full`.
        pub const CONFIG_SOURCE_MODE_UNSUPPORTED: Code = usage(
            "RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED",
            "use a mode this source supports (MongoDB: `full` and `cdc`)",
        );
        /// A raw `url:` whose scheme names a different engine than `source.type`.
        pub const CONFIG_SOURCE_URL_SCHEME_MISMATCH: Code = usage(
            "RIVET_CONFIG_SOURCE_URL_SCHEME_MISMATCH",
            "make `source.type` and the URL scheme name the same engine",
        );
        /// A MySQL keyset key under a `uuid` column override: the seek binds hex text, not the stored order.
        pub const CONFIG_KEYSET_KEY_UUID_OVERRIDE: Code = usage(
            "RIVET_CONFIG_KEYSET_KEY_UUID_OVERRIDE",
            "key the keyset on another unique column, or use `mode: full` for this table",
        );
        /// `cursor_column` matches a result-set column only when case is ignored, so the cursor never advances.
        pub const CONFIG_CURSOR_COLUMN_CASE: Code = usage(
            "RIVET_CONFIG_CURSOR_COLUMN_CASE",
            "spell `cursor_column` exactly as the result set names the column",
        );
        /// A `columns:` override key matches a result-set column only when case is ignored, so it would not apply.
        pub const CONFIG_COLUMN_OVERRIDE_CASE: Code = usage(
            "RIVET_CONFIG_COLUMN_OVERRIDE_CASE",
            "spell the `columns:` key exactly as the result set names the column",
        );
        /// A `columns:` override key names no column of any table it applies to.
        pub const CONFIG_COLUMN_OVERRIDE_UNKNOWN: Code = usage(
            "RIVET_CONFIG_COLUMN_OVERRIDE_UNKNOWN",
            "correct the `columns:` key to a column the message lists, or remove it when the column is gone",
        );
        /// The config file is missing or cannot be read.
        pub const CONFIG_FILE_UNREADABLE: Code = environment(
            "RIVET_CONFIG_FILE_UNREADABLE",
            Retry::Never,
            "check the config path and its read permission, or run `rivet init` to generate one",
        );
        /// The YAML does not parse, or names an unknown or misplaced key.
        pub const CONFIG_YAML_INVALID: Code = usage(
            "RIVET_CONFIG_YAML_INVALID",
            "fix the YAML syntax or the key the message names, moving it to where the message shows",
        );
        /// The `source:` block names no connection method, more than one, or an incomplete one.
        pub const CONFIG_SOURCE_CONNECTION_INVALID: Code = usage(
            "RIVET_CONFIG_SOURCE_CONNECTION_INVALID",
            "give `source:` exactly one connection method (`url_env`, `url`, `url_file`, `url_secret` or complete host/user/database fields) and one password setting",
        );
        /// An environment variable, `--param` or file a config key points at is not there.
        pub const CONFIG_SECRET_UNSET: Code = environment(
            "RIVET_CONFIG_SECRET_UNSET",
            Retry::Never,
            "export the environment variable (or pass the `--param`) the message names, or make the named file readable",
        );
        /// A Secret Manager secret a source setting names could not be read.
        pub const CONFIG_GCP_SECRET_UNREADABLE: Code = environment(
            "RIVET_CONFIG_GCP_SECRET_UNREADABLE",
            Retry::ByCause,
            "grant the credential rivet runs as `roles/secretmanager.secretAccessor` on the secret the message names, and check its project, name and version",
        );
        /// An export does not name exactly one well-formed `query` / `query_file` / `table` / `tables`.
        pub const CONFIG_EXPORT_SOURCE_INVALID: Code = usage(
            "RIVET_CONFIG_EXPORT_SOURCE_INVALID",
            "give the export exactly one of `query`, `query_file` (a relative path inside the config directory), `table` (`<name>` or `<schema>.<name>`) or `tables`",
        );
        /// A mode lacks a setting it requires, or a setting is set that only another mode takes.
        pub const CONFIG_MODE_SETTING_INVALID: Code = usage(
            "RIVET_CONFIG_MODE_SETTING_INVALID",
            "add the setting the export's mode requires, or remove the setting the mode does not take, as the message names",
        );
        /// A cloud destination's credential settings contradict each other or are incomplete.
        pub const CONFIG_DESTINATION_AUTH_INVALID: Code = usage(
            "RIVET_CONFIG_DESTINATION_AUTH_INVALID",
            "configure one complete auth mode for the destination (keys, a credentials file, or `allow_anonymous`) and drop the others",
        );
        /// A custom cloud `endpoint` on a remote host the config does not allow, or one that is not an `http(s)://` address.
        pub const CONFIG_DESTINATION_ENDPOINT_UNSAFE: Code = usage(
            "RIVET_CONFIG_DESTINATION_ENDPOINT_UNSAFE",
            "if the host is your own object store, write its full `https://` address and add `destination.allow_remote_endpoint: true`; otherwise drop `endpoint:` to use the provider default",
        );
        /// The source is a remote host and the config declares no `source.tls:` block.
        pub const CONFIG_SOURCE_TLS_REQUIRED: Code = usage(
            "RIVET_CONFIG_SOURCE_TLS_REQUIRED",
            "add `source.tls: { mode: verify-full }` (with `ca_file:` for a private CA), or `source.tls: { mode: disable }` on a network path that is already trusted",
        );
        /// An outbound `http://` URL on a remote host that would carry a credential or rows in cleartext.
        pub const CONFIG_REMOTE_PLAINTEXT: Code = usage(
            "RIVET_CONFIG_REMOTE_PLAINTEXT",
            "use an `https://` URL, or point it at a loopback host; on a trusted network a ClickHouse `load.url` may opt in with `load.allow_plaintext: true`, a destination `endpoint` with `destination.allow_plaintext: true`",
        );
        /// A numeric, size, duration or level value outside what rivet accepts, or two sizing knobs set together.
        pub const CONFIG_VALUE_OUT_OF_RANGE: Code = usage(
            "RIVET_CONFIG_VALUE_OUT_OF_RANGE",
            "set the value in the range or form the message names, and set only one of two mutually exclusive sizing knobs",
        );
        /// The captured-table list or the `cdc:` baseline of a `mode: cdc` export is malformed.
        pub const CONFIG_CDC_SHAPE_INVALID: Code = usage(
            "RIVET_CONFIG_CDC_SHAPE_INVALID",
            "list each captured table once, in a shape this source and destination take, with at most one baseline per table",
        );
        /// `format: csv` with a compression codec or profile the CSV writer cannot apply.
        pub const CONFIG_CSV_COMPRESSION_UNSUPPORTED: Code = usage(
            "RIVET_CONFIG_CSV_COMPRESSION_UNSUPPORTED",
            "use `format: parquet` for compression, or set `compression: none` / `compression_profile: none`",
        );
        /// An explicit enforced `source.tls.mode` next to a knob that disables verification.
        pub const CONFIG_TLS_VERIFICATION_DOWNGRADE: Code = usage(
            "RIVET_CONFIG_TLS_VERIFICATION_DOWNGRADE",
            "drop the danger knob and trust a private CA with `tls.ca_file`, or omit the explicit `mode:` for a loopback dev container",
        );
        /// A `load:` block or override that does not fit the export or the target.
        pub const CONFIG_LOAD_BLOCK_INVALID: Code = usage(
            "RIVET_CONFIG_LOAD_BLOCK_INVALID",
            "declare the warehouse in a top-level `load:` block and override only what the export and target take",
        );
        /// A name or path that becomes a destination path segment escapes it or embeds a scheme.
        pub const CONFIG_PATH_UNSAFE: Code = usage(
            "RIVET_CONFIG_PATH_UNSAFE",
            "use a plain name and a bucket-relative path: no `/`, `\\`, `..`, NUL, leading `.` or URI scheme",
        );
        /// A declared `meta_columns.row_hash` list that is empty, repeats a column, or spans several tables.
        pub const CONFIG_ROW_HASH_INVALID: Code = usage(
            "RIVET_CONFIG_ROW_HASH_INVALID",
            "list each column of one table once under `meta_columns.row_hash`, or use `row_hash: true`",
        );
        /// A table-qualified `columns:` key on a query export, or naming a table the export does not capture.
        pub const CONFIG_COLUMN_OVERRIDE_TABLE_UNKNOWN: Code = usage(
            "RIVET_CONFIG_COLUMN_OVERRIDE_TABLE_UNKNOWN",
            "use a bare column key, or qualify it with a table this export captures",
        );
        /// A column whose mapping is lossy or unsupported (refused under `--strict`), or needs a `columns:` declaration (always).
        pub const TYPE_UNSAFE_MAPPING: Code = usage(
            "RIVET_TYPE_UNSAFE_MAPPING",
            "add a `columns:` override the engine delivers exactly (or one that names the loss), or CAST or drop the column in the export's `query:`",
        );
        /// A statement that ran past the configured duration cap, carried by the existing
        /// `source::StatementDurationTimeout` marker (recognised in [`super::error_code`]).
        pub const SOURCE_STATEMENT_TIMEOUT: Code = environment(
            "RIVET_SOURCE_STATEMENT_TIMEOUT",
            Retry::Never,
            "raise `tuning.statement_timeout_s`, or narrow the chunk",
        );
        pub const SOURCE_CURSOR_FINER_THAN_MICROSECOND: Code = refusal(
            "RIVET_SOURCE_CURSOR_FINER_THAN_MICROSECOND",
            "cursor on a column at microsecond precision or coarser, or cast the cursor to TIMESTAMP(6) in a curated query",
        );
        pub const SOURCE_CDC_FOREIGN_CHECKPOINT: Code = refusal(
            "RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT",
            "re-baseline the stream: delete the checkpoint, empty the export's destination, clear its `cdc_snapshot` rows, give it `cdc.initial: snapshot`, then re-run",
        );
        /// The CDC checkpoint file could not be read or written.
        pub const SOURCE_CDC_CHECKPOINT_NOT_STORED: Code = environment(
            "RIVET_SOURCE_CDC_CHECKPOINT_NOT_STORED",
            Retry::ByCause,
            "make the checkpoint file the message names and its directory readable and writable, free disk space, then run again: the stream goes on from the position last stored",
        );
        /// A CDC checkpoint is the one another stream (another config's export, or a `rivet cdc` command) still reads.
        pub const SOURCE_CDC_CHECKPOINT_SHARED: Code = refusal(
            "RIVET_SOURCE_CDC_CHECKPOINT_SHARED",
            "give the export a `cdc.checkpoint` (or the `rivet cdc` command a `--checkpoint`) of its own and keep the shared file, the other stream's position; with `cdc.initial: snapshot` an export's first run re-reads every table",
        );
        pub const SOURCE_CDC_CHECKPOINT_INVALID: Code = refusal(
            "RIVET_SOURCE_CDC_CHECKPOINT_INVALID",
            "restore the checkpoint file, or re-baseline the stream: delete it, empty the export's destination, clear its `cdc_snapshot` rows, give it `cdc.initial: snapshot`, then re-run",
        );
        pub const SOURCE_CDC_LOG_GAP: Code = refusal(
            "RIVET_SOURCE_CDC_LOG_GAP",
            "restore the missing log, or re-baseline the stream: delete the checkpoint, empty the export's destination, clear its `cdc_snapshot` rows, give it `cdc.initial: snapshot`, then re-run",
        );
        /// The redo log changed under every attempt to mine it (Oracle).
        pub const SOURCE_CDC_LOG_SET_CHANGED: Code = environment(
            "RIVET_SOURCE_CDC_LOG_SET_CHANGED",
            Retry::Always,
            "run the export again: nothing past the last delivered change was checkpointed; if it repeats, give the database larger online redo logs so a switch does not overtake the read",
        );
        /// A captured table was TRUNCATEd: its removed rows have no change events to retract them downstream.
        pub const SOURCE_CDC_TRUNCATED: Code = refusal(
            "RIVET_SOURCE_CDC_TRUNCATED",
            "re-baseline the stream: delete the checkpoint (PostgreSQL: first advance the slot past the truncate), empty the export's destination, clear its `cdc_snapshot` rows, give it `cdc.initial: snapshot`, then re-run",
        );
        pub const SOURCE_CDC_UNDECODABLE: Code = refusal(
            "RIVET_SOURCE_CDC_UNDECODABLE",
            "re-baseline the stream: delete the checkpoint, empty the export's destination, clear its `cdc_snapshot` rows, give it `cdc.initial: snapshot`, then re-run",
        );
        /// A column is new, renamed, replaced or rewritten, and rows the log has no change for hold values of it.
        pub const SOURCE_CDC_COLUMN_NOT_LOGGED: Code = refusal(
            "RIVET_SOURCE_CDC_COLUMN_NOT_LOGGED",
            "re-baseline the stream: delete the checkpoint, empty the export's destination, clear its `cdc_snapshot` rows, give it `cdc.initial: snapshot`, then re-run; or keep what the rows not changed since hold with `rivet state accept`",
        );
        /// A captured cell holding a value the CDC decoder has no faithful reading for.
        pub const SOURCE_CDC_CELL_UNSUPPORTED: Code = refusal(
            "RIVET_SOURCE_CDC_CELL_UNSUPPORTED",
            "leave the column out of the capture (SQL Server: @captured_column_list), then re-baseline the stream: delete the checkpoint, empty the export's destination, clear its `cdc_snapshot` rows, give it `cdc.initial: snapshot`, then re-run",
        );
        pub const SOURCE_CDC_PREREQUISITE: Code = environment(
            "RIVET_SOURCE_CDC_PREREQUISITE",
            Retry::ByCause,
            "apply the setup statement the message names, then re-run (docs/reference/cdc.md)",
        );
        /// A CDC export stopped on its first run and a part of the anchor that run created could not be released.
        pub const SOURCE_CDC_ANCHOR_NOT_RELEASED: Code = environment(
            "RIVET_SOURCE_CDC_ANCHOR_NOT_RELEASED",
            Retry::ByCause,
            "remove the slot, checkpoint file or `export_state` row the warning names, or leave it for the next run of the export to reuse",
        );
        /// A source value the column's Arrow type has no faithful reading for (PG `infinity`, `24:00:00`).
        pub const SOURCE_VALUE_UNREPRESENTABLE: Code = refusal(
            "RIVET_SOURCE_VALUE_UNREPRESENTABLE",
            "declare the column `text` under `columns:` where the message names it, or map the value to a representable one in the export's `query:`, or exclude the column",
        );
        /// A planner probe (range bound, keyset boundary or ceiling) returned a value of a type the adapter has no reader for.
        pub const SOURCE_PROBE_UNREADABLE: Code = refusal(
            "RIVET_SOURCE_PROBE_UNREADABLE",
            "chunk, page or partition the export on a column of a type the message lists, remove `parallel:` from a keyset export, or use `mode: full`",
        );
        /// A read returned fewer columns than its type probe described a moment earlier: the table changed between the two.
        pub const SOURCE_COLUMNS_CHANGED_UNDER_READ: Code = environment(
            "RIVET_SOURCE_COLUMNS_CHANGED_UNDER_READ",
            Retry::Always,
            "run the export again: the next run probes and reads the table as it is now",
        );
        /// A `columns:` override declares a type the source's wire value cannot be read as.
        pub const SOURCE_OVERRIDE_WIRE_MISMATCH: Code = usage(
            "RIVET_SOURCE_OVERRIDE_WIRE_MISMATCH",
            "remove or correct the column's `columns:` override (batch: or CAST the column to that type in the export's `query:`; CDC: then re-snapshot the table)",
        );
        /// `RIVET_STATE_URL` set to something that is not a PostgreSQL URL.
        pub const STATE_URL_SCHEME_UNSUPPORTED: Code = usage(
            "RIVET_STATE_URL_SCHEME_UNSUPPORTED",
            "set `RIVET_STATE_URL` to a `postgres://` or `postgresql://` URL or to `sqlite:<path>`, or unset it to keep the state in the SQLite file beside the config",
        );
        /// `RIVET_STATE_URL=sqlite:<path>` names an empty file while the file beside the config holds the state.
        pub const STATE_URL_LEAVES_STATE_BEHIND: Code = refusal(
            "RIVET_STATE_URL_LEAVES_STATE_BEHIND",
            "copy the state beside the config to the path `RIVET_STATE_URL` names with every run stopped (`sqlite3 <old> \".backup <new>\"`), or unset RIVET_STATE_URL",
        );
        /// A MySQL session that is not at UTC after rivet set it, so every TIMESTAMP would land shifted.
        pub const SOURCE_SESSION_TIME_ZONE_NOT_APPLIED: Code = refusal(
            "RIVET_SOURCE_SESSION_TIME_ZONE_NOT_APPLIED",
            "set `default_time_zone = '+00:00'` on the MySQL server, keep rivet's session variables on one backend in the proxy (ProxySQL: session-variable tracking, no multiplexing for rivet's user), or connect directly",
        );
        /// `rivet check` logged an ERROR line, so it does not call the config ready.
        pub const CLI_CHECK_REPORTED_ERRORS: Code = environment(
            "RIVET_CLI_CHECK_REPORTED_ERRORS",
            Retry::Never,
            "fix what the ERROR lines above name (the source, the state, the destination), then run `rivet check` again",
        );
        /// `RIVET_STATE_URL` names a remote host and does not say whether to encrypt the connection.
        pub const STATE_URL_TLS_REQUIRED: Code = refusal(
            "RIVET_STATE_URL_TLS_REQUIRED",
            "add `?sslmode=require` (or `verify-ca` / `verify-full`) to `RIVET_STATE_URL` with TLS enabled on the state server, or `?sslmode=disable` to accept plaintext on a private network",
        );
        /// The state store cannot be written: read-only when it is opened, or it did not take a run's first write.
        pub const STATE_NOT_WRITABLE: Code = environment(
            "RIVET_STATE_NOT_WRITABLE",
            Retry::ByCause,
            "make the state database writable (the SQLite file and its directory, a read-only filesystem, a read-only role) and run again; the export did not start",
        );
        /// A row of the state database holds a value this binary cannot read.
        pub const STATE_RECORD_UNREADABLE: Code = environment(
            "RIVET_STATE_RECORD_UNREADABLE",
            Retry::Never,
            "restore the state database from its backup: the row the message names was changed by hand or damaged",
        );
        /// A run delivered its rows and manifest, and its incremental cursor write failed.
        pub const STATE_CURSOR_NOT_STORED: Code = environment(
            "RIVET_STATE_CURSOR_NOT_STORED",
            Retry::ByCause,
            "repair the state database before the next run; the rows are delivered, and the next run delivers them again from the previous cursor",
        );
        pub const STATE_SCHEMA_NEWER: Code = refusal(
            "RIVET_STATE_SCHEMA_NEWER",
            "upgrade rivet, or point this binary at a state DB it created",
        );
        /// The pre-migration copy of the state (the SQLite `.bak` beside the file, the PostgreSQL `rivet_state_backup_v<N>_<oid>` schema) could not be written; the schema was not migrated.
        pub const STATE_BACKUP_FAILED: Code = environment(
            "RIVET_STATE_BACKUP_FAILED",
            Retry::ByCause,
            "free disk space or make the state writable for the copy (SQLite: the directory beside the state file; PostgreSQL: CREATE on the database) and run again; the state was not migrated, and the previous rivet release still opens it",
        );
        pub const STATE_CURSOR_OWNER_MISMATCH: Code = refusal(
            "RIVET_STATE_CURSOR_OWNER_MISMATCH",
            "`rivet state reset -c <config> --export <name>` to start the new cursor with a full pass, or restore the previous cursor column",
        );
        /// The source cannot compare the stored incremental cursor with the cursor column (a value of another type).
        pub const STATE_CURSOR_INCOMPARABLE: Code = refusal(
            "RIVET_STATE_CURSOR_INCOMPARABLE",
            "`rivet state reset -c <config> --export <name>` starts the cursor over with a full pass",
        );
        /// The state database has no record of an export whose manifest at the destination says how far it was delivered: the state was lost, or it is another one.
        pub const STATE_PROGRESS_LOST: Code = refusal(
            "RIVET_STATE_PROGRESS_LOST",
            "put back the state database the export ran with; if it is gone, `rivet state accept -c <config> --export <name>` takes the cursor from the manifest at the destination and the next run continues from it (not for an export with `partition_by`); to start over with a full pass, empty the destination first or give the export a destination of its own",
        );
        /// The stored cursor is past the `cursor_high` of the destination's last success manifest: the rows between were never delivered there.
        pub const STATE_CURSOR_PAST_MANIFEST: Code = refusal(
            "RIVET_STATE_CURSOR_PAST_MANIFEST",
            "`rivet state reset -c <config> --export <name>` starts the cursor over with a full pass",
        );
        /// No row of the source is at or past the stored cursor: the table was emptied, refilled with lower values, or lost its newest rows.
        pub const STATE_CURSOR_PAST_SOURCE: Code = refusal(
            "RIVET_STATE_CURSOR_PAST_SOURCE",
            "if only the newest rows were deleted, `rivet state accept -c <config> --export <name>` moves the cursor back to the newest row the source holds (the rows up to it are not delivered); if the table was refilled, `rivet state reset -c <config> --export <name>` starts over with a full pass, and a load of it REPLACES the rows in the warehouse that have the same key (to keep them, give the export another name, a destination and a warehouse table of its own first)",
        );
        /// Stored progress (cursor, keyset high-water, resume anchor) belongs to another table or collection, another schema, or other rows of it.
        pub const STATE_CURSOR_STREAM_MISMATCH: Code = refusal(
            "RIVET_STATE_CURSOR_STREAM_MISMATCH",
            "give each export that shares this state database its own name; if this export was edited (another table, another schema, another `query:` filter), restore what it read, or `rivet state reset -c <config> --export <name>` starts what it reads now with a full pass (it discards the progress that name holds on this source), or `rivet state accept -c <config> --export <name>` keeps the stored progress and records it as belonging to what the export reads now (rows of it below that progress are not delivered); a source table that was dropped and created again is answered by the same `rivet state accept` or `rivet state reset`",
        );
        /// A stored cursor was written delivering to another destination, or in another format, than the export delivers to now.
        pub const STATE_CURSOR_DESTINATION_MISMATCH: Code = refusal(
            "RIVET_STATE_CURSOR_DESTINATION_MISMATCH",
            "restore the `destination` and `format` the export had to continue from the stored progress, or `rivet state reset -c <config> --export <name>` starts over with a full pass delivered where the config points now (the parts already delivered stay where they are: empty that location first if the full pass lands in it too)",
        );
        /// An export with no progress on its source holds a cursor on another source that delivers to the same destination: one server reached under another address would re-read the whole table.
        pub const STATE_CURSOR_SOURCE_RESPELLED: Code = refusal(
            "RIVET_STATE_CURSOR_SOURCE_RESPELLED",
            "if the two sources are one server, `rivet state accept -c <config> --export <name>` moves the progress onto the source the config names now and the next run continues from it; if they are two servers, `rivet state accept` followed by `rivet state reset -c <config> --export <name>` starts the export over with a full pass (the progress held on the other source is discarded), or give the export a destination of its own",
        );
        /// An export with no progress finds the progress of a name its config no longer declares, stored for the same rows and the same destination: a renamed export would read the whole table again.
        pub const STATE_EXPORT_RENAMED: Code = refusal(
            "RIVET_STATE_EXPORT_RENAMED",
            "if the export was renamed, `rivet state accept -c <config> --export <new name>` moves the progress to the new name and the next run continues from it, or put the old name back (the only way for an export with `partition_by`); to start over with a full pass, `rivet state accept` followed by `rivet state reset -c <config> --export <new name>` over an emptied destination; if it is another export, give it a destination of its own",
        );
        /// An export met an unfinished checkpointed run it does not continue: another mode opened it, its checkpoint setting is off now, or its parts are in another format.
        pub const STATE_INTERRUPTED_RUN_OWNER_MISMATCH: Code = refusal(
            "RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH",
            "restore the settings the interrupted run had (its mode, its checkpoint, its format) and run once to finish it, then change them; or abandon it with the command the message names (`rivet state reset` for a keyset run, `rivet state reset-chunks` for a range-chunk run) and the next run starts with a full pass",
        );
        /// A table joined a CDC stream that did not capture it on its last run, over a baseline already recorded complete.
        pub const STATE_CDC_TABLE_REJOINED: Code = refusal(
            "RIVET_STATE_CDC_TABLE_REJOINED",
            "re-baseline the table the message names: move every file out of its directory in the destination, delete its `cdc_snapshot` row from the state DB, truncate its `__changes` table if a warehouse load consumes the stream, then re-run",
        );
        /// An in-progress chunk run recorded no source, and its export name holds progress under more than one source.
        pub const STATE_CHUNK_RUN_OWNER_UNKNOWN: Code = refusal(
            "RIVET_STATE_CHUNK_RUN_OWNER_UNKNOWN",
            "`rivet state reset-chunks -c <config> --export <name>` abandons the run; the next run of each config starts a fresh pass",
        );
        /// An in-progress chunk run recorded no source, and a run of its export finished after it was opened.
        pub const STATE_CHUNK_RUN_SUPERSEDED: Code = refusal(
            "RIVET_STATE_CHUNK_RUN_SUPERSEDED",
            "`rivet state reset-chunks -c <config> --export <name>` abandons the run; the next run starts a fresh pass",
        );
        /// A parallel incremental keyset run met an unfinished sequential run's anchor, whose cursor ran past its unmanifested pages.
        pub const STATE_KEYSET_SEQUENTIAL_ANCHOR_UNFINISHED: Code = refusal(
            "RIVET_STATE_KEYSET_SEQUENTIAL_ANCHOR_UNFINISHED",
            "re-run once with `parallel: 1` to finish the interrupted run, then raise `parallel:`",
        );
        /// A command that rewrites an export's stored progress met a live run of that export.
        pub const STATE_RUN_IN_PROGRESS: Code = busy(
            "RIVET_STATE_RUN_IN_PROGRESS",
            "wait for the run to finish, or stop its process, then repeat the command",
        );
        /// A migration of the state met a lease that a live rivet process on the state's older schema holds.
        pub const STATE_UPGRADE_BESIDE_LIVE_RUN: Code = busy(
            "RIVET_STATE_UPGRADE_BESIDE_LIVE_RUN",
            "run again once the rivet process holding a lease on the state ends; the state was not migrated, and the release that process runs still opens it",
        );
        /// A lease another live rivet process holds was still held when `--lock-wait` ran out.
        pub const STATE_LOCK_TIMEOUT: Code = busy(
            "RIVET_STATE_LOCK_TIMEOUT",
            "the other process still holds it: retry once it ends, or give `--lock-wait` more seconds",
        );
        /// A checkpointed run found its `chunk_run` row gone when it came to complete it.
        pub const STATE_CHUNK_CHECKPOINT_GONE: Code = refusal(
            "RIVET_STATE_CHUNK_CHECKPOINT_GONE",
            "make sure nothing else resets or restores the state of this export while it runs, then run the export again: it starts a new chunk run (the parts the lost run wrote stay in the destination, in no manifest)",
        );
        /// A resume, reconcile or repair met a stored chunk run planned under another query or other chunk settings.
        pub const STATE_CHUNK_PLAN_CHANGED: Code = refusal(
            "RIVET_STATE_CHUNK_PLAN_CHANGED",
            "restore the query and the chunk settings the interrupted run had and run once to finish it; or `rivet state reset-chunks -c <config> --export <name>` abandons it and the next run starts over",
        );
        /// A resume, reconcile or repair met a stored run opened with other byte-shaping settings than the config now holds.
        pub const STATE_RUN_SHAPE_CHANGED: Code = refusal(
            "RIVET_STATE_RUN_SHAPE_CHANGED",
            "restore the settings the interrupted run was opened with and run once to finish it; or, and always when its source table was created again, `rivet state reset-chunks -c <config> --export <name>` (`rivet state reset` for a keyset run) abandons it and the next run starts over under the new settings",
        );
        /// The chunk windows stored for an unfinished run are not one unbroken sequence of keys.
        pub const STATE_CHUNK_WINDOWS_BROKEN: Code = refusal(
            "RIVET_STATE_CHUNK_WINDOWS_BROKEN",
            "`rivet state reset-chunks -c <config> --export <name>` abandons the run; the next run plans the export again and reads every key",
        );
        /// A PostgreSQL-state lease was not granted: the connection that renews this process's leases could not be opened.
        pub const STATE_LEASE_KEEPER_UNAVAILABLE: Code = environment(
            "RIVET_STATE_LEASE_KEEPER_UNAVAILABLE",
            Retry::ByCause,
            "free a connection on the state database (rivet holds one per worker plus one for the lease keeper), raise the open-file limit, or lower `--pool`, then run again; nothing ran under the lease",
        );
        /// A PostgreSQL-state lease stopped being this process's while the work it guards was under way.
        pub const STATE_LEASE_LOST: Code = busy(
            "RIVET_STATE_LEASE_LOST",
            "wait for the other `rivet load` or `rivet compact` of that table to end, then run again; nothing was written to the warehouse",
        );
        /// A batch run's export lease stopped being its own while it ran, so it publishes no manifest and no `_SUCCESS`.
        pub const STATE_RUN_LEASE_LOST: Code = busy(
            "RIVET_STATE_RUN_LEASE_LOST",
            "run the export again: this run lost its lease (another run took it over while this one was stalled, or the state did not answer until the lease expired) and published no manifest and no `_SUCCESS` after that",
        );
        /// `rivet plan` could not read the source it plans over (no connection, a refused login, a missing table or collection).
        pub const PLAN_SOURCE_UNREADABLE: Code = environment(
            "RIVET_PLAN_SOURCE_UNREADABLE",
            Retry::ByCause,
            "fix what the message names (the connection, the credentials, or the table the export reads), then run `rivet plan` again",
        );
        /// A preflight met a MongoDB collection the database does not list.
        pub const SOURCE_COLLECTION_NOT_FOUND: Code = environment(
            "RIVET_SOURCE_COLLECTION_NOT_FOUND",
            Retry::Never,
            "correct the export's `table:` (a dotted collection name is written whole), or create the collection",
        );
        /// The relation an export reads does not exist, by the engine's own verdict (dropped, or misspelt in `table:` / `query:`).
        pub const SOURCE_TABLE_NOT_FOUND: Code = environment(
            "RIVET_SOURCE_TABLE_NOT_FOUND",
            Retry::Never,
            "correct the export's `table:` (or the relation its `query:` reads), or remove the export from `exports:` if the table was dropped on purpose",
        );
        /// The bucket or container a cloud destination names does not exist.
        pub const DEST_CONTAINER_NOT_FOUND: Code = environment(
            "RIVET_DEST_CONTAINER_NOT_FOUND",
            Retry::Never,
            "create the bucket or container, or correct `destination.bucket`",
        );
        /// A relative local `destination.path` names a directory beside the config since 0.32, while the one under the working directory (where a release before 0.32 wrote it) still holds the export's files.
        pub const DEST_RELATIVE_PATH_MOVED: Code = refusal(
            "RIVET_DEST_RELATIVE_PATH_MOVED",
            "move the export's files from the directory under the working directory to the one beside the config, or make `destination.path` absolute",
        );
        /// `run --resume` met a destination prefix that already holds a complete export.
        pub const DEST_ALREADY_COMPLETE: Code = refusal(
            "RIVET_DEST_ALREADY_COMPLETE",
            "pass `--force` with `--resume` to continue an interrupted run or, with none, run as a plain run does (new parts beside the complete export); or use another destination prefix",
        );
        pub const LOAD_VALUE_OUT_OF_TARGET_RANGE: Code = refusal(
            "RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE",
            "the warehouse type cannot hold this value; declare a wider type (e.g. String) for the column, or fix the source value",
        );
        pub const LOAD_COUNT_MISMATCH: Code = integrity(
            "RIVET_LOAD_COUNT_MISMATCH",
            "compare the counts the message names with the run's manifest before re-running; the source is kept",
        );
        /// A load or compact found its table lease lost after it had written the warehouse.
        pub const LOAD_LEASE_LOST_DURING_WRITE: Code = integrity(
            "RIVET_LOAD_LEASE_LOST_DURING_WRITE",
            "compare the warehouse table with the source before relying on it: another load or compact may have written it at the same time; the next `rivet load` loads the same runs again",
        );
        pub const LOAD_ADOPTION_COLUMN_MISMATCH: Code = refusal(
            "RIVET_LOAD_ADOPTION_COLUMN_MISMATCH",
            "give the table the columns the message names (its old name back to a renamed one, or `ALTER TABLE … ADD COLUMN`) and re-run; do not rename the table aside",
        );
        pub const LOAD_TARGET_NOT_RIVETS: Code = refusal(
            "RIVET_LOAD_TARGET_NOT_RIVETS",
            "the warehouse object exists and this state DB has no record of a successful rivet load into it: run `rivet state move-target` when its server has a new address, else drop it, or rename it when it is a table, or load into another table",
        );
        /// A table, column or key name the loader splices into SQL is not a plain identifier.
        pub const LOAD_IDENTIFIER_UNSAFE: Code = usage(
            "RIVET_LOAD_IDENTIFIER_UNSAFE",
            "rename the column or table in the source, or alias it in the export's `query:`, to a plain identifier ([A-Za-z_][A-Za-z0-9_]*)",
        );
        /// A `pk`, `cluster_by`, partition or cursor column the export does not deliver, or the target cannot use.
        pub const LOAD_KEY_COLUMN_INVALID: Code = usage(
            "RIVET_LOAD_KEY_COLUMN_INVALID",
            "name only columns the export delivers, in a type and number the target takes, under `pk:` / `cluster_by:` / `partition:` in the export's `load:` block (or add the column to the export's SELECT), as the message names",
        );
        /// A keyed load's pk or order column lands as a type that does not order or tell rows apart as the source does.
        pub const LOAD_KEY_COLUMN_LANDS_INEXACT: Code = refusal(
            "RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT",
            "declare the column under `columns:` with a type that keeps its order and every digit (`decimal(p,s)`, `timestamp_ns`), or cast it in the export's `query:`, as the message names",
        );
        /// An append load (CDC, incremental, continued key) has no primary key for its dedup.
        pub const LOAD_PRIMARY_KEY_MISSING: Code = usage(
            "RIVET_LOAD_PRIMARY_KEY_MISSING",
            "declare the key under the export's `load:` block, e.g. `pk: [id]`",
        );
        /// A source column carries a `__` name rivet owns in a change log or base table.
        pub const LOAD_RESERVED_COLUMN: Code = usage(
            "RIVET_LOAD_RESERVED_COLUMN",
            "rename or exclude the column in the export's query, or load the table with `mode: full`",
        );
        /// A column name with Cyrillic look-alike letters the load cannot rename for this target.
        pub const LOAD_LOOKALIKE_COLUMN: Code = usage(
            "RIVET_LOAD_LOOKALIKE_COLUMN",
            "rename the column with Cyrillic look-alike letters in the source to Latin letters, as the message names",
        );
        /// Two exports of one config resolve to the same warehouse object, or two columns of one export to the same column.
        pub const LOAD_TARGET_COLLISION: Code = usage(
            "RIVET_LOAD_TARGET_COLLISION",
            "give an export with `query:` another `name:` and `prefix:`, or load one of the two into another dataset, schema or database with a config of its own; of two columns with one name, rename one in the source or in a `query:`",
        );
        /// A `destination.prefix` the load cannot list the way the export wrote it.
        pub const LOAD_STAGING_PREFIX_INVALID: Code = usage(
            "RIVET_LOAD_STAGING_PREFIX_INVALID",
            "set a non-empty `destination.prefix` with no `{date}` or `{run_id}` above `{partition}`, and a literal segment before `{partition}`",
        );
        /// An export with `load:` staged to a destination type the load target does not read.
        pub const LOAD_DESTINATION_TYPE_UNSUPPORTED: Code = usage(
            "RIVET_LOAD_DESTINATION_TYPE_UNSUPPORTED",
            "stage the export to a destination the target reads (GCS; ClickHouse also S3 and Azure), or drop the `load:` block",
        );
        /// One Parquet file spans more partitions than one BigQuery load job may write.
        pub const LOAD_PARTITION_BUDGET_EXCEEDED: Code = usage(
            "RIVET_LOAD_PARTITION_BUDGET_EXCEEDED",
            "partition by a coarser `granularity`, or export a narrower range per run, as the message names",
        );
        /// More files than one Snowflake COPY takes.
        pub const LOAD_FILE_LIMIT_EXCEEDED: Code = usage(
            "RIVET_LOAD_FILE_LIMIT_EXCEEDED",
            "load after fewer runs, or write fewer, larger parts (lower the export's parallelism)",
        );
        /// A column whose type does not map to the load target.
        pub const LOAD_COLUMN_TYPE_UNSUPPORTED: Code = usage(
            "RIVET_LOAD_COLUMN_TYPE_UNSUPPORTED",
            "CAST or drop the column in the export's `query:`, or add a `columns:` override to a type the target takes",
        );
        /// `load.ca_file` holds no certificate.
        pub const LOAD_TLS_CA_INVALID: Code = usage(
            "RIVET_LOAD_TLS_CA_INVALID",
            "point `load.ca_file` at a PEM bundle holding the server's CA certificate",
        );
        /// The newest run exported no rows, and the target cannot be emptied to match.
        pub const LOAD_EMPTY_RUN_UNSUPPORTED: Code = refusal(
            "RIVET_LOAD_EMPTY_RUN_UNSUPPORTED",
            "TRUNCATE the warehouse table by hand, or keep its previous rows knowingly; nothing was written",
        );
        /// The runs to load are not complete under the prefix: no Success manifest, or parts gone or changed since the run.
        pub const LOAD_RUN_NOT_LOADABLE: Code = refusal(
            "RIVET_LOAD_RUN_NOT_LOADABLE",
            "follow the remedy the message prints for the export's mode, so that a complete run (a Success manifest and every part it declares) is under the prefix the load reads, then load",
        );
        /// An object under the staging prefix a rivet export did not write: an unsafe name, an oversized manifest, a broken Parquet file.
        pub const LOAD_STAGING_OBJECT_UNSAFE: Code = refusal(
            "RIVET_LOAD_STAGING_OBJECT_UNSAFE",
            "investigate the staging bucket: remove the object the message names, then re-run the export and the load",
        );
        /// A prefix or target table shared by two exports or two sources.
        pub const LOAD_SOURCES_SHARED: Code = refusal(
            "RIVET_LOAD_SOURCES_SHARED",
            "give each export and each source its own destination prefix and its own target table",
        );
        /// A source column renamed between runs that are still unloaded.
        pub const LOAD_COLUMN_RESPELLED: Code = refusal(
            "RIVET_LOAD_COLUMN_RESPELLED",
            "load the older runs by hand under the old spelling as the message describes, then delete their manifests; every run stays staged",
        );
        /// A time column recorded for the warehouse at microseconds or nanoseconds is now delivered at the other unit.
        pub const LOAD_COLUMN_UNIT_CHANGED: Code = refusal(
            "RIVET_LOAD_COLUMN_UNIT_CHANGED",
            "declare the columns the message names under the export's `columns:` with the type it prints for each; nothing was written",
        );
        /// A column of one table is held under two types whose values do not read equal.
        pub const LOAD_COLUMN_TYPE_CHANGED: Code = refusal(
            "RIVET_LOAD_COLUMN_TYPE_CHANGED",
            "drop the tables the message names where they exist and deliver the whole table again under a new `destination.prefix`, as the message describes; nothing was written",
        );
        /// The warehouse object at the target name is not what this load writes.
        pub const LOAD_TARGET_OBJECT_CONFLICT: Code = refusal(
            "RIVET_LOAD_TARGET_OBJECT_CONFLICT",
            "drop or rename the warehouse object the message names, or align the config with it; nothing was written",
        );
        /// `rivet compact` met a buffer whose base table does not exist.
        pub const LOAD_COMPACT_BASE_MISSING: Code = refusal(
            "RIVET_LOAD_COMPACT_BASE_MISSING",
            "load the backfill first (the `cdc.backfill:` export builds the base), or drop the buffer and set a new `destination.prefix` to discard its changes",
        );
        /// A change log whose partitioning differs from the one the load declares.
        pub const LOAD_CHANGELOG_PARTITION_CHANGED: Code = refusal(
            "RIVET_LOAD_CHANGELOG_PARTITION_CHANGED",
            "keep the change log's partitioning in the config, or rebuild it as the message names (`rivet load --rebuild-changelog`, or by hand where policies must be kept)",
        );
        /// A whole-table pass over a base whose buffer still holds older changes.
        pub const LOAD_BUFFER_NOT_COMPACTED: Code = refusal(
            "RIVET_LOAD_BUFFER_NOT_COMPACTED",
            "run `rivet compact` first if the buffer belongs to the current base, or drop the buffer, then re-run the load",
        );
        /// A CDC re-baseline snapshot over a change log that already holds rows of earlier loads.
        pub const LOAD_REBASELINE_OVER_CHANGES: Code = refusal(
            "RIVET_LOAD_REBASELINE_OVER_CHANGES",
            "TRUNCATE the change log the message names, then re-run the same `rivet load`",
        );
        /// A warehouse table that is gone while the runs to load carry only what changed since.
        pub const LOAD_TARGET_MISSING: Code = refusal(
            "RIVET_LOAD_TARGET_MISSING",
            "put the table or the `load:` database back, or deliver the whole table again as the message names, then load",
        );
        /// A staged CDC part whose positions an older rivet wrote without the order the warehouse versions rows by.
        pub const LOAD_CDC_POSITION_UNORDERABLE: Code = refusal(
            "RIVET_LOAD_CDC_POSITION_UNORDERABLE",
            "re-baseline the stream as the message names (it starts with deleting the checkpoint), then run and load again; nothing was written",
        );
        /// Another `rivet load` or `rivet compact` holds the table's lease.
        pub const LOAD_TABLE_BUSY: Code = busy(
            "RIVET_LOAD_TABLE_BUSY",
            "wait for the other `rivet load` or `rivet compact` of that table to end, then run again",
        );
        /// A manifest whose row count disagrees with its own parts.
        pub const LOAD_MANIFEST_INCONSISTENT: Code = integrity(
            "RIVET_LOAD_MANIFEST_INCONSISTENT",
            "investigate the run's manifest and parts before loading: restore them, else deliver the rows again as `rivet validate` prints for the export's mode",
        );
        /// A run extracted a different number of rows than its source held.
        pub const LOAD_SOURCE_FILE_MISMATCH: Code = integrity(
            "RIVET_LOAD_SOURCE_FILE_MISMATCH",
            "investigate the extract before loading; to accept the drift, set `allow_source_drift: true` in the export's `load:` block",
        );
        /// A warehouse copy or rename that changed the row count.
        pub const LOAD_COPY_COUNT_MISMATCH: Code = integrity(
            "RIVET_LOAD_COPY_COUNT_MISMATCH",
            "compare the tables the message names before re-running; rivet left them for inspection",
        );
        /// The state ledger that decides ownership or what is loaded could not be read.
        pub const LOAD_LEDGER_UNREADABLE: Code = environment(
            "RIVET_LOAD_LEDGER_UNREADABLE",
            Retry::ByCause,
            "restore the state backend (lower `--pool` if workers could not reconnect), then re-run",
        );
        /// A run finished between typing the load and listing its runs, or wrote a file again that the load had checked.
        pub const LOAD_RUN_LANDED_DURING_LOAD: Code = environment(
            "RIVET_LOAD_RUN_LANDED_DURING_LOAD",
            Retry::Always,
            "run `rivet load` again: it types from the newest run",
        );
        /// The warehouse credentials could not be obtained or were not accepted.
        pub const LOAD_WAREHOUSE_AUTH_FAILED: Code = environment(
            "RIVET_LOAD_WAREHOUSE_AUTH_FAILED",
            Retry::ByCause,
            "renew the warehouse credentials (`gcloud auth application-default login`, a service-account key, or the target's connection settings)",
        );
        /// The warehouse refused the load's identity a permission.
        pub const LOAD_WAREHOUSE_ACCESS_DENIED: Code = environment(
            "RIVET_LOAD_WAREHOUSE_ACCESS_DENIED",
            Retry::Never,
            "grant the load's identity the warehouse permission the message names",
        );
        /// The warehouse has no object (dataset, table, job) the request names.
        pub const LOAD_WAREHOUSE_OBJECT_NOT_FOUND: Code = environment(
            "RIVET_LOAD_WAREHOUSE_OBJECT_NOT_FOUND",
            Retry::Never,
            "create the dataset or database the load writes into, or correct the names of the `load:` target",
        );
        /// The warehouse rejected a statement or job.
        pub const LOAD_WAREHOUSE_REJECTED: Code = environment(
            "RIVET_LOAD_WAREHOUSE_REJECTED",
            Retry::ByCause,
            "read the warehouse's reason in the message and fix what it names, then re-run",
        );
        /// rivet stopped waiting for a warehouse job that may still be running.
        pub const LOAD_WAREHOUSE_WAIT_EXPIRED: Code = environment(
            "RIVET_LOAD_WAREHOUSE_WAIT_EXPIRED",
            Retry::Never,
            "check the job the message names in the warehouse before running again, unless the message says rivet cancelled it: it may still be running, and an append would land twice",
        );
        /// The warehouse kept answering with a transient failure, or a job failed with a reason it documents as retryable.
        pub const LOAD_WAREHOUSE_UNAVAILABLE: Code = transient(
            "RIVET_LOAD_WAREHOUSE_UNAVAILABLE",
            "re-run the same command later; the warehouse failed with a transient error (HTTP 5xx or 429, or a job reason it documents as retryable) that rivet's retries did not outlast",
        );
        /// The warehouse answered in a shape rivet does not read.
        pub const LOAD_WAREHOUSE_ANSWER_UNREADABLE: Code = internal(
            "RIVET_LOAD_WAREHOUSE_ANSWER_UNREADABLE",
            "the warehouse answered in a shape rivet does not read — report it with the message",
        );
        /// A load invariant did not hold.
        pub const INTERNAL_LOAD_INVARIANT: Code = internal(
            "RIVET_INTERNAL_LOAD_INVARIANT",
            "a load invariant did not hold — a bug; report it with the message",
        );
        /// `run --validate` found the destination wrong after the export completed.
        pub const VALIDATE_FAILED: Code = integrity(
            "RIVET_VALIDATE_FAILED",
            "run `rivet validate` on the prefix and settle each failed part before loading it; the export itself completed",
        );
        /// `run --validate` could not read the destination back.
        pub const VALIDATE_UNVERIFIED: Code = environment(
            "RIVET_VALIDATE_UNVERIFIED",
            Retry::ByCause,
            "fix the cause the message names (read access to the destination, a destination rivet can read back, or rows in the source), then run `rivet validate`; if the export completed, its parts are already written",
        );
        pub const INTERNAL_VALUE_CONVERTER: Code = internal(
            "RIVET_INTERNAL_VALUE_CONVERTER",
            "a value changed between the source and the written part — a bug; report it with the column's type",
        );
        pub const INTERNAL_SPILL: Code = internal(
            "RIVET_INTERNAL_SPILL",
            "the CDC spill log is inconsistent — a bug or a damaged spill directory; report it and re-run",
        );
        pub const INTERNAL_TYPE_BUILDER: Code = internal(
            "RIVET_INTERNAL_TYPE_BUILDER",
            "a column builder got a type it cannot build — a bug; report it with the column's type",
        );
        /// `rivet load` cannot resolve the config's source, and several sources recorded a spec of the export on this state.
        /// `rivet load` or `rivet compact` on a config with no top-level `load:` block.
        pub const LOAD_BLOCK_MISSING: Code = usage(
            "RIVET_LOAD_BLOCK_MISSING",
            "add a top-level `load: { target, ... }` block naming the warehouse, or run `rivet run` alone",
        );
        pub const LOAD_SPEC_SOURCE_UNRESOLVED: Code = usage(
            "RIVET_LOAD_SPEC_SOURCE_UNRESOLVED",
            "set the source's variable (`url_env:` / `password_env:`) for `rivet load` as for `rivet run`",
        );
        /// A `--export` / `-e` name no export in the config carries.
        pub const CLI_EXPORT_UNKNOWN: Code = usage(
            "RIVET_CLI_EXPORT_UNKNOWN",
            "pass `--export` a name declared under `exports:` in this config",
        );
        /// A `rivet load` / `rivet compact` `--table` that names no warehouse table the config loads.
        pub const CLI_TABLE_UNKNOWN: Code = usage(
            "RIVET_CLI_TABLE_UNKNOWN",
            "pass `--table` a warehouse table this config loads, as the message lists",
        );
        /// `--run-id` names a run of another export than `--export`.
        pub const CLI_RUN_ID_EXPORT_MISMATCH: Code = usage(
            "RIVET_CLI_RUN_ID_EXPORT_MISMATCH",
            "pass the `--export` the run id belongs to, or omit `--run-id`",
        );
        /// An option or mode the command's subject cannot take (`--pool` on a plan artifact, `--prefix` without `--export`, `--resume` with nothing to resume, a mode `reconcile` or `repair` has no partitions for).
        pub const CLI_OPTION_UNSUPPORTED: Code = usage(
            "RIVET_CLI_OPTION_UNSUPPORTED",
            "drop the option, or give the command the config, export or mode it takes, as the message names",
        );
        /// The reconcile report passed to `rivet repair` does not parse or belongs to another export.
        pub const CLI_REPORT_INVALID: Code = usage(
            "RIVET_CLI_REPORT_INVALID",
            "pass the report `rivet reconcile --format json --output <file>` wrote for this export",
        );
        /// A file the command writes for its caller, or its report on stdout, could not be written.
        pub const CLI_OUTPUT_UNWRITABLE: Code = environment(
            "RIVET_CLI_OUTPUT_UNWRITABLE",
            Retry::ByCause,
            "check the output path, its directory's write permission and the free disk space",
        );
        /// A file passed to the command could not be read.
        pub const CLI_INPUT_UNREADABLE: Code = environment(
            "RIVET_CLI_INPUT_UNREADABLE",
            Retry::ByCause,
            "check the path passed to the command and its read permission",
        );
        /// The OS could not say which binary runs, so no child process could be spawned.
        pub const CLI_EXECUTABLE_UNRESOLVED: Code = environment(
            "RIVET_CLI_EXECUTABLE_UNRESOLVED",
            Retry::Never,
            "run rivet from a binary the OS can resolve: not deleted, unmounted or replaced while it runs",
        );
        /// rivet's own test hook raised the fault `RIVET_TEST_ERROR_AT` names.
        pub const CLI_TEST_FAULT_INJECTED: Code = environment(
            "RIVET_CLI_TEST_FAULT_INJECTED",
            Retry::ByCause,
            "unset `RIVET_TEST_ERROR_AT` and `RIVET_TEST_TRANSIENT_ONCE`; the fault is rivet's own test hook, not the source",
        );
        /// Every export in the config is a CDC stream or a backfill recipe, which `rivet plan` does not plan.
        pub const PLAN_NOTHING_TO_PLAN: Code = usage(
            "RIVET_PLAN_NOTHING_TO_PLAN",
            "run the CDC streams and backfill recipes with `rivet run`; `rivet plan` plans batch exports only",
        );
        /// A plan artifact older than 24 h, or whose cursor snapshot the state no longer matches.
        pub const PLAN_ARTIFACT_STALE: Code = refusal(
            "RIVET_PLAN_ARTIFACT_STALE",
            "regenerate the plan with `rivet plan`, or apply it as it is with `rivet apply --force`",
        );
        /// A plan artifact made from an inline `url:` config, whose password was never persisted.
        pub const PLAN_ARTIFACT_NO_CREDENTIALS: Code = usage(
            "RIVET_PLAN_ARTIFACT_NO_CREDENTIALS",
            "re-plan from a config that gives the source `url_env:` or `url_file:`",
        );
        /// A plan whose destination still holds `{partition}`: a sealed artifact carries no `partition_by` expansion.
        pub const PLAN_PARTITION_TOKEN_UNEXPANDED: Code = usage(
            "RIVET_PLAN_PARTITION_TOKEN_UNEXPANDED",
            "run the config (`rivet apply <config.yaml>` or `rivet run`), or drop `{partition}` from the destination",
        );
        /// A plan-level compatibility rule rejected the export.
        pub const PLAN_REJECTED: Code = usage(
            "RIVET_PLAN_REJECTED",
            "fix the config so the rule the message names passes; `rivet check` reports the same rules",
        );
        /// Auto-sized range windows over a key so sparse the plan would make thousands of near-empty windows, or more than the window ceiling.
        pub const PLAN_CHUNK_KEY_SPARSE: Code = usage(
            "RIVET_PLAN_CHUNK_KEY_SPARSE",
            "set an explicit `chunk_count:` (or a larger `chunk_size:`), page by `chunk_by_key:`, or use `mode: full`",
        );
        /// A range or date `chunk_column` (or a `--pool --split` key) with NULL values, which every window's predicate would drop.
        pub const PLAN_CHUNK_KEY_NULL: Code = refusal(
            "RIVET_PLAN_CHUNK_KEY_NULL",
            "chunk on a NOT NULL column, drop the NULL rows with `WHERE <column> IS NOT NULL` in the query, or use `mode: full`",
        );
        /// An incremental `cursor_column` that can hold NULL, whose NULL rows the cursor would deliver once and never again.
        pub const PLAN_CURSOR_NULLABLE: Code = refusal(
            "RIVET_PLAN_CURSOR_NULLABLE",
            "make the cursor column NOT NULL, leave its NULL rows out as the message says, or set `incremental_cursor_mode: coalesce` with a NOT NULL `cursor_fallback_column:` that grows together with the cursor and run `rivet state reset -c <config> --export <name>` once",
        );
        /// An incremental `cursor_column` of a type the cursor cannot render, so it could never advance.
        pub const PLAN_CURSOR_TYPE_UNSUPPORTED: Code = refusal(
            "RIVET_PLAN_CURSOR_TYPE_UNSUPPORTED",
            "use an integer, decimal, text, date, timestamp or uuid `cursor_column:`, or use `mode: full`, or `mode: chunked` where the table has a key",
        );
        /// `settle.column` names a column that is not a date or timestamp.
        pub const CONFIG_SETTLE_COLUMN_NOT_TEMPORAL: Code = usage(
            "RIVET_CONFIG_SETTLE_COLUMN_NOT_TEMPORAL",
            "point `settle.column` at a date or timestamp column, or omit it to settle on the cursor",
        );
        /// A validation asked of an export whose `verify: content` its destination can never meet.
        pub const CONFIG_VERIFY_CONTENT_UNAVAILABLE: Code = usage(
            "RIVET_CONFIG_VERIFY_CONTENT_UNAVAILABLE",
            "set `verify: size`, or do not ask for the validation (`run` without `--validate` / `--reconcile`; `validate --depth light`)",
        );
        /// A `--pool --split` export whose destination holds a run-varying placeholder, so a split resume could not find its prior partition.
        pub const CONFIG_SPLIT_PREFIX_UNSTABLE: Code = usage(
            "RIVET_CONFIG_SPLIT_PREFIX_UNSTABLE",
            "give the split export a destination without run-varying placeholders (`{export}` and `{table}` are stable)",
        );
        /// An export named like a synthesized split unit (`<export>#<n>`).
        pub const CONFIG_EXPORT_NAME_RESERVED: Code = usage(
            "RIVET_CONFIG_EXPORT_NAME_RESERVED",
            "rename the export: `<name>#<n>` names are reserved for split units",
        );
        /// A SQL Server CDC export whose `table:` and `capture_instance:` name different relations.
        pub const CONFIG_CDC_CAPTURE_INSTANCE_MISMATCH: Code = usage(
            "RIVET_CONFIG_CDC_CAPTURE_INSTANCE_MISMATCH",
            "set `table:` to the relation the capture instance emits, or point `capture_instance:` at the table you meant",
        );
        /// A single cell larger than `tuning.max_value_mb`.
        pub const SOURCE_VALUE_TOO_LARGE: Code = usage(
            "RIVET_SOURCE_VALUE_TOO_LARGE",
            "raise `tuning.max_value_mb`, or set it to 0 to disable the guard",
        );
        /// A keyset page ended on the key value it started after: the key's rendering is coarser than its values, so the seek cannot advance.
        pub const SOURCE_KEYSET_KEY_COARSE: Code = refusal(
            "RIVET_SOURCE_KEYSET_KEY_COARSE",
            "page on a unique key rivet reads exactly: an integer, text, uuid or date column, or a timestamp at microsecond precision or coarser; else use `mode: full`",
        );
        /// `rivet reconcile` found no chunk run recorded for the export.
        pub const STATE_CHUNK_RUN_MISSING: Code = usage(
            "RIVET_STATE_CHUNK_RUN_MISSING",
            "set `chunk_checkpoint: true` and run the export before `rivet reconcile`",
        );
        /// A plain run met an unfinished chunk checkpoint run of its export.
        pub const STATE_CHUNK_RUN_UNFINISHED: Code = refusal(
            "RIVET_STATE_CHUNK_RUN_UNFINISHED",
            "`rivet run … --resume` continues the unfinished chunk run; `rivet state reset-chunks` abandons it",
        );
        /// `rivet repair` found no `manifest.json` at the destination prefix to record the repair parts in.
        pub const DEST_MANIFEST_MISSING: Code = usage(
            "RIVET_DEST_MANIFEST_MISSING",
            "finish the export (a complete run writes `manifest.json` at the prefix) before `rivet repair`",
        );
        /// The destination answered a read, a write or a listing with a failure.
        pub const DEST_REQUEST_FAILED: Code = environment(
            "RIVET_DEST_REQUEST_FAILED",
            Retry::ByCause,
            "check the destination the message names: its bucket or directory, the credential's rights on it, the free space and the network path",
        );
        /// A write to the destination prefix failed (a part, the manifest or `_SUCCESS`), so no manifest names the parts already there.
        pub const DEST_MANIFEST_NOT_WRITTEN: Code = environment(
            "RIVET_DEST_MANIFEST_NOT_WRITTEN",
            Retry::ByCause,
            "restore write access to the destination prefix and run again; until a run completes, no manifest names the parts already there",
        );
        /// The run delivered: its parts and a manifest that names them are at the destination, and the manifest's second copy or `_SUCCESS` could not be written.
        pub const DEST_SUCCESS_MARKER_NOT_WRITTEN: Code = environment(
            "RIVET_DEST_SUCCESS_MARKER_NOT_WRITTEN",
            Retry::ByCause,
            "restore write access to the destination prefix and run again: the data is delivered and a manifest names it, so a rerun is safe and writes `_SUCCESS`",
        );
        /// A control artifact the destination listed a moment earlier is gone.
        pub const DEST_OBJECT_NOT_FOUND: Code = environment(
            "RIVET_DEST_OBJECT_NOT_FOUND",
            Retry::Always,
            "run again: the object vanished between rivet's two reads of it; if it repeats, check what else writes to the prefix",
        );
        /// A part's local checksum differs from the one the store reported after upload.
        pub const DEST_UPLOAD_CORRUPTED: Code = environment(
            "RIVET_DEST_UPLOAD_CORRUPTED",
            Retry::Always,
            "run again: the part is uploaded afresh; if it repeats, check the network path and any proxy in front of the destination",
        );
        /// A split resume could not list the destination prefix it reconstructs its partition from.
        pub const DEST_PREFIX_UNLISTABLE: Code = environment(
            "RIVET_DEST_PREFIX_UNLISTABLE",
            Retry::ByCause,
            "restore list access to the destination prefix and retry the resume",
        );
        /// A part a dead run left in the destination could not be listed or removed, so this run would deliver its rows twice.
        pub const DEST_DEAD_RUN_PART_UNREMOVABLE: Code = environment(
            "RIVET_DEST_DEAD_RUN_PART_UNREMOVABLE",
            Retry::ByCause,
            "restore list access to the destination and run again; if the message names parts that could not be removed, delete those files by hand before the next run, which does not look for them again",
        );
        /// A part a checkpoint committed is gone from the destination, so a manifest naming it would declare absent rows.
        pub const DEST_COMMITTED_PART_GONE: Code = refusal(
            "RIVET_DEST_COMMITTED_PART_GONE",
            "`rivet state reset -c <config> --export <name>` (keyset, or a finished export a resume refuses) or `rivet state reset-chunks` (range chunks) so the range is re-read, then run plain; or export into a fresh prefix",
        );
        /// A manifest at the prefix that does not parse, or is far larger than one rivet writes.
        pub const DEST_CONTROL_ARTIFACT_INVALID: Code = refusal(
            "RIVET_DEST_CONTROL_ARTIFACT_INVALID",
            "inspect the manifest at the prefix: one rivet wrote parses and is small; restore or remove it, then run again",
        );
        /// Under `validate: true`, a part just written does not hold the rows the sink counted.
        pub const DEST_PART_ROWS_MISMATCH: Code = integrity(
            "RIVET_DEST_PART_ROWS_MISMATCH",
            "stop and report it: a writer bug or a damaged disk; the part was not committed",
        );
        /// One or more units (chunks, keyset ranges, child exports) of the run failed and none carries its own code or class; the message lists each cause.
        pub const RUN_UNITS_FAILED: Code = environment(
            "RIVET_RUN_UNITS_FAILED",
            Retry::ByCause,
            "fix the first cause the message names and run again; a checkpointed run resumes from where it stopped",
        );
        /// The run could not write or read back a part in its temporary directory.
        pub const RUN_PART_NOT_WRITTEN: Code = environment(
            "RIVET_RUN_PART_NOT_WRITTEN",
            Retry::ByCause,
            "free space in the temporary directory (`TMPDIR`) and check its write permission, then run again; no part of the failed write reached the destination",
        );
        /// The rows a run or `rivet reconcile` counted disagree with the source.
        pub const RUN_RECONCILE_MISMATCH: Code = integrity(
            "RIVET_RUN_RECONCILE_MISMATCH",
            "compare the counts the output names before loading the run: rows changed in the source while the export read it, or rows are missing",
        );
        /// A `quality:` check with severity `fail` did not pass.
        pub const RUN_QUALITY_FAILED: Code = integrity(
            "RIVET_RUN_QUALITY_FAILED",
            "check the rows the message names at the source, or change the export's `quality:` rule if it is wrong; `rivet load` does not read the run",
        );
        /// A transient failure after part of the export was written: a retry inside the run would deliver rows twice.
        pub const RUN_RETRY_WOULD_DUPLICATE: Code = integrity(
            "RIVET_RUN_RETRY_WOULD_DUPLICATE",
            "run `rivet run` again: it delivers every row the failed run was to deliver, and the files of the failed run belong to no delivery",
        );
        /// The source's columns changed and the export sets `on_schema_drift: fail`.
        pub const RUN_SCHEMA_DRIFT: Code = drift(
            "RIVET_RUN_SCHEMA_DRIFT",
            "review the columns the message counts, then set `on_schema_drift: warn` to accept them, or put the source table back",
        );
        /// A name of the table stands for another column than in the rows delivered before, which an incremental run does not read again.
        pub const RUN_COLUMN_REPLACED: Code = drift(
            "RIVET_RUN_COLUMN_REPLACED",
            "run `rivet state accept` when the rows delivered before are right as they are, or `rivet state reset` to read the whole table again",
        );
        /// `run --reconcile` could not obtain the source count to compare.
        pub const RUN_RECONCILE_UNVERIFIED: Code = environment(
            "RIVET_RUN_RECONCILE_UNVERIFIED",
            Retry::ByCause,
            "run the export again, or drop `--reconcile`; the parts are at the destination, but the run is recorded failed and `rivet load` does not read them",
        );
        /// A `quality:` rule could not be graded over the rows an earlier attempt wrote.
        pub const RUN_QUALITY_UNVERIFIED: Code = environment(
            "RIVET_RUN_QUALITY_UNVERIFIED",
            Retry::ByCause,
            "run the export again from the start, without `--resume`; the run is recorded failed and `rivet load` does not read it",
        );
        /// A run invariant did not hold.
        pub const INTERNAL_RUN_INVARIANT: Code = internal(
            "RIVET_INTERNAL_RUN_INVARIANT",
            "a run invariant did not hold — a bug; report it with the message",
        );
        /// A source URL rivet cannot parse into scheme, credentials, host, port and database.
        pub const CONFIG_SOURCE_URL_INVALID: Code = usage(
            "RIVET_CONFIG_SOURCE_URL_INVALID",
            "write the source URL in the form the message shows (`<scheme>://user:password@host:port/<database or service>`)",
        );
        /// A setting the configured source type does not support (an Oracle `tls.ca_file`, a MongoDB `query:`).
        pub const CONFIG_SOURCE_OPTION_UNSUPPORTED: Code = usage(
            "RIVET_CONFIG_SOURCE_OPTION_UNSUPPORTED",
            "remove the setting the message names: this source type does not support it",
        );
        /// A `source.type` this binary was built without.
        pub const CONFIG_SOURCE_FEATURE_MISSING: Code = usage(
            "RIVET_CONFIG_SOURCE_FEATURE_MISSING",
            "run a rivet built with the feature the message names (the release binaries include it)",
        );
        /// A CDC `table:` that does not name exactly one base table the engine's log can route changes to.
        pub const SOURCE_CDC_TABLE_UNRESOLVED: Code = usage(
            "RIVET_SOURCE_CDC_TABLE_UNRESOLVED",
            "set `table:` to the one base table the capture follows, qualified `schema.table` as the catalog spells it, as the message explains",
        );
        /// A table the CDC reader cannot decode as a whole (Oracle: a column type, name length or width LogMiner does not mine).
        pub const SOURCE_CDC_TABLE_UNSUPPORTED: Code = usage(
            "RIVET_SOURCE_CDC_TABLE_UNSUPPORTED",
            "export the table in batch (`mode: full`, naming in `query:` only the columns batch reads), or capture a table the message's supported list covers",
        );
        /// A `columns_from: grants` table whose account may read no column, or not its key.
        pub const SOURCE_COLUMNS_UNREADABLE: Code = usage(
            "RIVET_SOURCE_COLUMNS_UNREADABLE",
            "grant the account `SELECT` on the columns the message names (at least the key), or on MongoDB create the `$project` view the message describes, or drop the table from the export",
        );
        /// A `columns_from: grants` stream met a grant change that alters what it may deliver.
        pub const SOURCE_CDC_GRANTS_CHANGED: Code = transient(
            "RIVET_SOURCE_CDC_GRANTS_CHANGED",
            "re-run: the next run reads the new grants and resumes from the checkpoint, so nothing is lost",
        );
        /// One source transaction larger than the in-memory buffer cap.
        pub const SOURCE_CDC_TRANSACTION_TOO_LARGE: Code = usage(
            "RIVET_SOURCE_CDC_TRANSACTION_TOO_LARGE",
            "split the source transaction, or raise RIVET_CDC_MAX_TX_ROWS / RIVET_CDC_MAX_TX_BYTES when a transaction this large is expected",
        );
        /// A query column that must be re-read through a conversion but whose name an outer query cannot reference.
        pub const SOURCE_QUERY_COLUMN_UNREFERENCEABLE: Code = usage(
            "RIVET_SOURCE_QUERY_COLUMN_UNREFERENCEABLE",
            "give the column an alias in the export's `query:` (e.g. `... AS row_id`)",
        );
        /// The async runtime a driver runs on could not be built: the process is out of descriptors or threads.
        pub const SOURCE_RUNTIME_UNAVAILABLE: Code = environment(
            "RIVET_SOURCE_RUNTIME_UNAVAILABLE",
            Retry::ByCause,
            "the process could not start the async runtime its driver needs (out of file descriptors or threads): raise the open-files limit (`ulimit -n`) or lower parallelism, then rerun",
        );
        /// The connection to the source could not be opened: no route, a refused login, a failed handshake.
        pub(crate) const SOURCE_CONNECT_FAILED: Code = environment(
            "RIVET_SOURCE_CONNECT_FAILED",
            Retry::ByCause,
            "check the host, port, credentials and TLS settings in the source URL; the driver's own words follow the colon",
        );
        /// A statement the source refused or a session that broke under it; the server's words are kept.
        pub const SOURCE_QUERY_FAILED: Code = environment(
            "RIVET_SOURCE_QUERY_FAILED",
            Retry::ByCause,
            "fix what the server's words name (the statement, the login's rights on the object, or the session), then run again",
        );
        /// The spill directory's filesystem refused `flock`, which the spill sweep relies on.
        pub const SOURCE_CDC_SPILL_UNLOCKABLE: Code = environment(
            "RIVET_SOURCE_CDC_SPILL_UNLOCKABLE",
            Retry::ByCause,
            "point RIVET_CDC_SPILL_DIR at a local, flock-capable filesystem, or raise the rollover memory cap so the transaction stays in memory",
        );
        /// A spill log could not be flushed to disk.
        pub const SOURCE_CDC_SPILL_UNWRITABLE: Code = environment(
            "RIVET_SOURCE_CDC_SPILL_UNWRITABLE",
            Retry::ByCause,
            "free space on the spill directory's filesystem (RIVET_CDC_SPILL_DIR, else beside the checkpoint) and check its write permission, then re-run",
        );
        /// A source reader invariant did not hold: a driver answer, a log message or a position in a shape rivet never produces.
        pub const INTERNAL_SOURCE_INVARIANT: Code = internal(
            "RIVET_INTERNAL_SOURCE_INVARIANT",
            "a source reader invariant did not hold — a bug; report it with the message",
        );
        /// A MongoDB `_id` set a type-bracketed `$gt` seek cannot page over (NaN, or more than one BSON type).
        pub const SOURCE_KEYSET_KEY_UNORDERED: Code = refusal(
            "RIVET_SOURCE_KEYSET_KEY_UNORDERED",
            "remove `page_size`, `resume` and `parallel` so the collection is read in one ordered scan, or fix the `_id` values the message names",
        );
        /// A MongoDB collection under a keyed load holds `_id` values of more than one BSON type.
        pub const SOURCE_ID_TYPES_MIXED: Code = refusal(
            "RIVET_SOURCE_ID_TYPES_MIXED",
            "re-baseline the stream as the message says, so that its rows carry the type of each `_id` and its load keys on it, or load the collection with `mode: full` under a `destination.prefix` of its own",
        );
        /// An option given a value in a form it does not take (`--format`, `--mode`, `--date`, `--param`).
        pub const CLI_VALUE_INVALID: Code = usage(
            "RIVET_CLI_VALUE_INVALID",
            "pass the option a value in the form the message names",
        );
        /// A `--run-id` no run-status row carries.
        pub const CLI_RUN_ID_UNKNOWN: Code = usage(
            "RIVET_CLI_RUN_ID_UNKNOWN",
            "pass a run id `rivet state runs -c <config>` lists",
        );
        /// `rivet check` or `rivet doctor` ended with a failed check; each is printed above the stop.
        pub const CLI_PREFLIGHT_FAILED: Code = usage(
            "RIVET_CLI_PREFLIGHT_FAILED",
            "fix each check the output above names, then run the command again",
        );
        /// `rivet doctor` met a transient fault on a probe, so the verdict is not a verdict on the config.
        pub const CLI_PREFLIGHT_UNVERIFIED: Code = environment(
            "RIVET_CLI_PREFLIGHT_UNVERIFIED",
            Retry::ByCause,
            "run `rivet doctor` again once the source or destination the output names answers",
        );
        /// A `target:` (or `--target`) naming no warehouse rivet types for.
        pub const CONFIG_TARGET_UNKNOWN: Code = usage(
            "RIVET_CONFIG_TARGET_UNKNOWN",
            "set `target:` (or `--target`) to one of the names the message lists",
        );
        /// `tls.ca_file` or `destination.ca_file` cannot be read or holds no PEM certificate.
        pub const CONFIG_TLS_CA_INVALID: Code = usage(
            "RIVET_CONFIG_TLS_CA_INVALID",
            "point `tls.ca_file` (or `destination.ca_file`) at a readable PEM file holding the CA certificate",
        );
        /// A column of a type the export's file format cannot write (CSV: a nested type; Parquet: a negative decimal scale).
        pub const CONFIG_FORMAT_COLUMN_UNSUPPORTED: Code = usage(
            "RIVET_CONFIG_FORMAT_COLUMN_UNSUPPORTED",
            "change `format:`, or cast or drop the column in the export's query",
        );
        /// A source column named like a column `meta_columns` adds.
        pub const CONFIG_META_COLUMN_COLLISION: Code = usage(
            "RIVET_CONFIG_META_COLUMN_COLLISION",
            "alias the source column in a `query:`, or turn the colliding meta column off",
        );
        /// A `row_hash` or `quality.unique_columns` column of a type rivet has no canonical form for.
        pub const CONFIG_CANON_TYPE_UNSUPPORTED: Code = usage(
            "RIVET_CONFIG_CANON_TYPE_UNSUPPORTED",
            "leave the column out of the gate the message names, or cast it in the query",
        );
        /// A `quality:` check naming a column the export does not project.
        pub const CONFIG_QUALITY_COLUMN_UNKNOWN: Code = usage(
            "RIVET_CONFIG_QUALITY_COLUMN_UNKNOWN",
            "name columns the export projects under `quality:`, or add them to the query",
        );
        /// A `columns:` override type rivet does not parse, or a decimal precision or scale out of range.
        pub const CONFIG_COLUMN_OVERRIDE_TYPE_INVALID: Code = usage(
            "RIVET_CONFIG_COLUMN_OVERRIDE_TYPE_INVALID",
            "give the `columns:` override one of the type names the message lists, with `decimal(precision,scale)` in range",
        );
        /// A cloud destination lacking a key its type requires (`bucket`).
        pub const CONFIG_DESTINATION_SETTING_MISSING: Code = usage(
            "RIVET_CONFIG_DESTINATION_SETTING_MISSING",
            "set the destination key the message names",
        );
        /// A destination credential that is malformed, expired or refused by the provider's token endpoint.
        pub const DEST_CREDENTIALS_INVALID: Code = environment(
            "RIVET_DEST_CREDENTIALS_INVALID",
            Retry::ByCause,
            "issue the destination a fresh, complete credential: a new SAS, or name a service-account key file as `credentials_file` (leave `credentials_file` out to use gcloud ADC)",
        );
        /// The destination prefix holds a manifest of another export mode (batch beside CDC).
        pub const DEST_PREFIX_MODE_MISMATCH: Code = refusal(
            "RIVET_DEST_PREFIX_MODE_MISMATCH",
            "give the export its own destination prefix; a batch and a CDC export must not share one",
        );
        /// The destination prefix holds the manifest of another export (or another split window).
        pub const DEST_PREFIX_FOREIGN_EXPORT: Code = refusal(
            "RIVET_DEST_PREFIX_FOREIGN_EXPORT",
            "give the export its own destination prefix",
        );
        /// The object-store I/O runtime could not start: the OS refused a thread or a file descriptor.
        pub const DEST_IO_RUNTIME_UNAVAILABLE: Code = environment(
            "RIVET_DEST_IO_RUNTIME_UNAVAILABLE",
            Retry::ByCause,
            "raise the process's thread and open-file limits, or lower the export parallelism, then run again",
        );
        /// Google's token endpoint answered a grant with a transient failure (HTTP 408, 429 or 5xx) or could not be reached, through every retry.
        pub const DEST_TOKEN_ENDPOINT_UNAVAILABLE: Code = transient(
            "RIVET_DEST_TOKEN_ENDPOINT_UNAVAILABLE",
            "re-run the same command later; Google's token endpoint failed with a transient error (HTTP 408, 429 or 5xx, or no answer) that rivet's retries did not outlast, and the credential itself was not refused",
        );
        /// `rivet init -o` would write a CDC checkpoint that exists, or a checkpoint or destination another config names.
        pub const INIT_CDC_NAME_TAKEN: Code = refusal(
            "RIVET_INIT_CDC_NAME_TAKEN",
            "write the config under another `-o` name: the stem names its checkpoint and destination",
        );
        /// `rivet init -o` met a config at the output path.
        pub const INIT_CONFIG_EXISTS: Code = refusal(
            "RIVET_INIT_CONFIG_EXISTS",
            "move the existing config aside, or write elsewhere with `-o <new-path>`",
        );
        /// `rivet init --table` found no columns for the table.
        pub const INIT_TABLE_NOT_FOUND: Code = usage(
            "RIVET_INIT_TABLE_NOT_FOUND",
            "correct `--table` (and `--schema`), or grant the user SELECT on the table",
        );
        /// `rivet init` could not read the column types of a table: a schema scan warns and scaffolds it without a keyset key; a named `--table`, or a scan in which no table could be read, stops.
        pub const INIT_TABLE_UNREADABLE: Code = usage(
            "RIVET_INIT_TABLE_UNREADABLE",
            "grant SELECT on the table or leave it out of init (a schema scan only warns, unless no table in it could be read)",
        );
        /// `rivet init` found no table or view to scaffold.
        pub const INIT_NO_TABLES: Code = usage(
            "RIVET_INIT_NO_TABLES",
            "point `--schema` at a schema the user can read, and loosen `--include` / `--exclude`",
        );
        /// `rivet init` left out every table it found, so the scaffold would hold no export.
        pub const INIT_NOTHING_EXPORTABLE: Code = refusal(
            "RIVET_INIT_NOTHING_EXPORTABLE",
            "fix what each skip reason names (an Oracle CDC skip clears with a batch `--mode`), or init the schema with `--include` naming a table it can export",
        );
        /// A Full load over a `--pool --split` prefix whose parts span more than one split generation.
        pub const LOAD_SPLIT_GENERATIONS_MIXED: Code = refusal(
            "RIVET_LOAD_SPLIT_GENERATIONS_MIXED",
            "load from a fresh destination prefix, or clear the stale split generation, and run again",
        );
        /// A `rivet load` export with no column types recorded in the state DB.
        pub const LOAD_SPEC_MISSING: Code = refusal(
            "RIVET_LOAD_SPEC_MISSING",
            "run `rivet run` for the export the message names so its column types are recorded, then load again; when the run stops, do what its message says first; when `rivet apply --pool --split` wrote the export's destination prefix, empty the prefix before the run",
        );
        /// A JSON-RPC request the MCP server does not understand: an unknown method or tool, or missing params.
        pub const MCP_REQUEST_INVALID: Code = usage(
            "RIVET_MCP_REQUEST_INVALID",
            "send a method and tool name `tools/list` advertises, with `params`",
        );
        /// A plan file that is not one `rivet plan` wrote, or was edited after planning.
        pub const PLAN_ARTIFACT_INVALID: Code = usage(
            "RIVET_PLAN_ARTIFACT_INVALID",
            "pass a plan file `rivet plan` wrote, unedited; run `rivet plan` again to regenerate it",
        );
        /// A chunked export on a table with no key the planner can range-chunk or keyset-page.
        pub const PLAN_CHUNK_KEY_UNUSABLE: Code = usage(
            "RIVET_PLAN_CHUNK_KEY_UNUSABLE",
            "set `chunk_column:` (integer) or `chunk_by_key:` (a NOT NULL unique column of a supported type, or the primary key's columns in order), add such an index, or use `mode: full`",
        );
        /// The state database did not take a statement: a connection, a migration step or a claim failed.
        pub const STATE_BACKEND_FAILED: Code = environment(
            "RIVET_STATE_BACKEND_FAILED",
            Retry::ByCause,
            "check the state database (the SQLite file, or the `RIVET_STATE_URL` server and the role's rights), then run again",
        );
        /// The SQLite state file is not a database.
        pub const STATE_FILE_CORRUPT: Code = environment(
            "RIVET_STATE_FILE_CORRUPT",
            Retry::Never,
            "restore the state file from a backup, or move it aside and run again: rivet rebuilds it, and an export that reads past a stored cursor then stops and says how to go on (one with `{date}` in its destination reads the whole table again)",
        );
        /// `rivet state copy` found no state in the SQLite file it reads.
        pub const STATE_COPY_SOURCE_EMPTY: Code = usage(
            "RIVET_STATE_COPY_SOURCE_EMPTY",
            "name the config whose `.rivet_state.db` holds the state, or its `RIVET_STATE_URL=sqlite:<path>`",
        );
        /// `rivet state accept` named an export with `partition_by` or one of its partition children: their progress is kept per partition, so only a reset applies, unless another spelling of the source holds it.
        pub const STATE_ACCEPT_PARTITIONED: Code = usage(
            "RIVET_STATE_ACCEPT_PARTITIONED",
            "`rivet state reset -c <config> --export <export>` starts every partition of the export over with a full pass; `state accept` keeps the progress of an export that is not partitioned, and of a partitioned one only moves what another spelling of the source holds",
        );
        /// `rivet state copy` was given no PostgreSQL state to copy into.
        pub const STATE_COPY_TARGET_MISSING: Code = usage(
            "RIVET_STATE_COPY_TARGET_MISSING",
            "pass `--to postgresql://…`, or set RIVET_STATE_URL to the PostgreSQL state",
        );
        /// `rivet state copy` found state rows in the PostgreSQL state it would copy into.
        pub const STATE_COPY_TARGET_NOT_EMPTY: Code = refusal(
            "RIVET_STATE_COPY_TARGET_NOT_EMPTY",
            "copy into a PostgreSQL database (or schema) that holds no rivet state",
        );
        /// `rivet state copy` found a live run or load on the SQLite state it reads.
        pub const STATE_COPY_BESIDE_LIVE_RUN: Code = busy(
            "RIVET_STATE_COPY_BESIDE_LIVE_RUN",
            "wait for the run or load the message names, or stop it, then copy again; nothing was copied",
        );
        /// The SQLite state was copied to a PostgreSQL state, and a command would go on from the old file.
        pub const STATE_COPIED_AWAY: Code = refusal(
            "RIVET_STATE_COPIED_AWAY",
            "set RIVET_STATE_URL to the PostgreSQL state the message names; to go back to the file, delete the mark the message names",
        );
        /// A table copied by `rivet state copy` holds another row count than its source.
        pub const STATE_COPY_COUNT_MISMATCH: Code = integrity(
            "RIVET_STATE_COPY_COUNT_MISMATCH",
            "nothing was committed; keep using the SQLite state and report the table the message names",
        );
        /// Another rivet process holds the state migration lock.
        pub const STATE_MIGRATION_LOCKED: Code = environment(
            "RIVET_STATE_MIGRATION_LOCKED",
            Retry::Always,
            "wait for the other rivet process migrating this state database, or the program that keeps it open, to finish, then run again",
        );
        /// A destination or file-writer invariant did not hold.
        pub const INTERNAL_DEST_INVARIANT: Code = internal(
            "RIVET_INTERNAL_DEST_INVARIANT",
            "a destination invariant did not hold — a bug; report it with the message",
        );
        /// A state-store invariant did not hold.
        pub const INTERNAL_STATE_INVARIANT: Code = internal(
            "RIVET_INTERNAL_STATE_INVARIANT",
            "a state-store invariant did not hold — a bug; report it with the message",
        );
    }
}

/// `return Err` with a registered code: drop-in for `anyhow::bail!`, the message unchanged,
/// the code (and so the exit class, via its kind) riding alongside it.
#[macro_export]
macro_rules! rivet_bail {
    ($code:expr, $($arg:tt)*) => {
        return ::core::result::Result::Err(::anyhow::Error::new(
            $crate::facade::error::CodedError::new($code, format!($($arg)*))))
    };
}

/// A config-validation [`rivet_bail!`] (kept for the existing call sites).
#[macro_export]
macro_rules! config_bail {
    ($code:expr, $($arg:tt)*) => {
        return ::core::result::Result::Err(::anyhow::Error::new(
            $crate::facade::error::CodedError::new($code, format!($($arg)*))))
    };
}

/// The exit code a code of `kind` produces (an environment code: by its declared [`Retry`]).
fn kind_exit(kind: ErrorKind) -> &'static str {
    match kind {
        ErrorKind::Usage => "1",
        ErrorKind::Environment(Retry::Never) => "1",
        ErrorKind::Environment(Retry::Always) => "2",
        ErrorKind::Environment(Retry::ByCause) => "2 if its cause is transient, else 1",
        ErrorKind::Refusal => "5",
        ErrorKind::Busy | ErrorKind::Transient => "2",
        ErrorKind::Integrity => "3",
        ErrorKind::Drift => "4",
        ErrorKind::Internal => "6",
    }
}

/// What `rivet validate` found wrong at a destination, under its stable id. A finding ends no process by itself: the exit comes from the [`codes`] entry its verdict is raised as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Finding {
    pub id: &'static str,
    pub action: &'static str,
    /// Whether delivered rows are lost, which a run past its stored progress does not read again.
    pub loses_rows: bool,
}

impl Finding {
    /// The finding `id` and what the operator does about it.
    const fn new(id: &'static str, action: &'static str) -> Self {
        Finding {
            id,
            action,
            loses_rows: false,
        }
    }

    /// The finding `id` over delivered rows that are lost: how they are delivered again depends on the export's mode, which `rivet validate` prints.
    const fn lost(id: &'static str, action: &'static str) -> Self {
        Finding {
            id,
            action,
            loses_rows: true,
        }
    }
}

/// Every finding of `rivet validate`.
pub mod findings {
    use crate::error::Finding;

    pub const PART_MISSING: Finding = Finding::lost(
        "RIVET_VERIFY_PART_MISSING",
        "restore the part from a copy, else deliver its rows again as `rivet validate` prints for the export's mode",
    );
    pub const PART_SIZE_MISMATCH: Finding = Finding::lost(
        "RIVET_VERIFY_PART_SIZE_MISMATCH",
        "the part was cut or replaced after the run: restore it, else deliver its rows again as `rivet validate` prints for the export's mode",
    );
    pub const PART_CHECKSUM_MISMATCH: Finding = Finding::lost(
        "RIVET_VERIFY_PART_CHECKSUM_MISMATCH",
        "the part's bytes changed after the run: restore it, else deliver its rows again as `rivet validate` prints for the export's mode",
    );
    pub const VALUE_CHECKSUM: Finding = Finding::lost(
        "RIVET_VERIFY_VALUE_CHECKSUM",
        "do not load the part: its values are not the ones the run wrote; deliver its rows again as `rivet validate` prints for the export's mode",
    );
    pub const PART_ROW_COUNT: Finding = Finding::lost(
        "RIVET_VERIFY_PART_ROW_COUNT",
        "do not load the part: it holds another number of rows than the manifest says; deliver its rows again as `rivet validate` prints for the export's mode",
    );
    pub const SOURCE_READBACK: Finding = Finding::new(
        "RIVET_VERIFY_SOURCE_READBACK",
        "if the source has changed since the run, run the export again; else grade the files alone with `rivet validate --depth full`",
    );
    pub const SOURCE_READBACK_NOT_AVAILABLE: Finding = Finding::new(
        "RIVET_VERIFY_SOURCE_READBACK_NOT_AVAILABLE",
        "fix what the message names, or use `--depth full`, which does not read the source",
    );
    pub const CDC_POSITION: Finding = Finding::new(
        "RIVET_VERIFY_CDC_POSITION",
        "do not load the prefix: a change is missing or doubled; keep the files and find what else wrote there before the stream runs again",
    );
    pub const SUCCESS_MALFORMED: Finding = Finding::new(
        "RIVET_VERIFY_SUCCESS_MALFORMED",
        "another program wrote `_SUCCESS`: find it, then run the export again",
    );
    pub const SUCCESS_STALE: Finding = Finding::lost(
        "RIVET_VERIFY_SUCCESS_STALE",
        "`manifest.json` was replaced after `_SUCCESS` was written: find what replaced it and restore it, else deliver its rows again as `rivet validate` prints for the export's mode",
    );
    pub const MANIFEST_INCONSISTENT: Finding = Finding::lost(
        "RIVET_VERIFY_MANIFEST_INCONSISTENT",
        "`manifest.json` was cut or edited: restore it, else deliver its rows again as `rivet validate` prints for the export's mode",
    );
    pub const MANIFEST_READ_ERROR: Finding = Finding::new(
        "RIVET_VERIFY_MANIFEST_READ_ERROR",
        "give rivet read access to the destination, then validate again",
    );
    pub const SUCCESS_READ_ERROR: Finding = Finding::new(
        "RIVET_VERIFY_SUCCESS_READ_ERROR",
        "give rivet read access to the destination, then validate again",
    );
    pub const LIST_ERROR: Finding = Finding::new(
        "RIVET_VERIFY_LIST_ERROR",
        "give rivet permission to list the destination, then validate again",
    );
    pub const UNTRACKED_OBJECT: Finding = Finding::new(
        "RIVET_VERIFY_UNTRACKED_OBJECT",
        "a warning: no manifest names the file, so no load reads it; delete it once no run is writing to the prefix",
    );
    pub const CONTENT_UNMET: Finding = Finding::new(
        "RIVET_VERIFY_CONTENT_UNMET",
        "raise `destination.oneshot_budget_mb` above the size of the parts uploading at once and run the export again, or set `verify: size`",
    );
    pub const MANIFEST_REQUIRED: Finding = Finding::new(
        "RIVET_VERIFY_MANIFEST_REQUIRED",
        "run the export, or drop `--prefix` to validate the destination the config names",
    );
    pub const PARTITION_NOT_DELIVERED: Finding = Finding::lost(
        "RIVET_VERIFY_PARTITION_NOT_DELIVERED",
        "the source holds rows for this partition: run the export if they are newer than its last run, else deliver them again as `rivet validate` prints for the export's mode",
    );
    pub const DELIVERY_ABSENT: Finding = Finding::lost(
        "RIVET_VERIFY_DELIVERY_ABSENT",
        "the files of a recorded run are gone: restore them, else deliver its rows again as `rivet validate` prints for the export's mode",
    );
    pub const DELIVERY_UNFINISHED: Finding = Finding::new(
        "RIVET_VERIFY_DELIVERY_UNFINISHED",
        "the run that began at the prefix did not finish and left no manifest: run the export again, then validate",
    );
    pub const MANIFEST_MISSING: Finding = Finding::lost(
        "RIVET_VERIFY_MANIFEST_MISSING",
        "`manifest.json` is gone while `_SUCCESS` stands: restore it, else deliver its rows again as `rivet validate` prints for the export's mode",
    );
    pub const RUN_NOT_SUCCESSFUL: Finding = Finding::new(
        "RIVET_VERIFY_RUN_NOT_SUCCESSFUL",
        "the run that wrote the prefix did not finish: run the export again, then validate",
    );
    pub const VALUE_CHECK_NOT_AVAILABLE: Finding = Finding::new(
        "RIVET_VERIFY_VALUE_CHECK_NOT_AVAILABLE",
        "a warning: the values of this format are not compared; use `format: parquet` to have them checked",
    );
    pub const CHECKSUM_NOT_RECORDED: Finding = Finding::new(
        "RIVET_VERIFY_CHECKSUM_NOT_RECORDED",
        "a warning: the manifest records no checksum for these parts, so their bytes were not compared",
    );
    pub const CELLS_WRITTEN_AS_NULL: Finding = Finding::new(
        "RIVET_VERIFY_CELLS_WRITTEN_AS_NULL",
        "a warning: the source held a zero or partial date, which the file's type cannot carry; repair it in the source, or accept the NULL",
    );

    /// Every finding: the docs page and the guard tests read this one list.
    pub const ALL: &[Finding] = &[
        PART_MISSING,
        PART_SIZE_MISMATCH,
        PART_CHECKSUM_MISMATCH,
        VALUE_CHECKSUM,
        PART_ROW_COUNT,
        SOURCE_READBACK,
        SOURCE_READBACK_NOT_AVAILABLE,
        CDC_POSITION,
        SUCCESS_MALFORMED,
        SUCCESS_STALE,
        MANIFEST_INCONSISTENT,
        MANIFEST_READ_ERROR,
        SUCCESS_READ_ERROR,
        LIST_ERROR,
        UNTRACKED_OBJECT,
        CONTENT_UNMET,
        MANIFEST_REQUIRED,
        PARTITION_NOT_DELIVERED,
        DELIVERY_ABSENT,
        DELIVERY_UNFINISHED,
        MANIFEST_MISSING,
        RUN_NOT_SUCCESSFUL,
        VALUE_CHECK_NOT_AVAILABLE,
        CHECKSUM_NOT_RECORDED,
        CELLS_WRITTEN_AS_NULL,
    ];
}

/// The Markdown error-code reference, generated from [`codes::ALL`].
pub fn codes_markdown() -> String {
    let mut out = String::from(
        "# Error codes\n\n<!-- Generated by `rivet schema errors` from the code registry in \
         src/error.rs. Do not edit. -->\n\nEvery failure rivet names carries a stable \
         `RIVET_<FAMILY>_<NAME>` code: in `--json-errors` output as `code`, and as a `[CODE]` \
         prefix on the text error line. The KIND decides the exit code. An environment code is \
         exit 1 (a fact), exit 2 (its remedy is to run again), or exit 2 only when the typed \
         verdict of the failure it wraps is transient (a driver error number, an io kind or a \
         SQLSTATE); without one it is exit 1, and the words of a message never decide.\n\n\
         | exit | meaning |\n|---|---|\n\
         | 1 | usage — fix the config or the command; retrying fails the same way |\n\
         | 2 | a transient failure, or busy (another live rivet process holds the lease or lock \
         this command needs) — retry the same command |\n\
         | 3 | integrity — the data may be wrong; stop and investigate |\n\
         | 4 | schema drift — the source shape changed; review before re-running |\n\
         | 5 | refusal — rivet stopped on purpose to protect data; a human decides |\n\
         | 6 | internal — an invariant did not hold; a bug, please report it |\n\n\
         | code | kind | exit | what to do |\n|---|---|---|---|\n",
    );
    for c in codes::ALL {
        out.push_str(&format!(
            "| `{}` | {} | {} | {} |\n",
            c.id,
            c.kind.name(),
            kind_exit(c.kind),
            c.action.replace('|', "\\|")
        ));
    }
    out.push_str(
        "\n## Findings of `rivet validate`\n\n`rivet validate` prints one line for each thing it finds, \
         and its JSON names each as `code`. A finding has no exit of its own: one that proves the \
         data wrong makes the command exit 3, one that kept rivet from checking exits 1 or 2, and a \
         warning changes nothing.\n\n| finding | what to do |\n|---|---|\n",
    );
    for f in findings::ALL {
        out.push_str(&format!("| `{}` | {} |\n", f.id, f.action));
    }
    out.push_str(
        "\n## Decided by a value\n\n`rivet check` reads at most the first row of an export that \
         declares `columns:`, so a later value can still raise these codes in `rivet run` or \
         `rivet load` after check passed: check names them in a note on stderr.\n\n",
    );
    for id in VALUE_CODES {
        out.push_str(&format!("- `{id}`\n"));
    }
    out
}

/// The codes only a value the source or warehouse holds raises: `rivet check` reads at most the first row of an export that declares `columns:`, so it names these for the rows it did not read.
pub(crate) const VALUE_CODES: [&str; 2] = [
    codes::SOURCE_VALUE_UNREPRESENTABLE.id,
    codes::LOAD_VALUE_OUT_OF_TARGET_RANGE.id,
];

/// The note `rivet check` prints when an export declares `columns:`: the codes a value it did not read can still raise.
pub fn values_unread_note(declares_columns: bool) -> Option<String> {
    if !declares_columns {
        return None;
    }
    seeded!(
        "check-values-unread-unsaid",
        None,
        Some(format!(
            "note[values-unread]: rivet check reads at most the first row of an export that declares `columns:`; a run may still refuse a value it did not read with {}",
            VALUE_CODES.join(", ")
        ))
    )
}

pub type Result<T> = anyhow::Result<T>;

/// Test helper: `err` carries `code` and classifies to `exit`.
#[cfg(any(test, feature = "testkit"))]
pub fn assert_coded(err: &anyhow::Error, code: &str, exit: i32) {
    assert_eq!(
        (error_code(err), classify_exit(err)),
        (Some(code), exit),
        "{err:#}"
    );
}

#[cfg(test)]
mod tests {
    #[test]
    #[should_panic(expected = "RIVET_LOAD_WAREHOUSE_AUTH_FAILED")]
    fn an_error_of_another_code_fails_the_coded_helper() {
        let err = crate::error::coded(crate::error::codes::LOAD_WAREHOUSE_AUTH_FAILED, "x");
        crate::error::assert_coded(&err, "RIVET_SOURCE_VALUE_UNREPRESENTABLE", 5);
    }

    #[test]
    fn a_preclassified_exit_reads_as_its_class() {
        assert_eq!(
            crate::error::PreclassifiedExit(5).to_string(),
            "exit class 5"
        );
    }

    /// A library error met at a surface exits by the surface's code, and a stop is a refused value only when its site said so.
    #[test]
    fn a_surface_code_fixes_the_exit_and_a_stop_refuses_a_value_only_when_told() {
        use crate::error::{classify_exit, coded, codes};
        let library = std::io::Error::other("cut short");
        let met = anyhow::Error::surfaced(&codes::SOURCE_CDC_CHECKPOINT_INVALID, library);
        assert_eq!(classify_exit(&met), 5);
        let stop = coded(codes::SOURCE_QUERY_FAILED, "the server refused the read");
        assert!(!crate::error::retry::is_value_conversion(&stop));
    }

    /// The cli.md exit-code table lists exactly 0 plus every code an [`ExitClass`] maps to.
    #[test]
    fn the_cli_exit_code_table_lists_every_exit_class() {
        let doc = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/reference/cli.md"),
        )
        .unwrap();
        let table = doc.split_once("## Exit codes").unwrap().1;
        let documented: std::collections::BTreeSet<i32> = table
            .lines()
            .skip_while(|l| !l.starts_with('|'))
            .take_while(|l| l.starts_with('|'))
            .filter_map(|l| l.trim_matches('|').split('|').next()?.trim().parse().ok())
            .collect();
        let expected: std::collections::BTreeSet<i32> = (0..=255)
            .filter(|&c| c == 0 || crate::error::ExitClass::from_code(c).is_some())
            .collect();
        assert_eq!(documented, expected);
    }

    use crate::error::{
        CodedError, ExitClass, classify_exit, coded, codes, codes_markdown, error_code, recoded,
    };
    use anyhow::{Code, ErrorKind, Retry};

    #[test]
    fn every_exit_class_round_trips_through_its_code_and_ranks_distinctly() {
        let all = [
            ExitClass::Generic,
            ExitClass::Retryable,
            ExitClass::DataIntegrity,
            ExitClass::SchemaDrift,
            ExitClass::Refusal,
            ExitClass::Internal,
        ];
        for c in all {
            assert_eq!(ExitClass::from_code(c.code()), Some(c));
        }
        assert_eq!(ExitClass::from_code(0), None);
        assert_eq!(ExitClass::from_code(143), None);
        let ascending = [
            ExitClass::Generic,
            ExitClass::Retryable,
            ExitClass::SchemaDrift,
            ExitClass::Refusal,
            ExitClass::Internal,
            ExitClass::DataIntegrity,
        ];
        for w in ascending.windows(2) {
            assert!(
                w[0].stop_rank() < w[1].stop_rank(),
                "{:?} !< {:?}",
                w[0],
                w[1]
            );
        }
    }

    #[test]
    fn the_codes_table_renders_one_row_per_kind_with_its_exit() {
        let md = codes_markdown();
        for row in [
            "| `RIVET_CONFIG_NO_EXPORTS` | usage | 1 | declare at least one export under `exports:` |",
            "| `RIVET_SOURCE_STATEMENT_TIMEOUT` | environment | 1 | raise `tuning.statement_timeout_s`, or narrow the chunk |",
            "| `RIVET_STATE_SCHEMA_NEWER` | refusal | 5 | upgrade rivet, or point this binary at a state DB it created |",
            "| `RIVET_LOAD_COUNT_MISMATCH` | integrity | 3 | compare the counts the message names with the run's manifest before re-running; the source is kept |",
            "| `RIVET_INTERNAL_SPILL` | internal | 6 | the CDC spill log is inconsistent — a bug or a damaged spill directory; report it and re-run |",
        ] {
            assert!(md.contains(row), "missing row: {row}\n{md}");
        }
    }

    #[test]
    fn check_names_exactly_the_codes_only_a_value_raises() {
        assert_eq!(
            crate::error::VALUE_CODES,
            [
                "RIVET_SOURCE_VALUE_UNREPRESENTABLE",
                "RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE"
            ],
            "a value-decided code is added here on purpose: check names it instead of deciding it"
        );
        assert_eq!(crate::error::values_unread_note(false), None);
        let note = crate::error::values_unread_note(true).expect("an export that declares columns");
        assert_eq!(
            note,
            "note[values-unread]: rivet check reads at most the first row of an export that \
             declares `columns:`; a run may still refuse a value it did not read with \
             RIVET_SOURCE_VALUE_UNREPRESENTABLE, RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE"
        );
        assert!(
            crate::error::VALUE_CODES.iter().all(|c| note.contains(c)),
            "{note}"
        );
        assert!(
            crate::error::codes::ALL
                .iter()
                .filter(|c| !crate::error::VALUE_CODES.contains(&c.id))
                .all(|c| !note.contains(c.id)),
            "{note}"
        );
    }

    #[test]
    fn the_committed_errors_reference_matches_the_registry() {
        let committed = include_str!("../../../docs/reference/errors.md");
        assert_eq!(
            committed.trim_end(),
            codes_markdown().trim_end(),
            "docs/reference/errors.md is stale: regenerate it with `rivet schema errors`"
        );
    }

    #[test]
    fn schema_drift_marker_classifies_to_4() {
        let err: anyhow::Error = coded(codes::RUN_SCHEMA_DRIFT, "schema changed");
        assert_eq!(classify_exit(&err), 4);
        assert_eq!(ExitClass::SchemaDrift.code(), 4);
    }

    #[test]
    fn data_integrity_marker_classifies_to_3() {
        let err: anyhow::Error = coded(codes::RUN_RECONCILE_MISMATCH, "reconcile mismatch");
        assert_eq!(classify_exit(&err), 3);
        assert_eq!(ExitClass::DataIntegrity.code(), 3);
    }

    #[test]
    fn transient_error_classifies_to_2_syntax_error_to_1() {
        let transient =
            anyhow::Error::uncoded(std::io::Error::from(std::io::ErrorKind::ConnectionReset));
        assert_eq!(
            classify_exit(&transient),
            2,
            "connection reset is retryable"
        );

        // Permanent / generic → 1.
        let syntax = test_anyhow!("syntax error at or near \"SELET\"");
        assert_eq!(classify_exit(&syntax), 1, "a syntax error is not retryable");
    }

    #[test]
    fn typed_markers_survive_anyhow_context_wrapping() {
        // The downcast walks the chain, so a context-wrapped marker still
        // classifies by type (the `apply` path wraps with context on the way up).
        let drift: anyhow::Error = coded(codes::RUN_SCHEMA_DRIFT, "drift");
        let wrapped = drift.context("export 'orders' failed");
        assert_eq!(classify_exit(&wrapped), 4);

        let dup: anyhow::Error = coded(codes::RUN_RETRY_WOULD_DUPLICATE, "dup");
        let wrapped = dup.context("export 'orders' failed");
        assert_eq!(classify_exit(&wrapped), 3);
    }

    #[test]
    fn run_carries_typed_marker_through_multi_failure_context() {
        // `pipeline::run`'s multi-failure path returns the representative typed
        // failure wrapped in a context string listing the others. The marker
        // must still downcast through that context so the exit class is right.
        let dup: anyhow::Error = coded(
            codes::RUN_RETRY_WOULD_DUPLICATE,
            "export 'orders': cannot safely retry (would duplicate rows)",
        );
        let aggregated = dup.context("2 export(s) failed; representative error follows (also: export 'events': connection reset)");
        assert_eq!(
            classify_exit(&aggregated),
            3,
            "the carried data-integrity marker must survive run's multi-failure context wrapping"
        );
    }

    #[test]
    fn untyped_flattened_string_is_generic_not_string_matched() {
        // Deliberate behavior change: classification is type-driven only. A bare
        // string that merely *reads* like a quality-gate failure (no marker) is
        // Generic — a visible signal a marker was dropped, not a silent rescue.
        let bare = test_anyhow!("export 'orders': 1 quality check(s) failed: row_count low");
        assert_eq!(
            classify_exit(&bare),
            1,
            "an un-typed string must NOT be string-matched into data-integrity"
        );
    }

    #[test]
    fn data_integrity_marker_display_is_verbatim() {
        // The marker must reproduce the wrapped message byte-for-byte so the
        // operator-facing error line is unchanged from before the type existed.
        let msg = "export 'orders': 1 quality check(s) failed";
        assert_eq!(coded(codes::RUN_QUALITY_FAILED, msg).to_string(), msg);
        assert_eq!(coded(codes::RUN_SCHEMA_DRIFT, msg).to_string(), msg);
    }

    /// The families a code may name (`RIVET_<FAMILY>_<NAME>`).
    const FAMILIES: &[&str] = &[
        "CONFIG", "CLI", "SOURCE", "CDC", "SPILL", "TYPE", "STATE", "DEST", "PLAN", "LOAD",
        "VALIDATE", "INIT", "INTERNAL", "RUN", "MCP",
    ];

    #[test]
    fn every_registered_code_is_distinct_named_by_family_and_actionable() {
        let mut seen = std::collections::HashSet::new();
        for c in codes::ALL {
            assert!(seen.insert(c.id), "duplicate code: {}", c.id);
            let family =
                c.id.strip_prefix("RIVET_")
                    .and_then(|r| r.split('_').next());
            assert!(
                family.is_some_and(|f| FAMILIES.contains(&f)),
                "{} is not RIVET_<FAMILY>_<NAME> with a known family",
                c.id
            );
            assert!(!c.action.trim().is_empty(), "{} names no action", c.id);
        }
    }

    #[test]
    fn a_code_s_kind_decides_its_exit_class() {
        let with = |kind| {
            let c = Code {
                id: "RIVET_STATE_TEST",
                kind,
                action: "x",
            };
            classify_exit(&anyhow::Error::new(CodedError::new(c, "permission denied")))
        };
        assert_eq!(with(ErrorKind::Refusal), 5);
        assert_eq!(with(ErrorKind::Busy), 2, "busy, whatever its text says");
        assert_eq!(
            with(ErrorKind::Transient),
            2,
            "a documented-transient stop, whatever its text says"
        );
        assert_eq!(with(ErrorKind::Internal), 6);
        assert_eq!(with(ErrorKind::Integrity), 3);
        assert_eq!(with(ErrorKind::Usage), 1);
        assert_eq!(
            with(ErrorKind::Environment(Retry::Never)),
            1,
            "a fact, whatever its text says"
        );
        assert_eq!(
            with(ErrorKind::Environment(Retry::Always)),
            2,
            "a run-again remedy, whatever its text says"
        );
        assert_eq!(
            with(ErrorKind::Environment(Retry::ByCause)),
            1,
            "a wrapper that kept no cause and whose text names none"
        );
    }

    const WORDS_OF_A_FAILURE: [&str; 7] = [
        "plain text",
        "login timeout",
        "time out",
        "dns zone",
        "connection reset",
        "temporarily unavailable",
        "deadline exceeded",
    ];

    /// An Environment code that names a fact or a run-again remedy exits by its declaration, whatever words its message holds.
    #[test]
    fn a_fixed_environment_code_exits_by_its_declaration_whatever_its_message_holds() {
        let mut walked = 0;
        for code in codes::ALL {
            let want = match code.kind {
                ErrorKind::Environment(Retry::Never) => 1,
                ErrorKind::Environment(Retry::Always) => 2,
                ErrorKind::Usage
                | ErrorKind::Environment(_)
                | ErrorKind::Refusal
                | ErrorKind::Busy
                | ErrorKind::Transient
                | ErrorKind::Integrity
                | ErrorKind::Drift
                | ErrorKind::Internal => continue,
            };
            walked += 1;
            for text in WORDS_OF_A_FAILURE {
                let err = anyhow::Error::new(CodedError::new(*code, text));
                assert_eq!(classify_exit(&err), want, "{} over {text:?}", code.id);
            }
        }
        assert!(walked >= 16, "{walked}");
    }

    /// A wrapper code exits by the typed verdict of its cause, whatever words its message holds.
    #[test]
    fn a_wrapper_code_exits_by_the_typed_verdict_of_its_cause_not_by_its_message() {
        use crate::error::retry::{PERMANENT, TRANSIENT_RECONNECT};
        for code in codes::ALL
            .iter()
            .filter(|c| c.kind == ErrorKind::Environment(Retry::ByCause))
        {
            for text in WORDS_OF_A_FAILURE {
                let denied = anyhow::Error::new(CodedError::new(*code, text).over(PERMANENT));
                assert_eq!(classify_exit(&denied), 1, "{} permanent {text:?}", code.id);
                let blip =
                    anyhow::Error::new(CodedError::new(*code, text).over(TRANSIENT_RECONNECT));
                assert_eq!(classify_exit(&blip), 2, "{} transient {text:?}", code.id);
            }
        }
    }

    /// A code whose remedy is to run again is never declared a fact: it exits retryable or by its cause.
    #[test]
    fn a_run_again_remedy_is_never_declared_a_fact() {
        for code in codes::ALL {
            let again = code.action.starts_with("run again")
                || code.action.starts_with("run `rivet load` again");
            assert!(
                !(again && code.kind == ErrorKind::Environment(Retry::Never)),
                "{} tells the operator to run again and declares Retry::Never",
                code.id
            );
        }
    }

    /// `recoded` keeps the typed verdict of the error it wraps: a cut connection stays exit 2, a refused file exit 1.
    #[test]
    fn recoded_keeps_the_typed_verdict_of_the_error_it_wraps() {
        use std::io::ErrorKind as K;
        for (kind, exit) in [
            (K::ConnectionReset, 2),
            (K::TimedOut, 2),
            (K::PermissionDenied, 1),
            (K::NotFound, 1),
        ] {
            let inner = anyhow::Error::uncoded(std::io::Error::new(kind, "x"));
            let out = recoded(
                &inner,
                codes::SOURCE_QUERY_FAILED,
                "export 'o': the read stopped",
            );
            assert_eq!(classify_exit(&out), exit, "{kind:?}: {out:#}");
            assert_eq!(error_code(&out), Some("RIVET_SOURCE_QUERY_FAILED"));
        }
    }

    /// The verdict a wrapper kept decides before any word of its own message, through a context layer and a second wrapper.
    #[test]
    fn a_kept_verdict_decides_through_context_layers_and_rewrapping() {
        let cut = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
        let inner = anyhow::Error::uncoded(cut);
        let once = recoded(&inner, codes::SOURCE_QUERY_FAILED, "permission denied");
        assert_eq!(classify_exit(&once), 2, "{once:#}");
        let twice = recoded(&once, codes::PLAN_SOURCE_UNREADABLE, "permission denied");
        assert_eq!(classify_exit(&twice), 2, "{twice:#}");
        assert_eq!(classify_exit(&twice.context("export 'o'")), 2);
    }

    #[test]
    fn coded_error_surfaces_code_through_anyhow_context() {
        // The code rides on the type through `.context()`; `Display` is the
        // verbatim message (operator output unchanged but for the `[CODE]` prefix).
        // `classify_exit` returns `Generic` via its default (no `CodedError` arm),
        // proving the dropped `class` field changed nothing.
        let e = anyhow::Error::new(CodedError::new(
            codes::CONFIG_NO_EXPORTS,
            "exports: at least one export must be defined",
        ))
        .context("while loading config");
        assert_eq!(error_code(&e), Some(codes::CONFIG_NO_EXPORTS.id));
        assert_eq!(classify_exit(&e), ExitClass::Generic.code());
        assert!(format!("{e:#}").contains("at least one export must be defined"));
    }
}

#[cfg(test)]
mod representative_failure_tests {
    use crate::error::representative_failure_idx;
    use crate::error::{ExitClass, classify_exit, coded, codes};

    #[test]
    fn empty_batch_has_no_representative() {
        assert_eq!(representative_failure_idx(&[]), None);
    }

    #[test]
    fn data_integrity_outranks_everything_regardless_of_position() {
        // Data-integrity sits LAST so a naive "first failure" or a flipped
        // min/max selector would pick the generic error instead.
        let failures = vec![
            test_anyhow!("generic boom"),
            coded(codes::RUN_SCHEMA_DRIFT, "shape changed"),
            test_anyhow!("another generic"),
            coded(codes::RUN_RECONCILE_MISMATCH, "reconcile mismatch"),
        ];
        let idx = representative_failure_idx(&failures).unwrap();
        assert_eq!(
            classify_exit(&failures[idx]),
            ExitClass::DataIntegrity.code(),
            "a mixed batch must surface the data-integrity (exit 3) failure"
        );
    }

    #[test]
    fn schema_drift_outranks_retryable_and_generic() {
        // No data-integrity present → schema-drift (exit 4) is the scariest.
        let failures = vec![
            test_anyhow!("generic"),
            coded(codes::RUN_SCHEMA_DRIFT, "drift"),
        ];
        let idx = representative_failure_idx(&failures).unwrap();
        assert_eq!(classify_exit(&failures[idx]), ExitClass::SchemaDrift.code());
    }

    /// A delivery without its `_SUCCESS` never stands for a batch that also holds an undelivered export of its class.
    #[test]
    fn an_undelivered_export_outranks_a_delivery_without_its_marker() {
        let unmarked = crate::error::coded(
            crate::error::codes::DEST_SUCCESS_MARKER_NOT_WRITTEN,
            "denied",
        );
        let failures = vec![test_anyhow!("no such table"), unmarked];
        assert_eq!(classify_exit(&failures[0]), classify_exit(&failures[1]));
        assert_eq!(representative_failure_idx(&failures), Some(0));
    }

    #[test]
    fn a_refusal_outranks_a_retryable_and_a_generic_failure() {
        let refused = || -> anyhow::Error {
            crate::error::CodedError::new(
                crate::error::codes::STATE_CURSOR_OWNER_MISMATCH,
                "cursor owned elsewhere",
            )
            .into()
        };
        let failures = vec![
            refused(),
            anyhow::Error::uncoded(std::io::Error::from(std::io::ErrorKind::ConnectionReset)),
        ];
        assert_eq!(classify_exit(&failures[1]), ExitClass::Retryable.code());
        let idx = representative_failure_idx(&failures).unwrap();
        assert_eq!(classify_exit(&failures[idx]), ExitClass::Refusal.code());
        let failures = vec![refused(), test_anyhow!("generic")];
        let idx = representative_failure_idx(&failures).unwrap();
        assert_eq!(classify_exit(&failures[idx]), ExitClass::Refusal.code());
    }

    /// Only a failure with a code, a typed class or a decided exit is a candidate, however its text classifies; of equals the last.
    #[test]
    fn the_worst_typed_failure_is_picked_by_code_class_or_decided_exit() {
        use crate::error::{PreclassifiedExit, worst_typed_failure_idx};
        let transient = || {
            anyhow::Error::uncoded(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "connection reset by peer",
            ))
        };
        assert_eq!(worst_typed_failure_idx(&[transient(), transient()]), None);
        let typed: [fn() -> anyhow::Error; 3] = [
            || crate::error::coded(crate::error::codes::RUN_UNITS_FAILED, "permanent"),
            || coded(codes::RUN_SCHEMA_DRIFT, "drift"),
            || PreclassifiedExit(5).into(),
        ];
        for t in typed {
            assert_eq!(worst_typed_failure_idx(&[transient(), t()]), Some(1));
            assert_eq!(worst_typed_failure_idx(&[t(), transient()]), Some(0));
        }
        let refused = || crate::error::coded(crate::error::codes::STATE_CURSOR_OWNER_MISMATCH, "r");
        assert_eq!(
            worst_typed_failure_idx(&[refused(), refused(), transient()]),
            Some(1)
        );
        let integrity: anyhow::Error = coded(codes::RUN_RECONCILE_MISMATCH, "mismatch");
        assert_eq!(
            worst_typed_failure_idx(&[integrity, refused(), transient()]),
            Some(0)
        );
    }
}

#[cfg(test)]
mod stop_marker_tests {
    use crate::error::retry;
    use crate::error::{
        CodedError, JobWaitTimeout, ManifestInconsistency, Refused, assert_coded, classify_exit,
        coded, codes, error_code,
    };

    #[test]
    fn a_job_wait_timeout_names_the_job_and_how_long_it_waited() {
        let shown = JobWaitTimeout::bigquery(
            "job_42",
            900,
            crate::error::JobLeft::MayStillRun("no answer".into()),
        )
        .to_string();
        assert!(
            shown.starts_with(
                "bigquery: stopped waiting for job `job_42` after 900s, and could not see it \
                 cancelled (no answer): the job may still be RUNNING"
            ),
            "{shown}"
        );
        let shown = JobWaitTimeout::snowflake("hh", 900, crate::error::JobLeft::Cancelled);
        assert_eq!(
            shown.to_string(),
            "snowflake: statement `hh` did not end within 900s, so rivet cancelled it: it writes \
             nothing more, and the same command can be run again"
        );
    }

    #[test]
    fn a_manifest_inconsistency_names_the_two_counts_that_disagree() {
        let shown = |m: ManifestInconsistency| m.to_string();
        assert_eq!(
            shown(ManifestInconsistency::UnsupportedVersion {
                found: 9,
                supported: 1
            }),
            "manifest_version 9 is not supported by this build (expected 1)"
        );
        assert_eq!(
            shown(ManifestInconsistency::PartCountMismatch {
                declared: 3,
                actual: 2
            }),
            "part_count declares 3 parts but 2 committed parts found"
        );
        assert_eq!(
            shown(ManifestInconsistency::RowCountMismatch {
                declared: 10,
                actual: 7
            }),
            "row_count declares 10 rows but committed parts sum to 7"
        );
        assert_eq!(
            shown(ManifestInconsistency::RowCountOverflow),
            "the rows of its parts add up past 9223372036854775807, the largest count rivet holds"
        );
        assert_eq!(
            shown(ManifestInconsistency::PartIdsExhausted),
            "a part has part_id 4294967295, so no id is left for the next part"
        );
        assert_eq!(
            shown(ManifestInconsistency::DuplicatePartId(4)),
            "duplicate part_id 4 in manifest.parts"
        );
    }

    #[test]
    fn a_refused_stop_shows_its_cause_and_keeps_the_cause_chain() {
        let cause = anyhow::Error::uncoded(std::io::Error::other("disk gone")).context("staging");
        let stop = Refused(cause);
        assert_eq!(stop.to_string(), "staging");
        assert_eq!(
            std::error::Error::source(&stop).map(ToString::to_string),
            Some("disk gone".to_string())
        );
    }

    #[test]
    fn recoded_keeps_the_inner_code_and_falls_back_without_one() {
        use crate::error::{assert_coded, coded, codes, error_code, recoded};
        let inner = coded(codes::CONFIG_SECRET_UNSET, "DB_URL is not set");
        let out = recoded(
            &inner,
            codes::CONFIG_SOURCE_CONNECTION_INVALID,
            format!("export 'o': the probe needs the URL: {inner}"),
        );
        assert_eq!(error_code(&out), Some("RIVET_CONFIG_SECRET_UNSET"));
        assert_eq!(
            format!("{out}"),
            "export 'o': the probe needs the URL: DB_URL is not set"
        );
        let plain = test_anyhow!("database is locked");
        let out = recoded(
            &plain,
            codes::STATE_NOT_WRITABLE,
            format!("open: {plain:#}"),
        );
        assert_coded(&out, "RIVET_STATE_NOT_WRITABLE", 1);
    }

    fn opendal_carrying(source: Option<anyhow::Error>, temporary: bool) -> anyhow::Error {
        let mut e = opendal::Error::new(opendal::ErrorKind::Unexpected, "write");
        if let Some(source) = source {
            e = e.set_source(source.into_chain());
        }
        if temporary {
            e = e.set_temporary();
        }
        anyhow::Error::uncoded(e)
    }

    #[test]
    fn a_coded_refusal_nested_in_an_opendal_error_stops_by_its_code_and_class() {
        let invalid = coded(codes::DEST_CREDENTIALS_INVALID, "refused");
        assert_coded(
            &opendal_carrying(Some(invalid), true),
            "RIVET_DEST_CREDENTIALS_INVALID",
            1,
        );
        let down = coded(codes::DEST_TOKEN_ENDPOINT_UNAVAILABLE, "down");
        assert_coded(
            &opendal_carrying(Some(down), false),
            "RIVET_DEST_TOKEN_ENDPOINT_UNAVAILABLE",
            2,
        );
        let outage = opendal_carrying(
            Some(coded(codes::DEST_TOKEN_ENDPOINT_UNAVAILABLE, "d")),
            true,
        );
        assert!(!retry::classify_error(&outage).is_transient());
        let wrapped = opendal_carrying(Some(coded(codes::DEST_CREDENTIALS_INVALID, "x")), true)
            .context("writing the part");
        assert_coded(&wrapped, "RIVET_DEST_CREDENTIALS_INVALID", 1);
    }

    #[test]
    fn an_opendal_error_without_a_nested_code_stays_as_it_was() {
        let temporary = opendal_carrying(Some(test_anyhow!("a reset")), true);
        assert_eq!(
            (error_code(&temporary), classify_exit(&temporary)),
            (None, 2)
        );
        let persistent = opendal_carrying(None, false);
        assert_eq!(
            (error_code(&persistent), classify_exit(&persistent)),
            (None, 1)
        );
    }

    #[test]
    fn the_outer_code_wins_over_a_nested_one() {
        let outer = opendal_carrying(Some(coded(codes::DEST_CREDENTIALS_INVALID, "in")), true)
            .context(CodedError::new(codes::STATE_NOT_WRITABLE, "out"));
        assert_eq!(error_code(&outer), Some("RIVET_STATE_NOT_WRITABLE"));
    }
}
