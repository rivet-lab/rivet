//! Rivet's error type: an `anyhow` chain with a registered code, which no `?` builds from a library error without naming one.

#![deny(unreachable_pub, clippy::disallowed_methods, clippy::panic)]
#![cfg_attr(
    not(test),
    deny(
        clippy::unreachable,
        clippy::indexing_slicing,
        clippy::string_slice,
        clippy::case_sensitive_file_extension_comparisons,
        clippy::float_cmp,
        clippy::let_underscore_must_use,
        clippy::unchecked_time_subtraction,
        clippy::unused_result_ok,
        let_underscore_drop
    )
)]

use std::error::Error as StdError;
use std::fmt::{self, Debug, Display};
use std::sync::OnceLock;

/// What decides the exit of an [`ErrorKind::Environment`] code: the code, or the typed verdict of the cause it carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retry {
    /// A fact the code names (a missing object, an unset secret): exit 1 whatever the message holds.
    Never,
    /// The code's own remedy is to run again: exit 2 whatever the message holds.
    Always,
    /// The cause the stop wraps: exit 2 when its typed verdict is transient, else 1.
    ByCause,
}

/// What KIND of failure a coded error is — the dimension an operator (and the release gate)
/// branches on: fix the input, fix the environment, decide, stop and investigate, report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    /// Invalid config or command line: the same input fails the same way.
    Usage,
    /// The world outside rivet: network, credentials, permissions, a missing object. Its [`Retry`] says what decides the exit.
    Environment(Retry),
    /// rivet stopped on purpose so as not to lose, duplicate or overwrite data.
    Refusal,
    /// A live rivet process holds the lease or lock this command needs: the same command succeeds once it ends.
    Busy,
    /// The warehouse answered with a failure it documents as retryable: the same command succeeds later.
    Transient,
    /// A verification found the data wrong.
    Integrity,
    /// The source's shape changed and the config stops on it.
    Drift,
    /// An invariant did not hold: a bug.
    Internal,
}

impl ErrorKind {
    /// The lowercase name the docs and JSON use.
    pub fn name(self) -> &'static str {
        match self {
            ErrorKind::Usage => "usage",
            ErrorKind::Environment(_) => "environment",
            ErrorKind::Refusal => "refusal",
            ErrorKind::Busy => "busy",
            ErrorKind::Transient => "transient",
            ErrorKind::Integrity => "integrity",
            ErrorKind::Drift => "drift",
            ErrorKind::Internal => "internal",
        }
    }
}

/// One registered error code: its stable id, kind, and the one thing an operator does about it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Code {
    pub id: &'static str,
    pub kind: ErrorKind,
    pub action: &'static str,
}

/// An error value that names its own registered code, so `?` may turn it into an [`Error`].
pub trait Coded: StdError + Send + Sync + 'static {
    /// The code this value is reported under.
    fn code(&self) -> Code;
}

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
    /// Whether another attempt can succeed.
    pub fn is_transient(self) -> bool {
        matches!(self, RetryClass::Transient { .. })
    }

    /// Whether the next attempt needs a connection of its own.
    pub fn needs_reconnect(self) -> bool {
        matches!(
            self,
            RetryClass::Transient {
                needs_reconnect: true,
                ..
            }
        )
    }

    /// The wait on top of the backoff.
    pub fn extra_delay_ms(self) -> u64 {
        match self {
            RetryClass::Transient { extra_delay_ms, .. } => extra_delay_ms,
            RetryClass::Permanent => 0,
        }
    }
}

/// The kind of object the server said does not exist.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AbsentObject {
    Relation,
    Database,
}

/// The cause the run history groups a failure by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureGroup {
    Deadlock,
    LockTimeout,
    StatementTimeout,
    KeysetUnreadableKey,
    SchemaDrift,
    RelationNotFound,
    DatabaseNotFound,
    Privilege,
    SourceAuth,
    Connection,
    Tls,
    DiskFull,
    OutOfMemory,
}

impl FailureGroup {
    /// The group whose numbers in `table` hold `number`.
    pub fn filed<N: PartialEq>(number: &N, table: &[(&[N], Self)]) -> Option<Self> {
        table
            .iter()
            .find_map(|(numbers, group)| numbers.contains(number).then_some(*group))
    }

    /// The word the history stores.
    pub fn label(self) -> &'static str {
        match self {
            FailureGroup::Deadlock => "deadlock",
            FailureGroup::LockTimeout => "lock_timeout",
            FailureGroup::StatementTimeout => "statement_timeout",
            FailureGroup::KeysetUnreadableKey => "keyset_unreadable_key",
            FailureGroup::SchemaDrift => "schema_drift",
            FailureGroup::RelationNotFound => "relation_not_found",
            FailureGroup::DatabaseNotFound => "database_not_found",
            FailureGroup::Privilege => "privilege",
            FailureGroup::SourceAuth => "source_auth",
            FailureGroup::Connection => "connection",
            FailureGroup::Tls => "tls",
            FailureGroup::DiskFull => "disk_full",
            FailureGroup::OutOfMemory => "out_of_memory",
        }
    }
}

/// How to read one link of an error chain that is a database driver's error: the crate that owns the driver answers, and answers nothing for any other link.
#[derive(Debug)]
pub struct Driver {
    /// The retry class the link proves.
    pub retry: fn(&(dyn StdError + 'static)) -> Option<RetryClass>,
    /// The kind of the socket error the driver keeps in the link.
    pub socket: fn(&(dyn StdError + 'static)) -> Option<std::io::ErrorKind>,
    /// The object the server said it does not hold.
    pub absent: fn(&(dyn StdError + 'static)) -> Option<AbsentObject>,
    /// Whether the server refused to convert a value.
    pub refuses_value: fn(&(dyn StdError + 'static)) -> bool,
    /// The cause the server's own number names; an absent object and a lost connection are told by `absent` and `retry`.
    pub group: fn(&(dyn StdError + 'static)) -> Option<FailureGroup>,
}

/// The reader of an error no database driver raised.
pub static NO_DRIVER: Driver = Driver {
    retry: |_| None,
    socket: |_| None,
    absent: |_| None,
    refuses_value: |_| false,
    group: |_| None,
};

/// A failure: its chain of causes, the code of the surface that met a library error nobody above named better, and the reader of the driver that raised it.
pub struct Error {
    chain: anyhow::Error,
    origin: Origin,
    driver: &'static Driver,
}

/// Where the code of an [`Error`] comes from.
#[derive(Clone, Copy)]
enum Origin {
    /// The value names it: how to read it back out of the chain.
    Value(fn(&anyhow::Error) -> Option<Code>),
    /// The surface that met a library error.
    Surface(&'static Code),
    /// Nowhere, which only a test or a seeded defect may build.
    #[cfg(feature = "uncoded")]
    Nowhere,
}

/// The code the `E` in `chain` names.
fn code_of_value<E: Coded>(chain: &anyhow::Error) -> Option<Code> {
    chain.downcast_ref::<E>().map(Coded::code)
}

/// Words under no code.
#[cfg(feature = "uncoded")]
#[derive(Debug)]
struct Words(String);

#[cfg(feature = "uncoded")]
impl Display for Words {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(feature = "uncoded")]
impl StdError for Words {}

/// `Result` with [`Error`] as its default error.
pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    /// The error of a value that names its own code.
    pub fn new<E: Coded>(error: E) -> Self {
        Self {
            chain: anyhow::Error::new(error),
            origin: Origin::Value(code_of_value::<E>),
            driver: &NO_DRIVER,
        }
    }

    /// The library error `error` met at the surface `code` names; its words, its type and its retry verdict stay its own.
    pub fn surfaced<E>(code: &'static Code, error: E) -> Self
    where
        E: StdError + Send + Sync + 'static,
    {
        Self::met(code, &NO_DRIVER, error)
    }

    /// The error `error` of the database driver `driver` reads, met at the surface `code` names.
    pub fn met<E>(code: &'static Code, driver: &'static Driver, error: E) -> Self
    where
        E: StdError + Send + Sync + 'static,
    {
        Self {
            chain: anyhow::Error::new(error),
            origin: Origin::Surface(code),
            driver,
        }
    }

    /// A library error under no code, which only a test or a seeded defect may build.
    #[cfg(feature = "uncoded")]
    pub fn uncoded<E>(error: E) -> Self
    where
        E: StdError + Send + Sync + 'static,
    {
        Self::uncoded_of(&NO_DRIVER, error)
    }

    /// [`Error::uncoded`] for an error of the driver `driver` reads.
    #[cfg(feature = "uncoded")]
    pub fn uncoded_of<E>(driver: &'static Driver, error: E) -> Self
    where
        E: StdError + Send + Sync + 'static,
    {
        Self {
            chain: anyhow::Error::new(error),
            origin: Origin::Nowhere,
            driver,
        }
    }

    /// An error with words and no code, which only a test or a seeded defect may build.
    #[cfg(feature = "uncoded")]
    pub fn msg(words: impl Into<String>) -> Self {
        Self::uncoded(Words(words.into()))
    }

    /// The reader of the driver whose error started this chain.
    pub fn driver(&self) -> &'static Driver {
        self.driver
    }

    /// The code of the surface the library error was met at, when no coded error in the chain names a better one.
    pub fn surface(&self) -> Option<Code> {
        match self.origin {
            Origin::Surface(code) => Some(*code),
            Origin::Value(_) => None,
            #[cfg(feature = "uncoded")]
            Origin::Nowhere => None,
        }
    }

    /// The code the value this error was built from names itself.
    pub fn named(&self) -> Option<Code> {
        match self.origin {
            Origin::Value(read) => read(&self.chain),
            Origin::Surface(_) => None,
            #[cfg(feature = "uncoded")]
            Origin::Nowhere => None,
        }
    }

    /// `context` in front of the chain; the surface code stays.
    #[must_use]
    pub fn context<C: Display + Send + Sync + 'static>(self, context: C) -> Self {
        Self {
            chain: self.chain.context(context),
            origin: self.origin,
            driver: self.driver,
        }
    }

    /// The chain of causes, the outermost first.
    pub fn chain(
        &self,
    ) -> impl DoubleEndedIterator<Item = &(dyn StdError + 'static)> + ExactSizeIterator {
        self.chain.chain()
    }

    /// The innermost cause.
    pub fn root_cause(&self) -> &(dyn StdError + 'static) {
        self.chain.root_cause()
    }

    /// Whether a context or the wrapped error is an `E`.
    pub fn is<E: Display + Debug + Send + Sync + 'static>(&self) -> bool {
        self.chain.is::<E>()
    }

    /// The context or wrapped error of type `E`.
    pub fn downcast_ref<E: Display + Debug + Send + Sync + 'static>(&self) -> Option<&E> {
        self.chain.downcast_ref::<E>()
    }

    /// The chain alone, for a library that takes `anyhow`'s own error.
    pub fn into_chain(self) -> anyhow::Error {
        self.chain
    }

    /// The context or wrapped error of type `E` by value, else this error back.
    pub fn downcast<E: Display + Debug + Send + Sync + 'static>(self) -> Result<E, Self> {
        let (origin, driver) = (self.origin, self.driver);
        self.chain.downcast::<E>().map_err(|chain| Self {
            chain,
            origin,
            driver,
        })
    }
}

impl<E: Coded> From<E> for Error {
    fn from(error: E) -> Self {
        Self::new(error)
    }
}

/// Gives the words of an error without the credentials in them.
pub type Mask = fn(&str) -> String;

/// The mask of every [`Error`] this process shows.
static MASK: OnceLock<Mask> = OnceLock::new();

/// Show every [`Error`] through `mask` from now on; the first mask given stays.
pub fn show_errors_through(mask: Mask) {
    MASK.get_or_init(|| mask);
}

/// Write `words`, or what the mask makes of them: a server can repeat in its error the credential it was sent.
fn show(f: &mut fmt::Formatter<'_>, words: fmt::Arguments<'_>) -> fmt::Result {
    match MASK.get() {
        Some(mask) => f.write_str(&mask(&words.to_string())),
        None => f.write_fmt(words),
    }
}

impl Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if f.alternate() {
            show(f, format_args!("{:#}", self.chain))
        } else {
            show(f, format_args!("{}", self.chain))
        }
    }
}

impl Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if f.alternate() {
            show(f, format_args!("{:#?}", self.chain))
        } else {
            show(f, format_args!("{:?}", self.chain))
        }
    }
}

mod sealed {
    /// The results the two extension traits read.
    pub trait Sealed {}
    impl<T, E> Sealed for std::result::Result<T, E> {}
}

/// Words in front of a failure that already is an [`Error`].
pub trait Context<T>: sealed::Sealed {
    /// `context` in front of the error.
    fn context<C: Display + Send + Sync + 'static>(self, context: C) -> Result<T>;
    /// The context `context` builds, in front of the error.
    fn with_context<C, F>(self, context: F) -> Result<T>
    where
        C: Display + Send + Sync + 'static,
        F: FnOnce() -> C;
}

impl<T> Context<T> for Result<T> {
    fn context<C: Display + Send + Sync + 'static>(self, context: C) -> Result<T> {
        self.map_err(|e| e.context(context))
    }

    fn with_context<C, F>(self, context: F) -> Result<T>
    where
        C: Display + Send + Sync + 'static,
        F: FnOnce() -> C,
    {
        self.map_err(|e| e.context(context()))
    }
}

/// The way a library error becomes an [`Error`]: by the code of the surface it was met at.
pub trait OrCode<T>: sealed::Sealed {
    /// The value, or the library error under `code`.
    fn or_code(self, code: &'static Code) -> Result<T>;
}

impl<T, E> OrCode<T> for std::result::Result<T, E>
where
    E: StdError + Send + Sync + 'static,
{
    fn or_code(self, code: &'static Code) -> Result<T> {
        self.map_err(|e| Error::surfaced(code, e))
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        Code, Coded, Context, Error, ErrorKind, OrCode, Result, Retry, show_errors_through,
    };
    use std::error::Error as StdError;
    use std::fmt;
    use std::fmt::{Debug, Display};

    const SURFACE: Code = Code {
        id: "RIVET_TEST_SURFACE",
        kind: ErrorKind::Environment(Retry::ByCause),
        action: "",
    };
    const NAMED: Code = Code {
        id: "RIVET_TEST_NAMED",
        kind: ErrorKind::Refusal,
        action: "",
    };

    #[derive(Debug)]
    struct Stop;

    impl Display for Stop {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("stopped")
        }
    }

    impl StdError for Stop {}

    impl Coded for Stop {
        fn code(&self) -> Code {
            NAMED
        }
    }

    /// An io error of a surface under test.
    fn denied() -> std::io::Error {
        std::io::Error::new(std::io::ErrorKind::PermissionDenied, "denied")
    }

    /// `?` over a value that names its code.
    fn raised() -> Result<()> {
        Err(Stop)?;
        Ok(())
    }

    #[test]
    fn a_library_error_carries_the_code_of_its_surface_through_context() {
        let failed: Result<()> = Err(denied()).or_code(&SURFACE).context("write part");
        let err = failed.expect_err("denied");
        assert_eq!((err.surface(), err.named()), (Some(SURFACE), None));
        assert_eq!(format!("{err:#}"), "write part: denied");
        assert!(err.downcast_ref::<std::io::Error>().is_some());
        assert_eq!(err.chain().count(), 2);
        assert_eq!(err.root_cause().to_string(), "denied");
    }

    /// Every form of an error is shown through the first mask given.
    #[test]
    fn an_error_is_shown_through_the_mask() {
        show_errors_through(|words| words.replace("QxKey", "***"));
        show_errors_through(|_| String::new());
        let said = std::io::Error::other("server said QxKey");
        let err = Error::surfaced(&SURFACE, said).context("list");
        assert_eq!(err.to_string(), "list");
        assert_eq!(format!("{err:#}"), "list: server said ***");
        for shown in [format!("{err:?}"), format!("{err:#?}")] {
            assert!(shown.contains("server said ***"), "{shown}");
            assert!(!shown.contains("QxKey"), "{shown}");
        }
        assert_ne!(format!("{err:?}"), format!("{err:#?}"));
    }

    #[test]
    fn a_value_that_names_its_code_keeps_it_through_context() {
        let err = raised().with_context(|| "export").expect_err("stopped");
        assert_eq!((err.surface(), err.named()), (None, Some(NAMED)));
        assert!(err.is::<Stop>());
        assert!(!err.is::<std::io::Error>());
        let debug = format!("{err:?}");
        assert!(
            debug.contains("export") && debug.contains("stopped"),
            "{debug}"
        );
    }

    #[test]
    fn a_downcast_to_another_type_gives_the_error_back_with_its_code() {
        let err = Error::surfaced(&SURFACE, denied());
        let back = err.downcast::<Stop>().expect_err("not a Stop");
        assert_eq!(back.surface(), Some(SURFACE));
        assert_eq!(
            back.downcast::<std::io::Error>().expect("io").kind(),
            std::io::ErrorKind::PermissionDenied
        );
    }

    #[test]
    fn every_kind_has_its_own_name() {
        let kinds = [
            ErrorKind::Usage,
            ErrorKind::Environment(Retry::Never),
            ErrorKind::Refusal,
            ErrorKind::Busy,
            ErrorKind::Transient,
            ErrorKind::Integrity,
            ErrorKind::Drift,
            ErrorKind::Internal,
        ];
        let names: std::collections::BTreeSet<_> = kinds.iter().map(|k| k.name()).collect();
        assert_eq!(names.len(), kinds.len());
    }
}
