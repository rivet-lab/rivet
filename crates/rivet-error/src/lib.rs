//! Rivet's error type: an `anyhow` chain with a registered code, which no `?` builds from a library error without naming one.

use std::error::Error as StdError;
use std::fmt::{self, Debug, Display};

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

/// A failure: its chain of causes, and the code of the surface that met a library error nobody above named better.
pub struct Error {
    chain: anyhow::Error,
    origin: Origin,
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
        }
    }

    /// The library error `error` met at the surface `code` names; its words, its type and its retry verdict stay its own.
    pub fn surfaced<E>(code: &'static Code, error: E) -> Self
    where
        E: StdError + Send + Sync + 'static,
    {
        Self {
            chain: anyhow::Error::new(error),
            origin: Origin::Surface(code),
        }
    }

    /// A library error under no code, which only a test or a seeded defect may build.
    #[cfg(feature = "uncoded")]
    pub fn uncoded<E>(error: E) -> Self
    where
        E: StdError + Send + Sync + 'static,
    {
        Self {
            chain: anyhow::Error::new(error),
            origin: Origin::Nowhere,
        }
    }

    /// An error with words and no code, which only a test or a seeded defect may build.
    #[cfg(feature = "uncoded")]
    pub fn msg(words: impl Into<String>) -> Self {
        Self::uncoded(Words(words.into()))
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

    /// The context or wrapped error of type `E` by value, else this error back.
    pub fn downcast<E: Display + Debug + Send + Sync + 'static>(self) -> Result<E, Self> {
        let origin = self.origin;
        self.chain
            .downcast::<E>()
            .map_err(|chain| Self { chain, origin })
    }
}

impl<E: Coded> From<E> for Error {
    fn from(error: E) -> Self {
        Self::new(error)
    }
}

impl std::ops::Deref for Error {
    type Target = dyn StdError + Send + Sync + 'static;

    fn deref(&self) -> &Self::Target {
        &*self.chain
    }
}

impl AsRef<dyn StdError + Send + Sync> for Error {
    fn as_ref(&self) -> &(dyn StdError + Send + Sync + 'static) {
        &**self
    }
}

impl Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        Display::fmt(&self.chain, f)
    }
}

impl Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        Debug::fmt(&self.chain, f)
    }
}

impl From<Error> for Box<dyn StdError + Send + Sync + 'static> {
    fn from(error: Error) -> Self {
        error.chain.into()
    }
}

impl From<Error> for Box<dyn StdError + 'static> {
    fn from(error: Error) -> Self {
        error.chain.into()
    }
}

impl From<Error> for anyhow::Error {
    fn from(error: Error) -> Self {
        error.chain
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
    use super::*;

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

    #[test]
    fn a_value_that_names_its_code_keeps_it_through_context() {
        let err = raised().with_context(|| "export").expect_err("stopped");
        assert_eq!((err.surface(), err.named()), (None, Some(NAMED)));
        assert!(err.is::<Stop>());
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
