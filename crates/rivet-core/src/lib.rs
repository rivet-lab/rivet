//! The lowest layer of rivet (ADR-0044): errors, credentials and redaction, the type system, the SQL dialect and the engine identity.

#![forbid(clippy::disallowed_macros, clippy::disallowed_types)]
#![deny(clippy::disallowed_methods)]

#[macro_use]
pub mod seeded;

/// An uncoded error built from `args` the way `anyhow!` builds it.
#[cfg(test)]
#[expect(
    clippy::disallowed_methods,
    reason = "a unit test builds an uncoded error"
)]
fn test_error(args: std::fmt::Arguments<'_>) -> anyhow::Error {
    match args.as_str() {
        Some(message) => anyhow::Error::msg(message),
        None => anyhow::Error::msg(std::fmt::format(args)),
    }
}

/// An uncoded error, as `anyhow!` builds it from a format string.
#[cfg(test)]
macro_rules! test_anyhow {
    ($($arg:tt)+) => {
        $crate::test_error(format_args!($($arg)+))
    };
}

/// Return an uncoded error, as `bail!` does.
#[cfg(test)]
macro_rules! test_bail {
    ($($arg:tt)+) => {
        return Err(test_anyhow!($($arg)+))
    };
}

/// Return an uncoded error unless `cond` holds, as `ensure!` does.
#[cfg(test)]
macro_rules! test_ensure {
    ($cond:expr, $($arg:tt)+) => {
        if !($cond) {
            test_bail!($($arg)+);
        }
    };
}

pub mod engine;
pub mod error;
pub mod gcp_auth;
pub mod host_env;
#[cfg(any(test, feature = "testkit"))]
pub mod object_name;
pub mod redact;
pub mod resource;
pub mod scalar;
pub mod secret;
#[cfg(any(test, feature = "testkit"))]
pub mod skip_log;
pub mod sql;
#[cfg(any(test, feature = "testkit"))]
pub mod test_arrow;
#[cfg(any(test, feature = "testkit"))]
pub mod test_budget;
pub mod test_hook;
#[cfg(any(test, feature = "testkit"))]
#[cfg(any(test, feature = "testkit"))]
pub mod test_num;
#[cfg(any(test, feature = "testkit"))]
pub mod test_stub;
pub mod types;
pub mod unreachable;
pub mod url_text;
pub mod workers;
