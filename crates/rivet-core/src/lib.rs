//! The lowest layer of rivet (ADR-0044): errors, credentials and redaction, the type system, the SQL dialect and the engine identity.

#![forbid(clippy::disallowed_macros, clippy::disallowed_types)]
#![deny(clippy::disallowed_methods)]

#[macro_use]
mod seeded;

/// An uncoded error built from `args` the way `anyhow!` builds it.
#[cfg(test)]
fn test_error(args: std::fmt::Arguments<'_>) -> anyhow::Error {
    if let Some(message) = args.as_str() {
        #[expect(
            clippy::disallowed_methods,
            reason = "a unit test builds an uncoded error"
        )]
        let uncoded = anyhow::Error::msg(message);
        return uncoded;
    }
    let text = std::fmt::format(args);
    #[expect(
        clippy::disallowed_methods,
        reason = "a unit test builds an uncoded error"
    )]
    let uncoded = anyhow::Error::msg(text);
    uncoded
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

pub mod facade;

mod engine;
mod error;
mod gcp_auth;
#[cfg(any(test, feature = "testkit"))]
mod object_name;
mod redact;
mod resource;
mod scalar;
mod secret;
#[cfg(any(test, feature = "testkit"))]
mod skip_log;
mod sql;
#[cfg(any(test, feature = "testkit"))]
mod test_arrow;
#[cfg(any(test, feature = "testkit"))]
mod test_budget;
mod test_hook;
#[cfg(any(test, feature = "testkit"))]
mod test_num;
#[cfg(any(test, feature = "testkit"))]
mod test_stub;
mod types;
mod unreachable;
mod url_text;
mod workers;

pub(crate) use rivet_env::facade::host_env;
