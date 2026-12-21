//! Rivet's state layer (ADR-0044): the SQLite and PostgreSQL state store, its migrations, cursors, checkpoints and leases.

#![forbid(clippy::disallowed_macros, clippy::disallowed_types)]
#![deny(clippy::disallowed_methods)]

#[macro_use]
extern crate rivet_core;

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

pub(crate) use rivet_core::rivet_bail;

pub mod state;

pub(crate) use rivet_config::config;
pub(crate) use rivet_config::journal;
pub(crate) use rivet_core::facade::engine;
pub(crate) use rivet_core::facade::error;
pub(crate) use rivet_core::facade::redact;
pub(crate) use rivet_core::facade::secret;
#[cfg(any(test, feature = "testkit"))]
pub(crate) use rivet_core::facade::skip_log;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_budget;
pub(crate) use rivet_core::facade::types;
pub(crate) use rivet_env::facade::host_env;
