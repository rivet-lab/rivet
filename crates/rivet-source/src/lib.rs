//! Rivet's source layer (ADR-0044): the `Source` trait, the shared source code, the engine readers and the connection seam.

#![forbid(clippy::disallowed_macros, clippy::disallowed_types)]
#![deny(clippy::disallowed_methods)]

#[macro_use]
extern crate rivet_core;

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

pub(crate) use rivet_core::rivet_bail;

pub mod connect;
pub mod source;

pub(crate) use rivet_config::facade::config;
pub(crate) use rivet_config::facade::enrich;
pub(crate) use rivet_config::facade::tuning;
pub(crate) use rivet_core::facade::error;
pub(crate) use rivet_core::facade::host_env;
#[cfg(test)]
pub(crate) use rivet_core::facade::object_name;
#[cfg(test)]
pub(crate) use rivet_core::facade::redact;
pub(crate) use rivet_core::facade::secret;
#[cfg(feature = "seeded")]
pub(crate) use rivet_core::facade::seeded;
#[cfg(test)]
pub(crate) use rivet_core::facade::skip_log;
pub(crate) use rivet_core::facade::sql;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_arrow;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_budget;
pub(crate) use rivet_core::facade::test_hook;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_num;
#[cfg(any(test, feature = "testkit"))]
pub(crate) use rivet_core::facade::test_stub;
pub(crate) use rivet_core::facade::types;
pub(crate) use rivet_core::facade::unreachable;
pub(crate) use rivet_core::facade::url_text;
