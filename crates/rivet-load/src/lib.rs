//! Rivet's shared load layer (ADR-0044): the warehouse target interface, the load driver, planning, the ledger and the type report.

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

pub(crate) use rivet_core::rivet_bail;

pub mod facade;

mod key_admission;
mod load;
mod load_settings;
mod rollover;
mod type_report;

pub(crate) use rivet_config::facade::config;
pub(crate) use rivet_config::facade::enrich;
pub(crate) use rivet_core::facade::engine;
pub(crate) use rivet_core::facade::error;
pub(crate) use rivet_core::facade::redact;
pub(crate) use rivet_core::facade::test_hook;
pub(crate) use rivet_core::facade::types;
pub(crate) use rivet_core::facade::workers;
pub(crate) use rivet_delivery::destination;
pub(crate) use rivet_delivery::format;
pub(crate) use rivet_delivery::manifest;
pub(crate) use rivet_source::source;
pub(crate) use rivet_state::facade::state;
