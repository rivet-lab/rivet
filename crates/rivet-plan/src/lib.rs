//! Rivet's plan layer (ADR-0044): the resolved plan of a run, its artifacts and the diagnostics a plan reads.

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

pub(crate) use rivet_core::{config_bail, rivet_bail};

pub mod facade;

mod plan;

pub(crate) use rivet_config::config;
pub(crate) use rivet_config::tuning;
pub(crate) use rivet_core::facade::error;
pub(crate) use rivet_core::facade::sql;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_num;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_stub;
pub(crate) use rivet_core::facade::types;
pub(crate) use rivet_delivery::destination;
pub(crate) use rivet_delivery::manifest;
pub(crate) use rivet_source::source;
pub(crate) use rivet_state::state;
