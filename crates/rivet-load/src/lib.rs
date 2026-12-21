//! Rivet's shared load layer (ADR-0044): the warehouse target interface, the load driver, planning, the ledger and the type report.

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

pub mod facade;

mod key_admission;
mod load;
mod load_settings;
mod rollover;
mod type_report;

pub(crate) use rivet_config::config;
pub(crate) use rivet_config::enrich;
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
pub(crate) use rivet_state::state;
