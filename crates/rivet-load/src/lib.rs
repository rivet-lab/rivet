//! Rivet's shared load layer (ADR-0044): the warehouse target interface, the load driver, planning, the ledger and the type report.

#![cfg_attr(
    not(test),
    deny(clippy::unreachable, clippy::indexing_slicing, clippy::string_slice)
)]
#![deny(
    clippy::disallowed_methods,
    clippy::print_stdout,
    clippy::print_stderr,
    clippy::panic,
    unreachable_pub
)]
#![cfg_attr(
    not(test),
    deny(
        clippy::case_sensitive_file_extension_comparisons,
        clippy::float_cmp,
        clippy::let_underscore_must_use,
        clippy::unchecked_time_subtraction,
        clippy::unused_result_ok,
        let_underscore_drop
    )
)]

#[macro_use]
extern crate rivet_core;

pub(crate) use rivet_core::rivet_bail;

pub mod facade;

mod cdc_position;
mod cdc_readers;
mod key_admission;
mod load;
mod load_settings;
mod rollover;
mod stream_mark;
mod type_report;

pub(crate) use rivet_config::facade::config;
pub(crate) use rivet_config::facade::enrich;
pub(crate) use rivet_core::facade::engine;
pub(crate) use rivet_core::facade::error;
pub(crate) use rivet_core::facade::private_file;
pub(crate) use rivet_core::facade::redact;
pub(crate) use rivet_core::facade::scalar;
pub(crate) use rivet_core::facade::secret;
#[cfg(feature = "seeded")]
pub(crate) use rivet_core::facade::seeded;
pub(crate) use rivet_core::facade::test_hook;
pub(crate) use rivet_core::facade::types;
pub(crate) use rivet_core::facade::workers;
pub(crate) use rivet_delivery::facade::destination;
pub(crate) use rivet_delivery::facade::format;
pub(crate) use rivet_delivery::facade::manifest;
pub(crate) use rivet_source::facade::source;
pub(crate) use rivet_state::facade::state;
