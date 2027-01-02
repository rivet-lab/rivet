//! Rivet's pipeline layer (ADR-0044): the runners that drive a resolved plan from source to destination.

#![cfg_attr(
    not(test),
    deny(clippy::unreachable, clippy::indexing_slicing, clippy::string_slice)
)]
#![deny(
    clippy::disallowed_macros,
    clippy::disallowed_methods,
    clippy::print_stdout,
    clippy::print_stderr,
    clippy::disallowed_types,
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

mod notify;
mod pipeline;

pub(crate) use rivet_access::facade::access;
pub(crate) use rivet_config::facade::{config, enrich, journal, quality, tuning};
#[cfg(feature = "seeded")]
pub(crate) use rivet_core::facade::seeded;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_stub;
pub(crate) use rivet_core::facade::{
    error, http, private_file, redact, resource, scalar, secret, sql, test_hook, types, workers,
};
#[cfg(test)]
pub(crate) use rivet_core::facade::{skip_log, test_arrow, test_budget, test_num};
pub(crate) use rivet_delivery::facade::{destination, format, manifest};
pub(crate) use rivet_env::facade::host_env;
pub(crate) use rivet_load::facade::load;
pub(crate) use rivet_plan::facade::plan;
pub(crate) use rivet_source::facade::source;
pub(crate) use rivet_state::facade::state;
