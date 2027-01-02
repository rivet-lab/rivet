//! Rivet's plan layer (ADR-0044): the resolved plan of a run, its artifacts and the diagnostics a plan reads.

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

pub(crate) use rivet_core::{config_bail, rivet_bail};

pub mod facade;

mod plan;

pub(crate) use rivet_access::facade::access;
pub(crate) use rivet_config::facade::config;
pub(crate) use rivet_config::facade::tuning;
pub(crate) use rivet_core::facade::answer;
pub(crate) use rivet_core::facade::error;
pub(crate) use rivet_core::facade::scalar;
pub(crate) use rivet_core::facade::secret;
pub(crate) use rivet_core::facade::sql;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_num;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_stub;
pub(crate) use rivet_core::facade::types;
pub(crate) use rivet_delivery::facade::destination;
pub(crate) use rivet_delivery::facade::manifest;
pub(crate) use rivet_source::facade::source;
pub(crate) use rivet_state::facade::state;
