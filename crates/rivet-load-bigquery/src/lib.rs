//! Rivet's bigquery load target (ADR-0044): its loader, SQL dialect and type and partition rules.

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

mod bigquery;
mod bq_rest;

pub(crate) use rivet_config::facade::config;
pub(crate) use rivet_config::facade::enrich;
pub(crate) use rivet_core::facade::error;
pub(crate) use rivet_core::facade::gcp_auth;
pub(crate) use rivet_core::facade::http;
pub(crate) use rivet_core::facade::scalar;
pub(crate) use rivet_core::facade::secret;
#[cfg(test)]
pub(crate) use rivet_core::facade::skip_log;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_budget;
pub(crate) use rivet_core::facade::test_hook;
#[cfg(any(test, feature = "testkit"))]
pub(crate) use rivet_core::facade::test_stub;
pub(crate) use rivet_core::facade::types;
pub(crate) use rivet_core::facade::unreachable;
pub(crate) use rivet_env::facade::host_env;
pub(crate) use rivet_load::facade::load;
