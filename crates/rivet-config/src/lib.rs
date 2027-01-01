//! Rivet's config layer (ADR-0044): the config model and its parsing, tuning profiles, enrichment, quality checks and the journal.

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

pub(crate) use rivet_core::{config_bail, rivet_bail};

pub mod facade;

mod config;
mod enrich;
mod journal;
mod quality;
mod tuning;

pub(crate) use rivet_core::facade::egress;
pub(crate) use rivet_core::facade::engine;
pub(crate) use rivet_core::facade::error;
pub(crate) use rivet_core::facade::gcp_auth;
pub(crate) use rivet_core::facade::http;
pub(crate) use rivet_core::facade::redact;
pub(crate) use rivet_core::facade::runner;
pub(crate) use rivet_core::facade::scalar;
pub(crate) use rivet_core::facade::secret;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_arrow;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_budget;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_stub;
pub(crate) use rivet_core::facade::types;
pub(crate) use rivet_core::facade::unreachable;
pub(crate) use rivet_core::facade::url_text;
pub(crate) use rivet_core::facade::workers;
pub(crate) use rivet_env::facade::host_env;
