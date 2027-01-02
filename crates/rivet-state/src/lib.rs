//! Rivet's state layer (ADR-0044): the SQLite and PostgreSQL state store, its migrations, cursors, checkpoints and leases.

#![cfg_attr(
    not(test),
    deny(clippy::unreachable, clippy::indexing_slicing, clippy::string_slice)
)]
#![forbid(clippy::disallowed_macros, clippy::disallowed_types)]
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

mod state;

pub(crate) use rivet_config::facade::config;
pub(crate) use rivet_config::facade::journal;
pub(crate) use rivet_core::facade::engine;
pub(crate) use rivet_core::facade::error;
pub(crate) use rivet_core::facade::private_file;
pub(crate) use rivet_core::facade::redact;
pub(crate) use rivet_core::facade::scalar;
pub(crate) use rivet_core::facade::secret;
#[cfg(any(test, feature = "testkit"))]
pub(crate) use rivet_core::facade::skip_log;
pub(crate) use rivet_core::facade::sql;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_budget;
pub(crate) use rivet_core::facade::test_hook;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_stub;
pub(crate) use rivet_core::facade::types;
pub(crate) use rivet_env::facade::host_env;
