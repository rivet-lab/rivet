//! Rivet's PostgreSQL source engine (ADR-0044): its reader, decoders, CDC reader, catalog SQL text and the pinned PostgreSQL reads.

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

/// The source side of the dial: the pinned PostgreSQL reads.
mod connect {
    pub(crate) mod postgres;
}

/// The PostgreSQL source engine beside the shared source code it builds on.
mod source {
    pub(crate) mod pg_numeric_wire;
    pub(crate) mod postgres;

    pub(crate) use rivet_source::facade::source::*;
}

pub(crate) use rivet_config::facade::config;
pub(crate) use rivet_config::facade::tuning;
pub(crate) use rivet_core::facade::answer;
pub(crate) use rivet_core::facade::error;
#[cfg(test)]
pub(crate) use rivet_core::facade::object_name;
pub(crate) use rivet_core::facade::scalar;
pub(crate) use rivet_core::facade::sql;
pub(crate) use rivet_core::facade::test_hook;
#[cfg(any(test, feature = "testkit"))]
pub(crate) use rivet_core::facade::test_stub;
pub(crate) use rivet_core::facade::types;
pub(crate) use rivet_env::facade::host_env;
