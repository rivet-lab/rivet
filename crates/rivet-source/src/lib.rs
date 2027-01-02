//! Rivet's source layer (ADR-0044): the `Source` trait, the shared source code, the engine readers and the connection seam.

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

mod source;

pub(crate) use rivet_config::facade::config;
pub(crate) use rivet_config::facade::enrich;
pub(crate) use rivet_config::facade::tuning;
pub(crate) use rivet_core::facade::answer;
pub(crate) use rivet_core::facade::durable;
pub(crate) use rivet_core::facade::error;
pub(crate) use rivet_core::facade::private_file;
pub(crate) use rivet_core::facade::scalar;
pub(crate) use rivet_core::facade::secret;
#[cfg(feature = "seeded")]
pub(crate) use rivet_core::facade::seeded;
pub(crate) use rivet_core::facade::sql;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_arrow;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_budget;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_num;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_stub;
pub(crate) use rivet_core::facade::types;
pub(crate) use rivet_env::facade::host_env;
