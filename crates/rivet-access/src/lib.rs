//! Rivet's access layer (ADR-0044): the one owner of the connections a command opens to its source.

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

pub mod facade;

mod sessions;
#[cfg(any(test, feature = "testkit"))]
mod testkit;

pub(crate) use rivet_config::facade::config;
pub(crate) use rivet_core::facade::error;
pub(crate) use rivet_source::facade::source;
