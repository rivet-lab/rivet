//! Rivet's Iceberg load target (ADR-0044): the table metadata written over the exported Parquet files.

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

mod avro;
mod commit;
mod loader;
mod merge;
mod metadata;
mod schema;
mod table;
mod vector;
mod warehouse;

pub(crate) use rivet_config::facade::config;
pub(crate) use rivet_core::facade::change_order;
pub(crate) use rivet_core::facade::error;
pub(crate) use rivet_core::facade::scalar;
pub(crate) use rivet_core::facade::types;
pub(crate) use rivet_load::facade::load;
