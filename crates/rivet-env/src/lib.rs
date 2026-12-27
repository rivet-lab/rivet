//! The bottom layer of rivet (ADR-0044): `EnvVar`, every environment variable the product reads, and the one crate that reads the process environment.

#![cfg_attr(
    not(test),
    deny(
        clippy::unreachable,
        clippy::indexing_slicing,
        clippy::string_slice,
        clippy::float_cmp,
        clippy::let_underscore_must_use,
        clippy::unchecked_time_subtraction,
        clippy::unused_result_ok
    )
)]

pub mod facade;

mod host_env;
