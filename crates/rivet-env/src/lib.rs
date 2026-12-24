//! The bottom layer of rivet (ADR-0044): `EnvVar`, every environment variable the product reads, and the one crate that reads the process environment.

#![cfg_attr(
    not(test),
    deny(
        clippy::unreachable,
        clippy::arithmetic_side_effects,
        clippy::indexing_slicing,
        clippy::string_slice
    )
)]

pub mod facade;

mod host_env;
