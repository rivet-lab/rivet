//! The bottom layer of rivet (ADR-0044): `EnvVar`, every environment variable the product reads, and the one crate that reads the process environment.

pub mod facade;

mod host_env;
