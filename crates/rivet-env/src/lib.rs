//! The bottom layer of rivet (ADR-0044): `EnvVar`, every environment variable the product reads, and the one crate that reads the process environment.

mod host_env;

pub use host_env::{EnvVar, operator_var};
#[cfg(any(test, feature = "testkit"))]
pub use host_env::{remove, set};
