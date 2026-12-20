//! Rivet's clickhouse load target (ADR-0044): its loader, SQL dialect and type and partition rules.

#[macro_use]
extern crate rivet_core;

pub(crate) use rivet_core::rivet_bail;

pub mod clickhouse;

pub(crate) use rivet_config::config;
pub(crate) use rivet_core::error;
pub(crate) use rivet_core::host_env;
pub(crate) use rivet_core::types;
pub(crate) use rivet_load::load;
pub(crate) use rivet_core::gcp_auth;
pub(crate) use rivet_core::secret;
pub(crate) use rivet_delivery::destination;
pub(crate) use rivet_source::source;
pub(crate) use rivet_core::test_hook;
pub(crate) use rivet_core::unreachable;
pub(crate) use rivet_config::tuning;
pub(crate) use rivet_core::redact;
#[cfg(test)]
pub(crate) use rivet_core::test_arrow;
#[cfg(any(test, feature = "testkit"))]
pub(crate) use rivet_core::test_stub;
