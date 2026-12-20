//! Rivet's bigquery load target (ADR-0044): its loader, SQL dialect and type and partition rules.

#[macro_use]
extern crate rivet_core;

pub(crate) use rivet_core::rivet_bail;

pub mod bigquery;
pub mod bq_rest;
#[cfg(test)]
mod cdc_tests;

pub(crate) use rivet_config::config;
#[cfg(test)]
pub(crate) use rivet_config::enrich;
pub(crate) use rivet_core::error;
pub(crate) use rivet_core::gcp_auth;
pub(crate) use rivet_core::host_env;
pub(crate) use rivet_core::secret;
#[cfg(test)]
pub(crate) use rivet_core::skip_log;
#[cfg(test)]
pub(crate) use rivet_core::test_budget;
pub(crate) use rivet_core::test_hook;
#[cfg(any(test, feature = "testkit"))]
pub(crate) use rivet_core::test_stub;
pub(crate) use rivet_core::types;
pub(crate) use rivet_core::unreachable;
pub(crate) use rivet_delivery::destination;
pub(crate) use rivet_load::load;
pub(crate) use rivet_source::source;
