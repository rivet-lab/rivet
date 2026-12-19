//! Rivet's source layer (ADR-0044): the `Source` trait, the shared source code, the engine readers and the connection seam.
#![cfg_attr(test, expect(clippy::disallowed_macros, clippy::disallowed_methods))]

#[macro_use]
extern crate rivet_core;

pub(crate) use rivet_core::rivet_bail;

pub mod connect;
pub mod source;

pub(crate) use rivet_config::config;
pub(crate) use rivet_config::enrich;
pub(crate) use rivet_config::tuning;
pub(crate) use rivet_core::error;
pub(crate) use rivet_core::host_env;
#[cfg(test)]
pub(crate) use rivet_core::object_name;
#[cfg(test)]
pub(crate) use rivet_core::redact;
pub(crate) use rivet_core::secret;
#[cfg(feature = "seeded")]
pub(crate) use rivet_core::seeded;
#[cfg(test)]
pub(crate) use rivet_core::skip_log;
pub(crate) use rivet_core::sql;
#[cfg(test)]
pub(crate) use rivet_core::test_arrow;
#[cfg(test)]
pub(crate) use rivet_core::test_budget;
pub(crate) use rivet_core::test_hook;
#[cfg(test)]
pub(crate) use rivet_core::test_num;
#[cfg(any(test, feature = "testkit"))]
pub(crate) use rivet_core::test_stub;
pub(crate) use rivet_core::types;
pub(crate) use rivet_core::unreachable;
pub(crate) use rivet_core::url_text;
