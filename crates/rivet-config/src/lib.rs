//! Rivet's config layer (ADR-0044): the config model and its parsing, tuning profiles, enrichment, quality checks and the journal.

#![deny(
    clippy::disallowed_macros,
    clippy::disallowed_methods,
    clippy::disallowed_types
)]

#[macro_use]
extern crate rivet_core;

pub(crate) use rivet_core::{config_bail, rivet_bail};

pub mod config;
pub mod enrich;
pub mod journal;
pub mod quality;
pub mod tuning;

pub(crate) use rivet_core::engine;
pub(crate) use rivet_core::error;
pub(crate) use rivet_core::gcp_auth;
pub(crate) use rivet_core::host_env;
pub(crate) use rivet_core::redact;
pub(crate) use rivet_core::secret;
#[cfg(test)]
pub(crate) use rivet_core::test_arrow;
#[cfg(test)]
pub(crate) use rivet_core::test_budget;
#[cfg(test)]
pub(crate) use rivet_core::test_stub;
pub(crate) use rivet_core::types;
pub(crate) use rivet_core::unreachable;
pub(crate) use rivet_core::url_text;
