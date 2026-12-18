//! Rivet's delivery layer (ADR-0044): the file formats, the storage destinations and the run manifest.

#[macro_use]
extern crate rivet_core;

pub(crate) use rivet_core::rivet_bail;

pub mod destination;
pub mod format;
pub mod manifest;

pub(crate) use rivet_config::config;
pub(crate) use rivet_config::enrich;
pub(crate) use rivet_core::error;
pub(crate) use rivet_core::gcp_auth;
pub(crate) use rivet_core::host_env;
#[cfg(test)]
pub(crate) use rivet_core::redact;
pub(crate) use rivet_core::secret;
pub(crate) use rivet_core::test_hook;
#[cfg(test)]
pub(crate) use rivet_core::test_stub;
pub(crate) use rivet_core::types;
pub(crate) use rivet_state::state;
