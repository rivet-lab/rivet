//! Rivet's state layer (ADR-0044): the SQLite and PostgreSQL state store, its migrations, cursors, checkpoints and leases.

#[macro_use]
extern crate rivet_core;

#[cfg(test)]
#[macro_use]
mod test_error;

pub(crate) use rivet_core::rivet_bail;

pub mod state;

pub(crate) use rivet_config::config;
pub(crate) use rivet_config::journal;
pub(crate) use rivet_core::engine;
pub(crate) use rivet_core::error;
pub(crate) use rivet_core::redact;
pub(crate) use rivet_core::secret;
#[cfg(any(test, feature = "testkit"))]
pub(crate) use rivet_core::skip_log;
#[cfg(test)]
pub(crate) use rivet_core::test_budget;
pub(crate) use rivet_core::types;
