//! Rivet's SQL Server source engine (ADR-0044): its driver, row loop, decoders, CDC reader and catalog SQL text.

#[macro_use]
extern crate rivet_core;

pub(crate) use rivet_core::rivet_bail;

pub mod mssql;

pub(crate) use rivet_config::config;
#[cfg(test)]
pub(crate) use rivet_config::tuning;
pub(crate) use rivet_core::error;
#[cfg(test)]
pub(crate) use rivet_core::redact;
pub(crate) use rivet_core::secret;
#[cfg(feature = "seeded")]
pub(crate) use rivet_core::seeded;
pub(crate) use rivet_core::sql;
#[cfg(test)]
pub(crate) use rivet_core::test_num;
pub(crate) use rivet_core::types;
pub(crate) use rivet_core::url_text;
pub(crate) use rivet_source::source;
