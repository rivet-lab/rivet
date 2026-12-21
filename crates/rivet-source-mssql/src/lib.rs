//! Rivet's SQL Server source engine (ADR-0044): its driver, row loop, decoders, CDC reader and catalog SQL text.

#[macro_use]
extern crate rivet_core;

pub(crate) use rivet_core::rivet_bail;

pub mod facade;

mod mssql;

pub(crate) use rivet_config::config;
#[cfg(test)]
pub(crate) use rivet_config::tuning;
pub(crate) use rivet_core::facade::error;
#[cfg(test)]
pub(crate) use rivet_core::facade::redact;
pub(crate) use rivet_core::facade::secret;
#[cfg(feature = "seeded")]
pub(crate) use rivet_core::facade::seeded;
pub(crate) use rivet_core::facade::sql;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_num;
pub(crate) use rivet_core::facade::types;
pub(crate) use rivet_core::facade::url_text;
pub(crate) use rivet_source::source;
