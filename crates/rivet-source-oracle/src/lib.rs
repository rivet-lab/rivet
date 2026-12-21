//! Rivet's Oracle Database engine (ADR-0044): its reader, decoders, LogMiner CDC reader and catalog SQL.

#[macro_use]
extern crate rivet_core;

pub(crate) use rivet_core::rivet_bail;

/// The source layer as the engine sees it: the shared `rivet-source` items and this engine's module.
pub mod facade;

mod source {
    pub(crate) use rivet_source::source::*;

    pub(crate) mod oracle;
}

pub(crate) use rivet_config::config;
pub(crate) use rivet_core::facade::error;
#[cfg(test)]
pub(crate) use rivet_core::facade::redact;
pub(crate) use rivet_core::facade::secret;
pub(crate) use rivet_core::facade::sql;
pub(crate) use rivet_core::facade::types;
pub(crate) use rivet_core::facade::url_text;
