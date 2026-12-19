//! Rivet's Oracle Database engine (ADR-0044): its reader, decoders, LogMiner CDC reader and catalog SQL.

#[macro_use]
extern crate rivet_core;

pub(crate) use rivet_core::rivet_bail;

/// The source layer as the engine sees it: the shared `rivet-source` items and this engine's module.
pub mod source {
    pub(crate) use rivet_source::source::*;

    pub mod oracle;
}

pub(crate) use rivet_config::config;
pub(crate) use rivet_core::error;
#[cfg(test)]
pub(crate) use rivet_core::redact;
pub(crate) use rivet_core::secret;
pub(crate) use rivet_core::sql;
pub(crate) use rivet_core::types;
pub(crate) use rivet_core::url_text;
