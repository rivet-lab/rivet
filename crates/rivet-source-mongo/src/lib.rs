//! Rivet's MongoDB source engine (ADR-0044): its session, document reader, catalog and change-stream reader, under its old path `source::mongo`.

#[macro_use]
extern crate rivet_core;

pub(crate) use rivet_core::rivet_bail;

/// The source layer as the engine sees it: the shared source code of `rivet-source` and this engine's module.
pub mod source {
    pub(crate) use rivet_source::source::*;
    pub mod mongo;
}

pub(crate) use rivet_config::config;
#[cfg(test)]
pub(crate) use rivet_config::tuning;
pub(crate) use rivet_core::error;
pub(crate) use rivet_core::sql;
#[cfg(test)]
pub(crate) use rivet_core::test_stub;
pub(crate) use rivet_core::types;
