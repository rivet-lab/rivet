//! Rivet's PostgreSQL source engine (ADR-0044): its reader, decoders, CDC reader, catalog SQL text and the pinned PostgreSQL reads.

#[macro_use]
extern crate rivet_core;

pub(crate) use rivet_core::rivet_bail;

/// The source side of the dial: the shared connect seam and the pinned PostgreSQL reads.
pub mod connect {
    pub mod postgres;
}

/// The PostgreSQL source engine beside the shared source code it builds on.
pub mod source {
    pub mod postgres;

    pub(crate) use rivet_source::source::*;
}

pub(crate) use rivet_config::config;
pub(crate) use rivet_config::tuning;
pub(crate) use rivet_core::error;
#[cfg(test)]
pub(crate) use rivet_core::object_name;
#[cfg(test)]
pub(crate) use rivet_core::skip_log;
pub(crate) use rivet_core::sql;
pub(crate) use rivet_core::test_hook;
#[cfg(any(test, feature = "testkit"))]
pub(crate) use rivet_core::test_stub;
pub(crate) use rivet_core::types;
