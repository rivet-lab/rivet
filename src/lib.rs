//! **Rivet** — CLI tool to export PostgreSQL and MySQL tables to Parquet/CSV files
//! (local, S3, GCS) with tuning profiles, preflight diagnostics, chunked parallelism,
//! retry logic, and SQLite-backed state tracking.
//!
//! # Not a stable public API
//!
//! This crate (`rivet-cli` on crates.io) is a **CLI product**, not an embeddable library.
//! The library target exists solely to support Rust's integration test harness (`tests/`
//! requires a library to link against). Internal modules may change at any patch release
//! without notice. See `docs/adr/0002-cli-product-vs-library.md` for the full decision.
//!
//! **Stable for integration tests**: `config`, `format`, `pipeline`, `resource`, `state`.
//! All other modules are `pub(crate)` and not reachable from external consumers.

#![deny(
    clippy::disallowed_macros,
    clippy::disallowed_methods,
    clippy::disallowed_types
)]

// Re-exported so a downstream crate implementing `source::BatchSink` uses the
// SAME arrow as this crate. Declaring arrow separately there would compile
// against a second copy whose types are unrelated — the error is confusing and
// the version skew is silent until it isn't.
pub use arrow;

#[macro_use]
extern crate rivet_core;

/// An uncoded error built from `args` the way `anyhow!` builds it.
#[cfg(test)]
#[expect(
    clippy::disallowed_methods,
    reason = "a unit test builds an uncoded error"
)]
fn test_error(args: std::fmt::Arguments<'_>) -> anyhow::Error {
    match args.as_str() {
        Some(message) => anyhow::Error::msg(message),
        None => anyhow::Error::msg(std::fmt::format(args)),
    }
}

/// An uncoded error, as `anyhow!` builds it from a format string.
#[cfg(test)]
macro_rules! test_anyhow {
    ($($arg:tt)+) => {
        $crate::test_error(format_args!($($arg)+))
    };
}

/// Return an uncoded error, as `bail!` does.
#[cfg(test)]
macro_rules! test_bail {
    ($($arg:tt)+) => {
        return Err(test_anyhow!($($arg)+))
    };
}

/// Return an uncoded error unless `cond` holds, as `ensure!` does.
#[cfg(test)]
macro_rules! test_ensure {
    ($cond:expr, $($arg:tt)+) => {
        if !($cond) {
            test_bail!($($arg)+);
        }
    };
}

pub use rivet_core::{config_bail, rivet_bail};

// Public — accessed by integration tests in tests/*.rs
pub use rivet_config::config;
pub(crate) use rivet_core::facade::engine;
pub use rivet_core::facade::error;
/// The connect seam, with the pinned PostgreSQL reads of the PostgreSQL engine crate under their old path.
pub(crate) mod connect {
    #[cfg(test)]
    pub(crate) use rivet_source::connect::*;
    pub(crate) use rivet_source_pg::facade::connect::*;
}
pub mod engines;
pub(crate) use rivet_core::facade::gcp_auth;
pub use rivet_delivery::format;
// Fuzz-only entry points (feature = "fuzzing"); not part of the public API.
#[cfg(feature = "fuzzing")]
pub mod fuzz;
pub use rivet_config::journal;
pub use rivet_delivery::manifest;
pub use rivet_load::facade::load;
pub mod pipeline;
pub use rivet_config::tuning;
pub use rivet_core::facade::resource;
pub use rivet_core::facade::types;
/// The source layer, with each engine crate's module under its old path.
pub mod source {
    pub use rivet_source::source::*;
    pub use rivet_source_pg::facade::source::*;
}
pub use rivet_state::state;

// Public for the `rivet-mcp` binary in src/bin/. Not part of any external
// API contract — same "internal, may change at any patch" disclaimer applies.
pub mod mcp;

// pub(crate) — internal implementation modules; not part of any external API contract
pub(crate) use rivet_delivery::destination;

/// Test-only re-exports of the otherwise `pub(crate)` `destination` module.
///
/// Integration tests in `tests/` need to construct a `Box<dyn Destination>`
/// to drive `pipeline::write_manifest` end-to-end, but the trait and factory
/// stay `pub(crate)` to keep the destination surface internal.  This window
/// re-exports just the two items required (`Destination`, `create_destination`)
/// behind a clearly-marked module name so the public crate API doesn't grow.
///
/// Not part of any external API contract — same "internal, may change at any
/// patch" disclaimer as the other lib modules in this file.
#[doc(hidden)]
pub mod destination_for_tests {
    pub use crate::destination::{Destination, ObjectMeta, create_destination};
}
/// The engine x capability cells of the seam, read by the docs-matrix guard and the binary cells (not an API).
#[doc(hidden)]
pub mod capability_for_tests {
    pub use crate::config::capability_cells::{CapabilityCell, CellRefusal, capability_cells};
    pub use crate::pipeline::runner_cells;
}
// Public since §5h: the auditor recomputes `_rivet_row_hash` over re-extracted
// sample rows, and it must do so with THIS function. A reimplementation on the
// consumer side would be a second thing that can drift from the extractor —
// which is exactly the failure §5h removes, and the reason there is only one
// hash left to recompute.
/// Google ADC support — an ADR-0026 extension-seam item.
///
/// A NARROW re-export (two items), not `pub mod destination`: the seam's own
/// principle is that every `pub` is a compatibility commitment, so the module
/// that happens to host the implementation stays private.
///
/// `reqsign`'s token loader resolves service account → impersonated →
/// external account → VM metadata and has NO `authorized_user` arm, so
/// anything that talks to a Google API natively — this crate's GCS
/// destination, and the first-party extension consumer's BigQuery client —
/// needs this loader or it authenticates in CI and fails on a developer
/// laptop. Exposing it is what keeps "never hand-roll a second auth path"
/// true across both sides of the seam rather than only inside this crate.
///
/// The loader also mints from a `service_account` KEY FILE (RFC 7523
/// jwt-bearer, RS256-signed in process), so a consumer holding a
/// `GOOGLE_APPLICATION_CREDENTIALS` key file gets a token from this seam
/// instead of a `gcloud` subprocess. That is a WIDENING, not a break: the item
/// names and signatures are unchanged (`AdcUserTokenLoader` keeps its name for
/// exactly that reason), and a shape rivet cannot mint — `external_account`
/// workload identity — still reads as `Ok(None)`.
///
/// (The consumer is named in docs/adr/0026, not here: the dependency-direction
/// guard keeps the paid tier out of MIT sources, manifest and comments alike.)
pub mod google_auth {
    pub use crate::gcp_auth::{AdcUserTokenLoader, try_authorized_user_loader};
}

// Its clap help text indents shell examples, which rustdoc would compile as doctests.
#[cfg(not(doctest))]
pub mod cli;
pub use rivet_config::enrich;
pub(crate) mod init;
pub(crate) mod notify;
pub(crate) mod plan;
pub(crate) use rivet_core::facade::host_env;
pub use rivet_core::facade::redact;
pub use rivet_core::facade::secret;
#[cfg(feature = "seeded")]
pub(crate) use rivet_core::facade::seeded;
#[cfg(test)]
pub(crate) use rivet_core::facade::skip_log;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_arrow;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_budget;
pub(crate) use rivet_core::facade::test_hook;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_num;
#[cfg(test)]
pub(crate) use rivet_core::facade::test_stub;
#[cfg(test)]
pub(crate) use rivet_core::facade::unreachable;
// Preflight diagnostics. The `check` and `doctor` entry points are invoked
// from `src/cli/dispatch.rs` (binary-only) and the internal
// `get_export_diagnostic` is used by `pipeline::plan_cmd` (lib + binary).
//
// We expose this as `pub mod` rather than `pub(crate) mod` so dead-code
// analysis sees the entry points as part of the crate's public API. Without
// that, the lib compilation unit (which doesn't depend on `cli::dispatch`)
// would mark the entire transitive surface as dead and force a blanket
// `#[allow(dead_code)]` that silences genuine dead code inside the module.
// Same "no external API contract" disclaimer as the other lib modules.
pub mod preflight;
pub(crate) use rivet_config::quality;
pub(crate) use rivet_core::facade::scalar;
pub(crate) use rivet_core::facade::sql;
pub(crate) use rivet_core::facade::workers;
#[cfg(test)]
mod load_tests;
pub(crate) mod targets;
pub(crate) use rivet_load_bigquery::facade::{bigquery, bq_rest};
pub(crate) use rivet_load_clickhouse::facade::clickhouse;
pub(crate) use rivet_load_snowflake::facade::snowflake;
