//! The lowest layer of rivet (ADR-0044): errors, credentials and redaction, the type system, the SQL dialect and the engine identity.
#![cfg_attr(test, expect(clippy::disallowed_macros, clippy::disallowed_methods))]

#[macro_use]
pub mod seeded;

pub mod engine;
pub mod error;
pub mod gcp_auth;
pub mod host_env;
#[cfg(any(test, feature = "testkit"))]
pub mod object_name;
pub mod redact;
pub mod resource;
pub mod scalar;
pub mod secret;
#[cfg(any(test, feature = "testkit"))]
pub mod skip_log;
pub mod sql;
#[cfg(any(test, feature = "testkit"))]
pub mod test_arrow;
#[cfg(any(test, feature = "testkit"))]
pub mod test_budget;
pub mod test_hook;
#[cfg(any(test, feature = "testkit"))]
#[cfg(any(test, feature = "testkit"))]
pub mod test_num;
#[cfg(any(test, feature = "testkit"))]
pub mod test_stub;
pub mod types;
pub mod unreachable;
pub mod url_text;
pub mod workers;
