//! The lowest layer of rivet (ADR-0044): errors, credentials and redaction, the type system, the SQL dialect and the engine identity.

#![cfg_attr(
    not(test),
    deny(clippy::unreachable, clippy::indexing_slicing, clippy::string_slice)
)]
#![forbid(clippy::disallowed_macros, clippy::disallowed_types)]
#![deny(
    clippy::disallowed_methods,
    clippy::print_stdout,
    clippy::print_stderr,
    clippy::panic,
    unreachable_pub
)]
#![cfg_attr(
    not(test),
    deny(
        clippy::case_sensitive_file_extension_comparisons,
        clippy::float_cmp,
        clippy::let_underscore_must_use,
        clippy::unchecked_time_subtraction,
        clippy::unused_result_ok,
        let_underscore_drop
    )
)]

#[macro_use]
mod seeded;
#[macro_use]
mod console;

pub mod facade;

mod answer;
mod ca_file;
mod change_order;
mod durable;
mod egress;
mod engine;
#[cfg(any(test, feature = "testkit"))]
#[macro_use]
mod test_fail;
#[macro_use]
mod error;
mod gcp_auth;
mod http;
mod lenient;
#[cfg(any(test, feature = "testkit"))]
mod object_name;
mod private_file;
mod redact;
mod resource;
mod runner;
mod scalar;
mod secret;
#[cfg(any(test, feature = "testkit"))]
mod skip_log;
mod sql;
#[cfg(any(test, feature = "testkit"))]
mod test_arrow;
#[cfg(any(test, feature = "testkit"))]
mod test_budget;
mod test_hook;
#[cfg(any(test, feature = "testkit"))]
mod test_num;
#[cfg(any(test, feature = "testkit"))]
mod test_stub;
mod types;
mod unreachable;
mod url_text;
mod workers;

pub(crate) use rivet_env::facade::host_env;
