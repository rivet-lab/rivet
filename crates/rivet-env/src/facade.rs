//! The public surface of rivet-env: every item named outside the crate, by module path.

pub mod host_env {
    pub use crate::host_env::{EnvVar, operator_var, why_unreadable};
    #[cfg(any(test, feature = "testkit"))]
    pub use crate::host_env::{remove, set};
}
