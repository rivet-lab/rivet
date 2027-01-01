//! The public surface of rivet-env: every item named outside the crate, by module path.

pub mod host_env {
    pub use crate::host_env::{
        EnvVar, note_credential, operator_var, why_unreadable, withheld_from_a_child,
    };
    #[cfg(any(test, feature = "testkit"))]
    pub use crate::host_env::{remove, set};
}
