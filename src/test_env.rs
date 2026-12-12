//! Process-environment changes for unit tests: the one place that holds the unsafe.

use std::ffi::OsStr;

/// Set `key` to `value` in this process.
pub(crate) fn set(key: impl AsRef<OsStr>, value: impl AsRef<OsStr>) {
    // SAFETY: std serialises its own environment access and no test thread reads the environment through C.
    unsafe { std::env::set_var(key, value) }
}

/// Remove `key` from this process's environment.
pub(crate) fn remove(key: impl AsRef<OsStr>) {
    // SAFETY: std serialises its own environment access and no test thread reads the environment through C.
    unsafe { std::env::remove_var(key) }
}
