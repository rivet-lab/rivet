//! Steps a caller goes on without.

/// Goes on without `what` when it fails; the failure goes to the debug log.
pub fn best_effort<T>(what: &str, done: std::result::Result<T, impl std::fmt::Display>) {
    if let Err(e) = done {
        log::debug!("{what} failed, going on without it: {e:#}");
    }
}
