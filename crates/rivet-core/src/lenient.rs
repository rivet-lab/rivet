//! Steps a caller goes on without.

use std::fmt::Display;

/// Goes on without `what` when it fails; the failure goes to the debug log.
pub fn best_effort<T>(what: &str, done: std::result::Result<T, impl Display>) {
    drop(or_without(what, done));
}

/// The value of `what`, or none when it failed; the failure goes to the debug log.
pub fn or_without<T>(what: &str, done: std::result::Result<T, impl Display>) -> Option<T> {
    done.map_err(|e| log::debug!("{what} failed, going on without it: {e:#}"))
        .ok()
}

#[cfg(test)]
mod tests {
    use crate::lenient::or_without;

    #[test]
    fn a_step_gone_on_without_gives_its_value_or_none() {
        assert_eq!(or_without("a step", Ok::<_, String>(1)), Some(1));
        assert_eq!(or_without("a step", Err::<i32, _>("no answer")), None);
    }
}
