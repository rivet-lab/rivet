//! Steps a caller goes on without.

/// Goes on without `what` when it fails; the failure goes to the debug log.
pub fn best_effort<T>(what: &str, done: std::result::Result<T, impl std::fmt::Display>) {
    if let Err(e) = done {
        log::debug!("{what} failed, going on without it: {e:#}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A log that prints every record to stderr.
    struct Printed;

    impl log::Log for Printed {
        fn enabled(&self, _: &log::Metadata) -> bool {
            true
        }
        fn log(&self, r: &log::Record) {
            crate::eprintln!("{} {}", r.level(), r.args());
        }
        fn flush(&self) {}
    }

    /// A failure is told in the debug log with its cause, and a success says nothing.
    #[test]
    fn a_step_gone_without_is_told_in_the_debug_log() {
        let told = crate::test_stub::stderr_of(
            "lenient::tests::a_step_gone_without_is_told_in_the_debug_log",
            || {
                log::set_logger(&Printed).expect("this process has no log yet");
                log::set_max_level(log::LevelFilter::Debug);
                best_effort("removing a file", Ok::<_, String>(1));
                best_effort("closing a session", Err::<(), _>("no answer"));
            },
        );
        if let Some(told) = told {
            assert_eq!(
                told,
                "DEBUG closing a session failed, going on without it: no answer\n"
            );
        }
    }
}
