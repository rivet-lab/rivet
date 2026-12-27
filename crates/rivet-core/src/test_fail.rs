//! The one way test support fails the running test.

/// Fail the running test with `args` and the caller printed and as the unwind payload, the one home behind `test_panic!`.
#[track_caller]
pub fn test_failed(args: std::fmt::Arguments<'_>) -> ! {
    let at = std::panic::Location::caller();
    let told = std::io::Write::write_fmt(
        &mut std::io::stderr(),
        format_args!("test support failed at {at}: {args}\n"),
    );
    let mut why = std::fmt::format(args);
    if let Err(e) = told {
        why.push_str(&format!(" (stderr did not take it: {e})"));
    }
    std::panic::resume_unwind(Box::new(why))
}

/// Fail the running test from test support, as `panic!` does.
#[macro_export]
macro_rules! test_panic {
    ($($arg:tt)+) => {
        $crate::facade::test_fail::test_failed(format_args!($($arg)+))
    };
}
