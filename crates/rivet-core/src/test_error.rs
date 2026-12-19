//! Uncoded errors for unit tests; product code raises coded errors only.

/// An uncoded error built from `args` the way `anyhow!` builds it.
#[expect(
    clippy::disallowed_methods,
    reason = "a unit test builds an uncoded error"
)]
pub(crate) fn from_args(args: std::fmt::Arguments<'_>) -> anyhow::Error {
    match args.as_str() {
        Some(message) => anyhow::Error::msg(message),
        None => anyhow::Error::msg(std::fmt::format(args)),
    }
}

/// An uncoded error, as `anyhow!` builds it from a format string.
macro_rules! test_anyhow {
    ($($arg:tt)+) => {
        $crate::test_error::from_args(format_args!($($arg)+))
    };
}

/// Return an uncoded error, as `bail!` does.
macro_rules! test_bail {
    ($($arg:tt)+) => {
        return Err(test_anyhow!($($arg)+))
    };
}

/// Return an uncoded error unless `cond` holds, as `ensure!` does.
macro_rules! test_ensure {
    ($cond:expr, $($arg:tt)+) => {
        if !($cond) {
            test_bail!($($arg)+);
        }
    };
}
