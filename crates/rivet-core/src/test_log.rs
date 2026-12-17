//! The WARN records a test binary logs, for tests whose only observable is a warning.

use std::sync::{Mutex, Once};

/// Captures WARN records into `WARN_LINES`.
struct WarnCapture;
static WARN_LINES: Mutex<Vec<String>> = Mutex::new(Vec::new());
static WARN_CAPTURE: WarnCapture = WarnCapture;

impl log::Log for WarnCapture {
    fn enabled(&self, m: &log::Metadata) -> bool {
        m.level() <= log::Level::Warn
    }
    fn log(&self, r: &log::Record) {
        if r.level() <= log::Level::Warn {
            WARN_LINES
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(r.args().to_string());
        }
    }
    fn flush(&self) {}
}

/// Install the capture as this test binary's logger, once.
pub fn install_warn_capture() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let _ = log::set_logger(&WARN_CAPTURE);
        log::set_max_level(log::LevelFilter::Warn);
    });
}

/// Every captured WARN line that contains `needle`.
pub fn captured_warnings_mentioning(needle: &str) -> Vec<String> {
    WARN_LINES
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .filter(|l| l.contains(needle))
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use log::Log;

    /// A record at `level` that says `text`, handed to the capture directly.
    fn hand(level: log::Level, text: &str) {
        WARN_CAPTURE.log(
            &log::Record::builder()
                .level(level)
                .args(format_args!("{text}"))
                .build(),
        );
    }

    /// The capture takes WARN and ERROR records and nothing below them.
    #[test]
    fn the_capture_takes_warn_and_error_records_and_nothing_below() {
        for (level, wanted) in [
            (log::Level::Error, true),
            (log::Level::Warn, true),
            (log::Level::Info, false),
            (log::Level::Debug, false),
        ] {
            let meta = log::Metadata::builder().level(level).build();
            assert_eq!(WARN_CAPTURE.enabled(&meta), wanted, "{level}");
            let text = format!("test_log hand {level}");
            hand(level, &text);
            assert_eq!(
                captured_warnings_mentioning(&text),
                if wanted { vec![text.clone()] } else { vec![] },
                "{level}"
            );
        }
    }

    /// Once installed, a `log::warn!` anywhere in the binary is captured, and only lines holding the needle are returned.
    #[test]
    fn an_installed_capture_returns_the_warnings_holding_the_needle_only() {
        install_warn_capture();
        log::warn!("test_log installed: one");
        log::warn!("test_log installed: two");
        assert_eq!(
            captured_warnings_mentioning("test_log installed: one"),
            vec!["test_log installed: one".to_string()]
        );
        assert!(captured_warnings_mentioning("test_log never said").is_empty());
    }
}
