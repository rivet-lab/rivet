//! The one WARN log capture unit tests read warnings through.

/// Captures WARN records, because the run-over-run self-check has no other observable.
struct WarnCapture;
static WARN_LINES: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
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

/// Installs the capture as the process logger, once.
pub(crate) fn install_warn_capture() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        let _ = log::set_logger(&WARN_CAPTURE);
        log::set_max_level(log::LevelFilter::Warn);
    });
}

/// The captured WARN lines that contain `needle`.
pub(crate) fn captured_warnings_mentioning(needle: &str) -> Vec<String> {
    WARN_LINES
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .filter(|l| l.contains(needle))
        .cloned()
        .collect()
}
