//! CLI surface for the `rivet` binary.

pub(crate) mod args;
mod dispatch;
mod params;
pub(crate) mod roles;
pub(crate) mod validate;

pub use args::parse_cli;
pub use dispatch::dispatch;

/// Where the process logger sends a line first: the in-process renderer's channel.
pub(crate) const LOG_ROUTE: crate::redact::LogRoute = crate::pipeline::ipc::route_log_line;

/// The `rivet` binary's entry point: parse, dispatch, report a failure, exit with its class.
pub fn run_binary() {
    crate::redact::install_logger(LOG_ROUTE);
    #[cfg(feature = "oracle")]
    #[expect(
        deprecated,
        reason = "one crypto provider for every engine; ring stays"
    )]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let cli = parse_cli();
    let json_errors = cli.json_errors;
    crate::state::set_lock_wait(cli.lock_wait);
    if let Err(e) = dispatch(cli).and_then(|()| rivet_core::facade::console::finish()) {
        let msg = crate::redact::sanitize_terminal(&crate::redact::redact_error(&e));
        let exit_class = crate::error::classify_exit(&e);
        let code = crate::error::error_code(&e);
        if json_errors {
            let mut obj = serde_json::json!({ "error": msg, "exit_class": exit_class });
            if let (Some(c), Some(fields)) = (code, obj.as_object_mut()) {
                fields.insert("code".to_string(), serde_json::json!(c));
            }
            eprintln!("{obj}");
        } else {
            let line = crate::redact::sanitize_terminal(&crate::redact::coded_line(&e));
            eprintln!("Error: {line}");
        }
        std::process::exit(exit_class);
    }
}

#[cfg(test)]
mod logger_tests {
    use crate::redact::{errors_logged, routed_logger_for_test};
    use log::Log as _;
    use std::sync::{Arc, Mutex};

    /// An `env_logger` at `warn` whose stderr is this buffer, routed as the binary routes it.
    fn logger(sink: Arc<Mutex<Vec<u8>>>) -> impl log::Log {
        struct Sink(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Sink {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let inner = env_logger::Builder::new()
            .filter_level(log::LevelFilter::Warn)
            .target(env_logger::Target::Pipe(Box::new(Sink(sink))))
            .build();
        routed_logger_for_test(inner, crate::cli::LOG_ROUTE)
    }

    /// Every ERROR line the logger writes is counted, a WARN line is not.
    #[test]
    fn the_logger_counts_its_error_lines() {
        let _serial = crate::pipeline::parent_ui::retry_counter_test_lock()
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let l = logger(Arc::new(Mutex::new(Vec::new())));
        let before = errors_logged();
        l.log(&record(log::Level::Error, format_args!("one")));
        l.log(&record(log::Level::Error, format_args!("two")));
        assert!(errors_logged() >= before + 2, "two ERROR lines counted");
    }

    fn record<'a>(level: log::Level, args: std::fmt::Arguments<'a>) -> log::Record<'a> {
        log::Record::builder()
            .level(level)
            .target("rivet::t")
            .args(args)
            .build()
    }

    /// A log line goes to the renderer's channel while one is installed and to stderr otherwise; a filtered record reaches neither.
    #[test]
    fn a_log_line_goes_to_the_renderer_when_one_owns_the_screen_else_to_stderr() {
        let _serial = crate::pipeline::parent_ui::retry_counter_test_lock()
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let sink = Arc::new(Mutex::new(Vec::new()));
        let lg = logger(sink.clone());
        assert!(lg.enabled(&log::Metadata::builder().level(log::Level::Warn).build()));
        assert!(!lg.enabled(&log::Metadata::builder().level(log::Level::Info).build()));

        let (tx, rx) = std::sync::mpsc::channel();
        crate::pipeline::ipc::install_in_process_tx(tx);
        lg.log(&record(
            log::Level::Warn,
            format_args!("slow mysql://u:pw@h/db"),
        ));
        lg.log(&record(log::Level::Info, format_args!("chatter")));
        crate::pipeline::ipc::clear_in_process_tx();
        let routed: Vec<String> = rx
            .try_iter()
            .map(|m| match m {
                crate::pipeline::parent_ui::UiMessage::Log(l) => l,
                other @ (crate::pipeline::parent_ui::UiMessage::Event(_)
                | crate::pipeline::parent_ui::UiMessage::ChildClosed { .. }) => {
                    panic!("not a log line: {other:?}")
                }
            })
            .collect();
        assert_eq!(
            routed.len(),
            1,
            "the WARN routed, the INFO filtered: {routed:?}"
        );
        assert!(
            routed[0].contains("WARN rivet::t] slow") && !routed[0].contains("pw@"),
            "formatted through the redacting line: {}",
            routed[0]
        );
        assert!(
            sink.lock().unwrap().is_empty(),
            "nothing reached stderr while the renderer owned the screen"
        );

        lg.log(&record(
            log::Level::Warn,
            format_args!("after the renderer"),
        ));
        let stderr = String::from_utf8(sink.lock().unwrap().clone()).unwrap();
        assert!(stderr.contains("after the renderer"), "{stderr:?}");
    }
}
