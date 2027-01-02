//! The run-window bracket over an engine whose temp-file counter grows.

use crate::access::RunSessions;
use crate::pipeline::connecting_engine::Connecting;
use crate::pipeline::run::{HarmWindow, RunHarmBracket};
use crate::source::catalog::scripted::ScriptedSource;
use crate::source::engine_interface::Engines;
use crate::test_stub::warn_log::{captured_warnings_mentioning, install_warn_capture};
use std::sync::atomic::{AtomicI64, Ordering};

static TEMP_FILES: AtomicI64 = AtomicI64::new(0);

/// An engine whose every connect reports 500 more temp files than the one before.
const SPILLING: Connecting = Connecting(|| {
    let files = TEMP_FILES.fetch_add(500, Ordering::SeqCst);
    ScriptedSource::default().harm_with(move || Some(vec![("pg_temp_files".to_string(), files)]))
});

/// The bracket reads the source before and after the window and WARNs the spills between them.
#[test]
fn closing_the_bracket_warns_the_spills_of_its_window() {
    install_warn_capture();
    let engines = Engines {
        of: |_| &SPILLING,
        all: || &[&SPILLING],
    };
    let sessions = RunSessions::of_command(engines, |_| &SPILLING);
    let config = crate::config::Config::from_yaml(
        "source: { type: postgres, url: \"postgresql://u:p@127.0.0.1:1/db\" }\n\
         exports:\n\
         \x20 - name: e\n    table: t\n    mode: full\n    format: parquet\n\
         \x20   destination: { type: local, path: ./out }\n",
    )
    .expect("the fixture config loads");
    let (bracket, _) = RunHarmBracket::open(&sessions, &config.source);
    bracket.close_and_warn(HarmWindow::Pool {
        exports: 4242,
        slots: 7,
    });
    let said = captured_warnings_mentioning("4242 exports");
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].contains("500 temp-file spills"), "{said:?}");
}
