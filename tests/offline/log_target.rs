//! A line logged from any workspace library is printed and filtered under the `rivet::` target the one-crate binary gave it.

use log::Log as _;
use std::path::Path;
use std::sync::Mutex;

static ROUTED: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Keeps every routed line that carries this file's marker.
fn keep(line: String) -> bool {
    if line.contains("workspace-target-probe") {
        ROUTED.lock().unwrap_or_else(|p| p.into_inner()).push(line);
    }
    true
}

/// The `[lib] name` of every workspace crate under `crates/`, in path order.
fn workspace_lib_names() -> Vec<String> {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).join("crates");
    let mut dirs: Vec<_> = std::fs::read_dir(&crates)
        .expect("read crates/")
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.join("Cargo.toml").is_file())
        .collect();
    dirs.sort();
    dirs.iter()
        .map(|dir| {
            let manifest = std::fs::read_to_string(dir.join("Cargo.toml")).expect("read manifest");
            let lib = manifest
                .split("\n[")
                .find_map(|table| table.strip_prefix("lib]"))
                .unwrap_or_else(|| panic!("{} declares no [lib] table", dir.display()));
            lib.lines()
                .find_map(|l| l.strip_prefix("name = \""))
                .and_then(|l| l.strip_suffix('"'))
                .unwrap_or_else(|| panic!("{} names no lib", dir.display()))
                .to_string()
        })
        .collect()
}

/// Every workspace library's line is routed as `rivet::<module>` and selected by a filter that names that path.
#[test]
fn every_workspace_library_logs_and_filters_under_the_binary_target() {
    let libs = workspace_lib_names();
    assert!(
        libs.iter().any(|l| l == "rivet_core"),
        "the walk of crates/ missed the logger's own crate: {libs:?}"
    );
    let logger = rivet::redact::routed_logger_for_test(
        env_logger::Builder::new()
            .parse_filters("error,rivet::probe_module=warn")
            .build(),
        keep,
    );
    ROUTED.lock().unwrap_or_else(|p| p.into_inner()).clear();
    for lib in &libs {
        for module in ["probe_module", "other_module"] {
            logger.log(
                &log::Record::builder()
                    .level(log::Level::Warn)
                    .target(&format!("{lib}::{module}"))
                    .args(format_args!("workspace-target-probe {lib}"))
                    .build(),
            );
        }
    }
    let routed = ROUTED.lock().unwrap_or_else(|p| p.into_inner()).clone();
    let wanted: Vec<String> = libs
        .iter()
        .map(|lib| format!("WARN rivet::probe_module] workspace-target-probe {lib}"))
        .collect();
    let got: Vec<String> = routed
        .iter()
        .map(|l| {
            l.split_once(' ')
                .map_or(l.as_str(), |(_, rest)| rest)
                .to_string()
        })
        .collect();
    assert_eq!(got, wanted);
}
