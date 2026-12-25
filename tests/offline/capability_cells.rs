//! Every engine x capability cell, generated from the seam: the built `rivet check` refuses a refused capability by its code and reads past the refusal where the engine supports it.

use rivet::capability_for_tests::{CapabilityCell, capability_cells};
use std::process::Command;

const PAST_CONFIG: &str = "RIVET_SOURCE_";
const RIVET_BIN: &str = env!("CARGO_BIN_EXE_rivet");

/// The probe of a supported cell with nothing to wait for: the bucket on a closed local port without a login, not Google's metadata server, and MongoDB's address as a URL that gives up after 300 ms, not 10 s. A refused cell keeps its probe.
fn reaching_fast(cell: &CapabilityCell, probe: &str) -> String {
    if cell.refusal.is_some() {
        return probe.to_string();
    }
    probe
        .replace(
            "type: gcs, bucket: b,",
            "type: gcs, bucket: b, endpoint: \"http://127.0.0.1:1\", allow_anonymous: true,",
        )
        .replace(
            "type: mongo, host: 127.0.0.1, port: 1, user: u, password: p, database: db",
            "type: mongo, url: \"mongodb://u:p@127.0.0.1:1/db?serverSelectionTimeoutMS=300\"",
        )
}

/// Runs `rivet check` on the cell's probe config and returns (exit code, stdout + stderr).
fn check(cell: &CapabilityCell, probe: &str) -> (i32, String) {
    let dir = tempfile::tempdir().expect("tempdir");
    let config = dir.path().join("rivet.yaml");
    std::fs::write(&config, reaching_fast(cell, probe)).expect("write probe");
    let out = Command::new(RIVET_BIN)
        .current_dir(dir.path())
        .args(["check", "--config", "rivet.yaml"])
        .output()
        .unwrap_or_else(|e| panic!("{} x {}: spawn: {e}", cell.engine, cell.capability));
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.code().unwrap_or(-1), text)
}

#[test]
fn the_built_binary_answers_every_engine_capability_cell_as_the_seam_does() {
    let cells = capability_cells();
    let probed: Vec<(&CapabilityCell, &String)> = cells
        .iter()
        .filter_map(|c| c.probe.as_ref().map(|p| (c, p)))
        .collect();
    let results: Vec<(i32, String)> = std::thread::scope(|scope| {
        let runs: Vec<_> = probed
            .iter()
            .map(|(cell, probe)| scope.spawn(move || check(cell, probe)))
            .collect();
        runs.into_iter()
            .map(|run| run.join().expect("check thread"))
            .collect()
    });
    let mut refused = 0;
    let mut supported = 0;
    for ((cell, _), (exit, text)) in probed.iter().zip(&results) {
        let name = format!("{} x {}", cell.engine, cell.capability);
        match &cell.refusal {
            Some(r) => {
                refused += 1;
                assert_ne!(*exit, 0, "{name}: must be refused\n{text}");
                assert!(text.contains(r.code), "{name}: want {}\n{text}", r.code);
                assert!(text.contains(&r.why), "{name}: want the reason\n{text}");
            }
            None => {
                supported += 1;
                assert!(
                    *exit == 0 || text.contains(PAST_CONFIG),
                    "{name}: supported, so config validation passes and the check reaches the source or passes\n{text}"
                );
            }
        }
    }
    assert!(
        refused > 0 && supported > 0,
        "{refused} refused and {supported} supported cells ran"
    );
}
