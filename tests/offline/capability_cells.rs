//! Every engine x capability cell, generated from the seam: the built `rivet check` refuses a refused capability by its code and reads past the refusal where the engine supports it.

use rivet::capability_for_tests::{CapabilityCell, capability_cells};
use std::process::Command;

const PAST_CONFIG: &str = "RIVET_SOURCE_";
const RIVET_BIN: &str = env!("CARGO_BIN_EXE_rivet");

/// Runs `rivet check` on the cell's probe config and returns (exit code, stdout + stderr).
fn check(cell: &CapabilityCell, probe: &str) -> (i32, String) {
    let dir = tempfile::tempdir().expect("tempdir");
    let config = dir.path().join("rivet.yaml");
    std::fs::write(&config, probe).expect("write probe");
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
