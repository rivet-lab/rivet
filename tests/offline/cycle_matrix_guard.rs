//! docs/cycle-matrix.yaml and its engine cells are the generator's output over the product's axes (ADR-0042 D8, ADR-0043 H11): `dev/pytools/cycle_matrix.py`.

use rivet::capability_for_tests::capability_cells;
use rivet::config::load::LoadTargetKind;
use rivet::config::{ExportMode, SourceType};
use rivet_core::facade::types::target::ExportTarget;
use std::io::Write as _;
use std::process::{Command, Stdio};

/// The variable that makes `the_cycle_matrix_is_the_generators_output` rewrite the matrix and its cells.
const WRITE_ENV: &str = "RIVET_CYCLE_MATRIX_WRITE";

/// The axes the generator reads, from each enum's `ALL`, the capability seam's refusals and the need markers of tests/common/need.rs.
fn axes() -> serde_json::Value {
    let refused: Vec<serde_json::Value> = capability_cells()
        .into_iter()
        .filter(|c| c.refusal.is_some())
        .map(|c| serde_json::json!({ "engine": c.engine, "capability": c.capability }))
        .collect();
    serde_json::json!({
        "modes": ExportMode::ALL.map(ExportMode::as_str),
        "targets": ExportTarget::ALL.map(ExportTarget::label),
        "load_targets": LoadTargetKind::ALL.map(LoadTargetKind::label),
        "engines": SourceType::ALL.map(SourceType::key_name),
        "refused": refused,
        "stand_needs": crate::need::ENTRIES,
    })
}

/// Run the generator with `args` and `input` on stdin: its exit success and its stdout and stderr.
fn cycle_matrix(args: &[&str], input: &str) -> (bool, String) {
    let mut child = Command::new("python3")
        .args(["-m", "dev.pytools.cycle_matrix"])
        .args(args)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("python3 is a prerequisite of every gate script in this repo");
    child
        .stdin
        .take()
        .expect("piped stdin")
        .write_all(input.as_bytes())
        .expect("write the axes");
    let out = child.wait_with_output().expect("the generator exits");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.success(), text)
}

#[test]
fn the_cycle_generator_grades_its_own_fixture() {
    let (ok, text) = cycle_matrix(&["--self-test"], "");
    assert!(ok, "{text}");
    assert_eq!(text.trim(), "cycle_matrix self-test: ok");
}

#[test]
fn the_cycle_matrix_is_the_generators_output() {
    let write = std::env::var(WRITE_ENV).as_deref() == Ok("1");
    let args: &[&str] = if write { &["--write"] } else { &[] };
    let (ok, text) = cycle_matrix(args, &axes().to_string());
    assert!(ok, "{text}");
    let counts: serde_json::Value =
        serde_json::from_str(text.trim()).expect("the generator prints one JSON object");
    let rows = ExportMode::ALL.len() * ExportTarget::ALL.len();
    assert_eq!(counts["rows"], rows, "{counts}");
    assert!(
        counts["cells"].as_u64() > Some(0),
        "the generator emits no cell: {counts}"
    );
}
