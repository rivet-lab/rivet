//! What makes a generated live cell grades its own fixtures (ADR-0042 D8, ADR-0043 H9): `dev/pytools/contract_cells.py`.

use std::process::Command;

/// Run the generator with `args`: its exit success and its stdout and stderr.
fn contract_cells(args: &[&str]) -> (bool, String) {
    let out = Command::new("python3")
        .args(["-m", "dev.pytools.contract_cells"])
        .args(args)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("python3 is a prerequisite of every gate script in this repo");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.success(), text)
}

#[test]
fn the_generator_grades_its_own_fixtures() {
    let (ok, text) = contract_cells(&["--self-test"]);
    assert!(ok, "{text}");
    assert_eq!(text.trim(), "contract_cells self-test: ok");
}
