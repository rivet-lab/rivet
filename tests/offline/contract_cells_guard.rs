//! The engine cells of a scenario matrix are the generator's output (ADR-0042 D8, ADR-0043 H9): `dev/pytools/contract_cells.py`.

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

#[test]
fn every_engine_cell_of_a_generated_matrix_is_the_generators_output() {
    let (ok, text) = contract_cells(&[]);
    assert!(ok, "{text}");
    let counts: serde_json::Value =
        serde_json::from_str(text.trim()).expect("the generator prints one JSON object");
    assert_eq!(counts["hand_cells"], 0, "{counts}");
    assert_eq!(
        counts["generated_cells"]
            .as_u64()
            .and_then(|n| usize::try_from(n).ok()),
        Some(body_row_test_cells()),
        "the generator emits other than one cell per `test:` of a `body:` row: {counts}"
    );
}

/// The `test:` cells of every row that names a `body:` in a `docs/*-matrix.yaml`, read with a plain YAML parse.
fn body_row_test_cells() -> usize {
    let docs = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("docs");
    let mut cells = 0;
    for entry in std::fs::read_dir(&docs).expect("docs/ is readable") {
        let path = entry.expect("a docs/ entry").path();
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        if !name.ends_with("-matrix.yaml") {
            continue;
        }
        let doc: serde_yaml_ng::Value =
            serde_yaml_ng::from_str(&std::fs::read_to_string(&path).expect("a matrix is readable"))
                .expect("a matrix is YAML");
        let rows = doc["scenarios"].as_sequence().cloned().unwrap_or_default();
        for row in rows.iter().filter(|row| row.get("body").is_some()) {
            let cells_of_row = row.as_mapping().expect("a row is a mapping").values();
            cells += cells_of_row
                .filter(|cell| cell.get("test").is_some())
                .count();
        }
    }
    cells
}
