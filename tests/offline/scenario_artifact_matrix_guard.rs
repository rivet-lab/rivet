//! The registry behind `docs/scenario-artifact-matrix.yaml` (tests/scenarios/src/artifact.rs) and its runner.
//! Which files the matrix makes, and on which engines a scenario runs, is `scenario_matrix_guard`'s; here: no
//! row that grades nothing.

use rivet_scenarios::artifact::{ArtifactScenario, SCENARIOS};
use std::collections::BTreeSet;

/// What is wrong with one row: nothing to expect, or a class expected twice.
fn row_problems(s: &ArtifactScenario) -> Vec<String> {
    let classes: BTreeSet<&str> = s.expect.iter().map(|(c, _)| c.id()).collect();
    [
        (s.expect.is_empty(), "expects nothing"),
        (classes.len() != s.expect.len(), "expects a class twice"),
    ]
    .into_iter()
    .filter(|(bad, _)| *bad)
    .map(|(_, why)| format!("{}: {why}", s.id))
    .collect()
}

#[test]
fn every_artifact_scenario_grades_something() {
    crate::nonvacuity::require_enumerated(
        SCENARIOS.len(),
        8,
        "scenarios in tests/scenarios/src/artifact.rs",
        "A lifecycle scenario is dropped only with the product path it drives.",
    );
    let ids: BTreeSet<&str> = SCENARIOS.iter().map(|s| s.id).collect();
    assert_eq!(
        ids.len(),
        SCENARIOS.len(),
        "a scenario id is declared twice"
    );
    let found: Vec<String> = SCENARIOS.iter().flat_map(row_problems).collect();
    assert_eq!(found.join("\n"), "");
}

#[test]
fn a_row_that_grades_nothing_or_a_class_twice_is_named() {
    let mut row = SCENARIOS[0];
    row.expect = &[];
    assert_eq!(row_problems(&row), [format!("{}: expects nothing", row.id)]);
    let twice = [SCENARIOS[0].expect[0]; 2];
    row.expect = Box::leak(Box::new(twice));
    assert_eq!(
        row_problems(&row),
        [format!("{}: expects a class twice", row.id)]
    );
}

/// Run `code` with python3 from the repository root; (exit code, stdout+stderr).
fn python(code: &str) -> (i32, String) {
    let out = std::process::Command::new("python3")
        .args(["-c", code])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("python3 is a prerequisite of every gate script in this repo");
    (
        out.status.code().unwrap_or(-1),
        format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        ),
    )
}

/// A grader that graded nothing exits 2, never 0 (#1098): an unknown scenario id, an `--engine` without
/// a value or naming no declared engine, and a `check-msg` contract with no assertion.
#[test]
fn a_grader_that_graded_nothing_exits_two() {
    for args in [
        "['no_such_scenario_id']",
        "['--engine']",
        "['--engine', 'no_such_engine']",
    ] {
        let (code, out) = python(&format!(
            "import sys; from dev.pytools import scenario_artifacts as s; \
             sys.exit(s.main_cli({args}))"
        ));
        assert_eq!(code, 2, "scenario_artifacts {args} must exit 2:\n{out}");
    }
    let (code, out) = python(
        "import sys, tempfile, pathlib; from dev.pytools import matrices; \
         d = pathlib.Path(tempfile.mkdtemp()); c = d / 'expected_msg.txt'; c.write_text('# no assertion\\n'); \
         sys.exit(matrices.check_contract(c, d))",
    );
    assert_eq!(
        code, 2,
        "check-msg over an empty contract must exit 2:\n{out}"
    );
}
