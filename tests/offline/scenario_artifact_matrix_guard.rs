//! The registry behind `docs/scenario-artifact-matrix.yaml` (tests/scenarios/src/artifact.rs) and its runner.
//! Which files the matrix makes is `scenario_matrix_guard`'s; here: no row that grades nothing, no gap on an
//! engine the product refuses, and the engines the runner cannot drive are the ones it has no seeded source for.

use rivet::config::SourceType;
use rivet_scenarios::artifact::{ArtifactScenario, SCENARIOS, undriven};
use std::collections::BTreeSet;

/// What is wrong with one row: nothing to run or to expect, a class expected twice, or a gap with no reason, declared twice or on an engine the product refuses.
fn row_problems(s: &ArtifactScenario) -> Vec<String> {
    let mut found = Vec::new();
    let mut says = |bad: bool, why: String| {
        if bad {
            found.push(format!("{}: {why}", s.id));
        }
    };
    let classes: BTreeSet<&str> = s.expect.iter().map(|(c, _)| c.id()).collect();
    says(s.expect.is_empty(), "expects nothing".into());
    says(
        classes.len() != s.expect.len(),
        "expects a class twice".into(),
    );
    says(s.engines().is_empty(), "runs on no engine".into());
    for (i, (engine, why)) in s.open.iter().enumerate() {
        let engine = *engine;
        says(
            why.trim().is_empty(),
            format!("no reason for the {engine:?} gap"),
        );
        says(
            !s.admits(engine),
            format!("a gap on {engine:?}, which the product refuses"),
        );
        says(
            undriven(engine).is_some(),
            format!("a gap on {engine:?}, which no scenario runs on"),
        );
        says(
            s.open[..i].iter().any(|(e, _)| *e == engine),
            format!("two gaps on {engine:?}"),
        );
    }
    found
}

#[test]
fn every_artifact_scenario_grades_something_and_explains_its_gaps() {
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
fn a_row_that_grades_nothing_and_a_gap_on_a_refused_engine_are_named() {
    let row = SCENARIOS.iter().find(|s| !s.admits(SourceType::Mongo));
    let mut row = *row.expect("a scenario MongoDB refuses");
    row.expect = &[];
    row.open = &[(SourceType::Mongo, "")];
    let found = row_problems(&row);
    assert_eq!(found.len(), 3, "{found:?}");
    for part in ["expects nothing", "no reason", "the product refuses"] {
        assert!(found.iter().any(|f| f.contains(part)), "{part}: {found:?}");
    }
}

/// An engine is undriven exactly while the runner has no seeded source for it.
#[test]
fn the_undriven_engines_are_the_ones_the_runner_has_no_source_for() {
    let (code, out) = python(
        "from dev.pytools import scenario_artifacts as s; print('\\n'.join(sorted(s.GOLDEN)))",
    );
    assert_eq!(code, 0, "{out}");
    let driven: BTreeSet<&str> = out.lines().collect();
    let declared: BTreeSet<&str> = SourceType::ALL
        .iter()
        .filter(|e| undriven(**e).is_none())
        .map(|e| e.label())
        .collect();
    assert_eq!(driven, declared);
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
