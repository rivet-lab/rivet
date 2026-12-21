//! Every scenario-sourced matrix in `docs/` is the generator's output over the scenario attribute registry of tests/scenarios (ADR-0042 D8 amendment of 2026-12-21): `dev/pytools/scenario_matrix.py`.

use rivet_scenarios::attr::{Matrix, Scenario, matrix_columns};
use std::collections::BTreeSet;
use std::io::Write as _;
use std::process::{Command, Stdio};

/// The variable that makes `the_scenario_matrices_are_the_generators_output` rewrite the matrices.
const WRITE_ENV: &str = "RIVET_SCENARIO_MATRIX_WRITE";

/// The registry the generator reads for `matrix`: its columns and every row with the cells its body declares.
fn registry(matrix: Matrix) -> serde_json::Value {
    let (axis, columns) = matrix_columns(matrix);
    let rows: Vec<serde_json::Value> = Scenario::ALL
        .iter()
        .map(|s| s.decl())
        .filter(|d| d.matrix == matrix)
        .map(|d| {
            let cells: Vec<serde_json::Value> = d
                .cells()
                .unwrap_or_else(|e| panic!("{}: {e:?}", d.id))
                .iter()
                .map(|c| serde_json::json!({ "column": c.column, "test": c.test }))
                .collect();
            serde_json::json!({ "id": d.id, "what": d.what, "axis": d.axis.kind(), "cells": cells })
        })
        .collect();
    serde_json::json!({ "matrix": matrix.slug(), "axis": axis, "columns": columns, "rows": rows })
}

/// Run the generator with `args` and `input` on stdin: its exit success and its stdout and stderr.
fn generator(args: &[&str], input: &str) -> (bool, String) {
    let mut child = Command::new("python3")
        .args(["-m", "dev.pytools.scenario_matrix"])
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
        .expect("write the registry");
    let out = child.wait_with_output().expect("the generator exits");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.success(), text)
}

#[test]
fn the_scenario_generator_grades_its_own_fixture() {
    let (ok, text) = generator(&["--self-test"], "");
    assert!(ok, "{text}");
    assert_eq!(text.trim(), "scenario_matrix self-test: ok");
}

#[test]
fn the_scenario_matrices_are_the_generators_output() {
    let write = std::env::var(WRITE_ENV).as_deref() == Ok("1");
    let args: &[&str] = if write { &["--write"] } else { &[] };
    for matrix in Matrix::ALL {
        let (ok, text) = generator(args, &registry(*matrix).to_string());
        assert!(ok, "{text}");
        let counts: serde_json::Value =
            serde_json::from_str(text.trim()).expect("the generator prints one JSON object");
        let rows = Scenario::ALL
            .iter()
            .filter(|s| s.decl().matrix == *matrix)
            .count();
        assert_eq!(counts["rows"], rows, "{counts}");
        assert!(rows > 0, "{}: a matrix with no scenario row", matrix.slug());
    }
}

#[test]
fn every_scenario_row_has_cells_and_no_body_grades_two_rows() {
    let mut tests = BTreeSet::new();
    let mut ids = BTreeSet::new();
    for s in Scenario::ALL {
        let d = s.decl();
        assert!(
            ids.insert((d.matrix, d.id)),
            "{}: a row id declared twice",
            d.id
        );
        let cells = d.cells().unwrap_or_else(|e| panic!("{}: {e:?}", d.id));
        assert!(!cells.is_empty(), "{}: a row with no cell", d.id);
        let own: BTreeSet<&str> = cells.iter().map(|c| c.test).collect();
        for test in own {
            assert!(
                tests.insert(test),
                "{}: body `{test}` already grades another row",
                d.id
            );
        }
    }
}
