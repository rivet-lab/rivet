//! Every scenario-sourced matrix in `docs/` and its wrapper cells are the generator's output over the registry of tests/scenarios (ADR-0042 D8 amendment of 2026-12-21).

use rivet::config::DestinationType;
use rivet_scenarios::attr::{Body, Decl, External, Matrix, Ran, Scenario, matrix_columns};
use std::collections::BTreeSet;
use std::io::Write as _;
use std::process::{Command, Stdio};
use std::sync::Mutex;

/// The variable that makes `the_scenario_matrices_are_the_generators_output` rewrite the files.
const WRITE_ENV: &str = "RIVET_SCENARIO_MATRIX_WRITE";

/// The registry the generator reads: every matrix with its columns and every row with the cells its body makes.
fn registry() -> serde_json::Value {
    let matrices: Vec<serde_json::Value> = Matrix::ALL
        .iter()
        .map(|matrix| {
            let (axis, columns) = matrix_columns(*matrix);
            let rows: Vec<serde_json::Value> = Scenario::ALL
                .iter()
                .filter(|s| s.decl().matrix == *matrix)
                .map(|s| {
                    let d = s.decl();
                    let cells: Vec<serde_json::Value> = d
                        .cells()
                        .iter()
                        .map(|c| {
                            let wrapper = c.wrapped.then(|| {
                                serde_json::json!({ "scenario": format!("{s:?}"), "column": c.column.map(|d| format!("{d:?}")) })
                            });
                            serde_json::json!({ "column": c.column.map(|d| d.label()), "test": c.test, "wrapper": wrapper })
                        })
                        .collect();
                    serde_json::json!({ "id": d.id, "what": d.what, "axis": d.body.axis().kind(), "cells": cells })
                })
                .collect();
            let labels: Vec<&str> = columns.iter().map(|d| d.label()).collect();
            serde_json::json!({ "slug": matrix.slug(), "header": matrix.header(), "axis": axis, "columns": labels, "rows": rows })
        })
        .collect();
    serde_json::json!({ "matrices": matrices })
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
    let (ok, text) = generator(args, &registry().to_string());
    assert!(ok, "{text}");
    let counts: serde_json::Value =
        serde_json::from_str(text.trim()).expect("the generator prints one JSON object");
    assert_eq!(counts["rows"], Scenario::ALL.len(), "{counts}");
    for matrix in Matrix::ALL {
        assert!(
            Scenario::ALL.iter().any(|s| s.decl().matrix == *matrix),
            "{}: a matrix with no scenario row",
            matrix.slug()
        );
    }
}

/// Whether `file` holds a `#[test]` fn named `test`.
fn holds_test(e: External) -> bool {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(e.file);
    let text = std::fs::read_to_string(&path).unwrap_or_default();
    text.match_indices(&format!("fn {}(", e.test))
        .any(|(at, _)| {
            text.as_bytes()[at.saturating_sub(200)..at]
                .windows(b"#[test]".len())
                .any(|w| w == b"#[test]")
        })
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
        let cells = d.cells();
        assert!(!cells.is_empty(), "{}: a row with no cell", d.id);
        for cell in &cells {
            assert!(
                tests.insert(cell.test.clone()),
                "{}: body `{}` already grades another row",
                d.id,
                cell.test
            );
        }
        if let Body::External(e) = d.body {
            assert!(
                holds_test(e),
                "{}: `{}` is no #[test] fn of {}",
                d.id,
                e.test,
                e.file
            );
        }
    }
}

static RAN: Mutex<Vec<Option<DestinationType>>> = Mutex::new(Vec::new());

/// A fixture body that records the column it ran for.
fn record_column(d: DestinationType) {
    RAN.lock()
        .expect("no test panics holding the lock")
        .push(Some(d));
}

/// A fixture body that runs once.
fn record_once() {
    RAN.lock()
        .expect("no test panics holding the lock")
        .push(None);
}

#[test]
fn a_destination_body_takes_its_column_and_has_one_cell_per_destination_type() {
    let row = |body| Decl {
        matrix: Matrix::Destination,
        id: "fixture",
        what: "a fixture",
        body,
    };
    let per_column = row(Body::Destination(record_column));
    let columns: Vec<_> = per_column.cells().iter().map(|c| c.column).collect();
    let all: Vec<_> = DestinationType::ALL.iter().copied().map(Some).collect();
    assert_eq!(columns, all, "one cell per DestinationType::ALL");
    for column in all {
        assert_eq!(per_column.body.run(column), Ran::Ran);
    }
    assert_eq!(per_column.body.run(None), Ran::NoSuchCell);
    let once = row(Body::Once(record_once));
    assert_eq!(once.cells().len(), 1);
    assert_eq!(once.body.run(None), Ran::Ran);
    assert_eq!(
        once.body.run(Some(DestinationType::S3)),
        Ran::NoSuchCell,
        "a row that runs once has no column"
    );
    let elsewhere = row(Body::External(External {
        file: "f.rs",
        test: "t",
    }));
    assert_eq!(elsewhere.body.run(None), Ran::NoSuchCell);
    let ran = RAN.lock().expect("no test panics holding the lock");
    assert_eq!(ran.len(), DestinationType::ALL.len() + 1, "{ran:?}");
}
