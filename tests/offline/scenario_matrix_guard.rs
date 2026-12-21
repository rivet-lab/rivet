//! Every scenario-sourced matrix in `docs/` and its wrapper cells are the generator's output over the registry of tests/scenarios (ADR-0042 D8 amendment of 2026-12-21).

use rivet::config::{DestinationType, SourceType};
use rivet::error::{Code, ErrorKind, codes};
use rivet_scenarios::attr::{
    Body, Column, Decl, External, Matrix, Ran, Scenario, codes_without_a_row, matrix_columns,
};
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
                                let spelling = c.column.map(Column::spelling);
                                serde_json::json!({
                                    "scenario": format!("{s:?}"),
                                    "variant": c.column.map(Column::kind),
                                    "enum": spelling.as_ref().map(|(e, _)| *e),
                                    "column": spelling.map(|(_, v)| v),
                                })
                            });
                            serde_json::json!({ "column": c.column.map(Column::label), "test": c.test, "wrapper": wrapper })
                        })
                        .collect();
                    let ids: Vec<&str> = d.codes.iter().map(|c| c.id).collect();
                    serde_json::json!({ "id": d.id, "what": d.what, "axis": d.body.axis().kind(), "codes": ids, "cells": cells })
                })
                .collect();
            let labels: Vec<&str> = columns.iter().map(|c| c.label()).collect();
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
        for e in d.externals() {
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

static RAN: Mutex<Vec<Option<Column>>> = Mutex::new(Vec::new());

static RAN_ENGINES: Mutex<Vec<Option<Column>>> = Mutex::new(Vec::new());

/// A fixture body that records the column it ran for.
fn record_column(d: DestinationType) {
    RAN.lock()
        .expect("no test panics holding the lock")
        .push(Some(Column::Destination(d)));
}

/// A fixture body that records the engine it ran for.
fn record_engine(s: SourceType) {
    RAN_ENGINES
        .lock()
        .expect("no test panics holding the lock")
        .push(Some(Column::Source(s)));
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
        codes: &[],
        body,
    };
    let per_column = row(Body::Destination(record_column));
    let columns: Vec<_> = per_column.cells().iter().map(|c| c.column).collect();
    let all: Vec<_> = DestinationType::ALL
        .iter()
        .copied()
        .map(|d| Some(Column::Destination(d)))
        .collect();
    assert_eq!(columns, all, "one cell per DestinationType::ALL");
    for column in all {
        assert_eq!(per_column.body.run(column), Ran::Ran);
    }
    assert_eq!(per_column.body.run(None), Ran::NoSuchCell);
    let once = row(Body::Once(record_once));
    assert_eq!(once.cells().len(), 1);
    assert_eq!(once.body.run(None), Ran::Ran);
    assert_eq!(
        once.body
            .run(Some(Column::Destination(DestinationType::S3))),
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

#[test]
fn a_source_body_takes_its_engine_and_has_one_cell_per_source_type() {
    let row = Decl {
        matrix: Matrix::FailLoud,
        id: "fixture",
        what: "a fixture",
        codes: &[],
        body: Body::Source(record_engine),
    };
    let columns: Vec<_> = row.cells().iter().map(|c| c.column).collect();
    let all: Vec<_> = SourceType::ALL
        .iter()
        .copied()
        .map(|s| Some(Column::Source(s)))
        .collect();
    assert_eq!(columns, all, "one cell per SourceType::ALL");
    for column in all {
        assert_eq!(row.body.run(column), Ran::Ran);
    }
    assert_eq!(
        row.body.run(Some(Column::Destination(DestinationType::S3))),
        Ran::NoSuchCell,
        "a source body has no destination column"
    );
    let ran = RAN_ENGINES.lock().expect("no test panics holding the lock");
    assert_eq!(ran.len(), SourceType::ALL.len(), "{ran:?}");
}

/// Every refusal, integrity and internal code of the registry owes the fail-loud matrix a row naming it.
#[test]
fn every_refusal_integrity_and_internal_code_has_a_fail_loud_row() {
    let rows: Vec<Decl> = Scenario::ALL.iter().map(|s| s.decl()).collect();
    let owed = codes::ALL
        .iter()
        .filter(|c| {
            matches!(
                c.kind,
                ErrorKind::Refusal | ErrorKind::Integrity | ErrorKind::Internal
            )
        })
        .count();
    assert!(owed >= 80, "read only {owed} owed codes");
    assert_eq!(
        codes_without_a_row(codes::ALL, &rows).join("\n"),
        "",
        "codes of kind refusal, integrity or internal that no fail-loud row names"
    );
}

#[test]
fn the_code_guard_names_a_refusal_with_no_row_and_a_code_whose_kind_changed() {
    let rows: Vec<Decl> = Scenario::ALL.iter().map(|s| s.decl()).collect();
    let probe = |kind| Code {
        id: "RIVET_GUARD_PROBE",
        kind,
        action: "a probe",
    };
    let named = |kind| {
        let mut all = codes::ALL.to_vec();
        all.push(probe(kind));
        codes_without_a_row(&all, &rows).contains(&"RIVET_GUARD_PROBE")
    };
    assert!(
        named(ErrorKind::Refusal),
        "a refusal code with no row is named"
    );
    assert!(
        named(ErrorKind::Integrity),
        "an integrity code with no row is named"
    );
    assert!(
        named(ErrorKind::Internal),
        "an internal code with no row is named"
    );
    assert!(!named(ErrorKind::Usage), "a usage code owes no row");
}
