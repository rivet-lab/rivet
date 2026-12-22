//! Every scenario-sourced matrix in `docs/` and its wrapper cells are the generator's output over the registry of tests/scenarios (ADR-0042 D8 amendment of 2026-12-21).

use super::chunking_matrix_guard::{all_fn_names, test_fns_of};
use rivet::config::capability::{Capability, EngineCapabilities as _};
use rivet::config::capability_cells::cell;
use rivet::config::{DestinationType, SourceType};
use rivet::error::{Code, ErrorKind, codes};
use rivet_scenarios::attr::{
    Body, Column, Decl, External, ExternalPerSource, Matrix, Ran, Scenario, codes_without_a_row,
    matrix_columns,
};
use std::collections::{BTreeSet, HashSet};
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
                            let live = d.live().zip(c.column.map(Column::spelling)).map(|(live, (_, variant))| {
                                serde_json::json!({ "file": live.file, "body": live.body, "variant": variant })
                            });
                            serde_json::json!({ "column": c.column.map(Column::label), "test": c.test, "wrapper": wrapper, "live": live })
                        })
                        .collect();
                    let ids: Vec<&str> = d.codes.iter().map(|c| c.id).collect();
                    serde_json::json!({ "id": d.id, "what": d.what, "axis": d.body.axis().kind(), "codes": ids, "needs": need_ids(&d), "cells": cells })
                })
                .collect();
            let labels: Vec<&str> = columns.iter().map(|c| c.label()).collect();
            serde_json::json!({ "slug": matrix.slug(), "header": matrix.header(), "axis": axis, "columns": labels, "rows": rows })
        })
        .collect();
    serde_json::json!({ "matrices": matrices })
}

/// The `needs:` spelling of each capability a row needs, as the seam's cells spell it.
fn need_ids(d: &Decl) -> Vec<String> {
    d.needs
        .iter()
        .filter_map(|&need| {
            SourceType::ALL
                .iter()
                .map(|&s| cell(s, need).capability)
                .next()
        })
        .collect()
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
fn holds_test(file: &str, test: &str) -> bool {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(file);
    let mut names = HashSet::new();
    test_fns_of(
        &std::fs::read_to_string(&path).unwrap_or_default(),
        &mut names,
    );
    names.contains(test)
}

/// What is wrong with the tests a row names outside this crate: one that is no `#[test]` fn of exactly one of its files, or a fn named for a refused column.
fn external_violations(d: &Decl, fns: &HashSet<String>) -> Vec<String> {
    let misplaced = d.externals().into_iter().filter_map(|(files, test)| {
        let held = files.iter().filter(|file| holds_test(file, &test)).count();
        let listed = files.join(" or ");
        match held {
            1 => None,
            0 => Some(format!("{}: `{test}` is no #[test] fn of {listed}", d.id)),
            _ => Some(format!(
                "{}: `{test}` is a #[test] fn of more than one of {listed}",
                d.id
            )),
        }
    });
    let idle = d
        .externals()
        .into_iter()
        .filter(|(files, _)| files.len() > 1)
        .flat_map(|(files, _)| files)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|file| !d.externals().iter().any(|(_, test)| holds_test(file, test)))
        .map(|file| format!("{}: {file} holds none of the row's tests", d.id));
    let contradicting = d
        .refused_externals()
        .into_iter()
        .filter(|test| fns.contains(test))
        .map(|test| {
            format!(
                "{}: `fn {test}` exists for a column the capability seam refuses",
                d.id
            )
        });
    misplaced.chain(idle).chain(contradicting).collect()
}

#[test]
fn every_scenario_row_has_cells_and_no_body_grades_two_rows() {
    let fns = all_fn_names();
    let mut tests = BTreeSet::new();
    let mut ids = BTreeSet::new();
    let mut bodies = BTreeSet::new();
    for s in Scenario::ALL {
        let d = s.decl();
        if let Some(live) = d.live() {
            assert!(
                bodies.insert((live.file, live.body)),
                "{}: live body `{}` already grades another row",
                d.id,
                live.body
            );
        }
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
        assert_eq!(external_violations(&d, &fns).join("\n"), "");
    }
}

/// A row of per-engine external bodies with no column wrapper, over `needs`.
fn per_source_row(needs: &'static [Capability]) -> Decl {
    Decl {
        matrix: Matrix::PoolSplit,
        id: "fixture",
        what: "a fixture",
        codes: &[],
        needs,
        body: Body::ExternalPerSource(ExternalPerSource {
            files: &["tests/live/chunking_stand.rs"],
            stem: "fixture_stem",
        }),
    }
}

#[test]
fn a_per_engine_external_row_drops_exactly_the_columns_the_seam_refuses() {
    for (needs, row) in [
        (&[][..], per_source_row(&[])),
        (
            &[Capability::RangeSplit][..],
            per_source_row(&[Capability::RangeSplit]),
        ),
    ] {
        let supported: Vec<_> = SourceType::ALL
            .iter()
            .copied()
            .filter(|s| needs.iter().all(|&n| s.refusal(n).is_none()))
            .collect();
        let want: Vec<_> = supported
            .iter()
            .map(|&s| {
                (
                    Some(Column::Source(s)),
                    format!("fixture_stem_{}", s.label()),
                )
            })
            .collect();
        let got: Vec<_> = row
            .cells()
            .into_iter()
            .map(|c| (c.column, c.test))
            .collect();
        assert_eq!(got, want);
        assert_eq!(row.externals().len(), supported.len());
        assert_eq!(
            row.refused_externals().len(),
            SourceType::ALL.len() - supported.len()
        );
        assert_eq!(row.body.run(want[0].0), Ran::NoSuchCell);
    }
    assert!(
        SourceType::ALL
            .iter()
            .any(|s| s.refusal(Capability::RangeSplit).is_some()),
        "no engine refuses the range split: the dropped-column arm graded nothing"
    );
}

#[test]
fn a_test_name_held_by_two_of_a_rows_files_is_refused() {
    let mut row = per_source_row(&[Capability::RangeSplit]);
    row.body = Body::ExternalPerSource(ExternalPerSource {
        files: &[
            "tests/live/chunking_stand.rs",
            "tests/live/chunking_stand.rs",
        ],
        stem: "stand_chunk_count",
    });
    let found = external_violations(&row, &HashSet::new());
    assert_eq!(found.len(), row.externals().len(), "{found:?}");
    assert!(
        found.iter().all(|v| v.contains("more than one of")),
        "{found:?}"
    );
}

#[test]
fn a_listed_file_that_holds_none_of_the_rows_tests_is_refused() {
    let mut row = per_source_row(&[Capability::RangeSplit]);
    row.body = Body::ExternalPerSource(ExternalPerSource {
        files: &["tests/live/chunking_stand.rs", "tests/live/no_such.rs"],
        stem: "stand_chunk_count",
    });
    let found = external_violations(&row, &HashSet::new());
    assert_eq!(
        found,
        ["fixture: tests/live/no_such.rs holds none of the row's tests"]
    );
}

#[test]
fn the_external_check_names_a_missing_test_and_a_fn_for_a_refused_column() {
    let row = per_source_row(&[Capability::RangeSplit]);
    let refused = row.refused_externals();
    let planted: HashSet<String> = refused.iter().cloned().collect();
    let found = external_violations(&row, &planted);
    let (contradicting, missing): (Vec<_>, Vec<_>) =
        found.iter().partition(|v| v.contains("refuses"));
    assert_eq!(contradicting.len(), refused.len(), "{found:?}");
    assert_eq!(missing.len(), row.externals().len(), "{found:?}");
    let unfiltered = external_violations(&per_source_row(&[]), &HashSet::new());
    assert_eq!(unfiltered.len(), SourceType::ALL.len(), "{unfiltered:?}");
    assert!(
        unfiltered.iter().all(|v| v.contains("is no #[test] fn of")),
        "without `needs:` every column owes its test: {unfiltered:?}"
    );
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
        needs: &[],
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
        needs: &[],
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
