//! A docs matrix states an engine capability once: the cell of a row that `needs:` capabilities is derived from the seam's answer, never hand-written; a supported engine's `na` may stay only for a reason other than the seam.

use rivet::capability_for_tests::{CapabilityCell, capability_cells};
use serde_yaml_ng::Value;
use std::collections::BTreeSet;
use std::path::PathBuf;

/// What grading the matrices found and how many cells it read.
#[derive(Default)]
struct Report {
    violations: Vec<String>,
    refused_cells: usize,
    supported_cells: usize,
}

fn strings(v: Option<&Value>) -> Vec<String> {
    v.and_then(Value::as_sequence)
        .into_iter()
        .flatten()
        .filter_map(|s| s.as_str().map(str::to_string))
        .collect()
}

fn na_text(row: &Value, column: &str) -> Option<String> {
    row.get(column)?.get("na")?.as_str().map(str::to_string)
}

/// Grades every `needs:` row against the seam's answer for each engine column, and every untagged `na` that names a seam refusal code.
fn grade(cells: &[CapabilityCell], matrices: &[(String, Value)]) -> Report {
    let codes: BTreeSet<&str> = cells
        .iter()
        .filter_map(|c| c.refusal.as_ref().map(|r| r.code))
        .collect();
    let mut report = Report::default();
    for (name, doc) in matrices {
        let engines = strings(doc.get("engines"));
        let rows = doc.get("scenarios").and_then(Value::as_sequence);
        for row in rows.into_iter().flatten() {
            let id = row.get("id").and_then(Value::as_str).unwrap_or("?");
            let needs = strings(row.get("needs"));
            if needs.is_empty() {
                let columns = row.as_mapping().into_iter().flat_map(|m| m.keys());
                for column in columns.filter_map(Value::as_str) {
                    let Some(text) = na_text(row, column) else {
                        continue;
                    };
                    for code in codes.iter().filter(|c| text.contains(**c)) {
                        report.violations.push(format!(
                            "{name} `{id}` `{column}`: the `na` names {code}, a seam refusal, and the row has no `needs:`"
                        ));
                    }
                }
                continue;
            }
            for engine in &engines {
                let mut refused: BTreeSet<&str> = BTreeSet::new();
                for need in &needs {
                    let found = cells
                        .iter()
                        .find(|c| c.engine == engine && &c.capability == need);
                    match found {
                        None => report.violations.push(format!(
                            "{name} `{id}`: `needs: {need}` on column `{engine}` is not a capability of an engine"
                        )),
                        Some(cell) => {
                            if let Some(r) = &cell.refusal {
                                refused.insert(r.code);
                            }
                        }
                    }
                }
                let na = na_text(row, engine);
                if refused.is_empty() {
                    report.supported_cells += 1;
                    for code in na
                        .iter()
                        .flat_map(|text| codes.iter().filter(|c| text.contains(**c)))
                    {
                        report.violations.push(format!(
                            "{name} `{id}` `{engine}`: the seam supports {needs:?} and the `na` names {code}"
                        ));
                    }
                    continue;
                }
                report.refused_cells += 1;
                match na {
                    None => report.violations.push(format!(
                        "{name} `{id}` `{engine}`: the seam refuses {needs:?} with {refused:?} and the cell is not `na`"
                    )),
                    Some(text) => {
                        for code in refused.iter().filter(|c| !text.contains(**c)) {
                            report.violations.push(format!(
                                "{name} `{id}` `{engine}`: the `na` does not name the seam's refusal {code}"
                            ));
                        }
                    }
                }
            }
        }
    }
    report
}

fn docs_matrices() -> Vec<(String, Value)> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("docs");
    let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)
        .expect("docs dir")
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with("-matrix.yaml"))
        })
        .collect();
    files.sort();
    files
        .into_iter()
        .map(|p| {
            let text = std::fs::read_to_string(&p).expect("read matrix");
            let doc: Value = serde_yaml_ng::from_str(&text).expect("parse matrix");
            (p.display().to_string(), doc)
        })
        .collect()
}

#[test]
fn the_matrix_cells_follow_the_capability_answers() {
    let report = grade(&capability_cells(), &docs_matrices());
    assert!(
        report.violations.is_empty(),
        "{}",
        report.violations.join("\n")
    );
    assert!(
        report.refused_cells > 0 && report.supported_cells > 0,
        "the guard graded {} refused and {} supported cells: a reader that reads no `needs:` row guards nothing",
        report.refused_cells,
        report.supported_cells
    );
}

fn synthetic(row: &str) -> Vec<(String, Value)> {
    let yaml = format!("engines: [postgres, mongo]\nscenarios:\n  - id: r\n{row}");
    vec![("m".into(), serde_yaml_ng::from_str(&yaml).expect("yaml"))]
}

fn violations(row: &str) -> Vec<String> {
    grade(&capability_cells(), &synthetic(row)).violations
}

#[test]
fn a_refused_cell_that_is_not_na_is_a_violation() {
    let v = violations(
        "    needs: [mode_chunked]\n    postgres: { test: t }\n    mongo: { test: t }\n",
    );
    assert_eq!(v.len(), 1, "{v:?}");
    assert!(v[0].contains("mongo") && v[0].contains("not `na`"), "{v:?}");
}

#[test]
fn a_refused_na_without_the_seams_code_is_a_violation() {
    let v = violations(
        "    needs: [mode_chunked]\n    postgres: { test: t }\n    mongo: { na: \"no chunking\" }\n",
    );
    assert_eq!(v.len(), 1, "{v:?}");
    assert!(
        v[0].contains("RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED"),
        "{v:?}"
    );
}

#[test]
fn a_supported_cell_whose_na_names_the_seam_is_a_violation() {
    let v = violations(
        "    needs: [mode_chunked]\n    postgres: { na: RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED }\n    mongo: { na: RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED }\n",
    );
    assert_eq!(v.len(), 1, "{v:?}");
    assert!(
        v[0].contains("postgres") && v[0].contains("supports"),
        "{v:?}"
    );
}

#[test]
fn a_supported_cell_that_is_na_for_another_reason_is_clean() {
    let v = violations(
        "    needs: [mode_chunked]\n    postgres: { na: \"the stand covers it elsewhere\" }\n    mongo: { na: RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED }\n",
    );
    assert_eq!(v, Vec::<String>::new());
}

#[test]
fn an_untagged_na_naming_a_seam_code_is_a_violation() {
    let v = violations(
        "    postgres: { test: t }\n    mongo: { na: \"refused (RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED)\" }\n",
    );
    assert_eq!(v.len(), 1, "{v:?}");
    assert!(v[0].contains("no `needs:`"), "{v:?}");
}

#[test]
fn an_unknown_capability_is_a_violation() {
    let v =
        violations("    needs: [mode_bogus]\n    postgres: { test: t }\n    mongo: { test: t }\n");
    assert!(v.iter().any(|m| m.contains("mode_bogus")), "{v:?}");
}

#[test]
fn a_row_that_agrees_with_the_seam_is_clean() {
    let v = violations(
        "    needs: [mode_chunked]\n    postgres: { test: t }\n    mongo: { na: RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED }\n",
    );
    assert_eq!(v, Vec::<String>::new());
}
