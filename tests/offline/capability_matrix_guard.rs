//! A docs matrix states an engine capability once: a row that `needs:` capabilities leaves every column the seam refuses absent, a runner cell is derived from its runner's capability, and an `na` never names a seam refusal by hand.

use rivet::capability_for_tests::{CapabilityCell, capability_cells, runner_cells};
use serde_yaml_ng::Value;
use std::collections::BTreeSet;
use std::path::PathBuf;

/// What grading the matrices found and how many cells it read.
#[derive(Default)]
struct Report {
    violations: Vec<String>,
    refused_cells: usize,
    supported_cells: usize,
    refused_runner_cells: usize,
}

/// The seam's answers the guard grades against: the engine cells and the runner cells keyed as a `runners:` map names them.
struct Seam {
    cells: Vec<CapabilityCell>,
    runners: Vec<(String, CapabilityCell)>,
}

impl Seam {
    /// The seam as the product answers it.
    fn product() -> Self {
        Seam {
            cells: capability_cells(),
            runners: runner_cells(),
        }
    }

    /// Every refusal code the seam raises.
    fn codes(&self) -> BTreeSet<&'static str> {
        self.cells
            .iter()
            .filter_map(|c| c.refusal.as_ref().map(|r| r.code))
            .collect()
    }
}

/// The strings of a YAML sequence.
fn strings(v: Option<&Value>) -> Vec<String> {
    v.and_then(Value::as_sequence)
        .into_iter()
        .flatten()
        .filter_map(|s| s.as_str().map(str::to_string))
        .collect()
}

/// The `na` text of a cell.
fn na_of(cell: &Value) -> Option<&str> {
    cell.get("na")?.as_str()
}

/// How many mappings anywhere in `v` carry a `needs` key.
fn needs_anywhere(v: &Value) -> usize {
    match v {
        Value::Mapping(m) => {
            usize::from(m.contains_key("needs")) + m.values().map(needs_anywhere).sum::<usize>()
        }
        Value::Sequence(s) => s.iter().map(needs_anywhere).sum(),
        Value::Tagged(t) => needs_anywhere(&t.value),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => 0,
    }
}

/// The rows of a matrix: every mapping item of every top-level list (`scenarios:`, `shapes:`, ...).
fn rows(doc: &Value) -> Vec<&Value> {
    doc.as_mapping()
        .into_iter()
        .flat_map(|m| m.values())
        .filter_map(Value::as_sequence)
        .flatten()
        .filter(|row| row.is_mapping())
        .collect()
}

/// `(column, na)` of every `na` cell of a row, its `runners:` cells included.
fn na_cells(row: &Value) -> Vec<(String, &str)> {
    let columns = row.as_mapping().into_iter().flatten();
    let runners = row
        .get("runners")
        .and_then(Value::as_mapping)
        .into_iter()
        .flatten();
    columns
        .chain(runners)
        .filter_map(|(k, cell)| Some((k.as_str()?.to_string(), na_of(cell)?)))
        .collect()
}

/// Grades every row of every matrix against the seam; a `needs:` row the reader cannot reach is a violation.
fn grade(seam: &Seam, matrices: &[(String, Value)]) -> Report {
    let codes = seam.codes();
    let mut report = Report::default();
    for (name, doc) in matrices {
        let engines = strings(doc.get("engines"));
        let rows = rows(doc);
        let reached = rows.iter().filter(|r| r.get("needs").is_some()).count();
        let anywhere = needs_anywhere(doc);
        if reached != anywhere {
            report.violations.push(format!(
                "{name}: {} `needs:` key(s) sit outside a row of a top-level list, where the guard cannot grade them",
                anywhere.saturating_sub(reached)
            ));
        }
        for row in rows {
            let id = row.get("id").and_then(Value::as_str).unwrap_or("?");
            let needs = strings(row.get("needs"));
            if row.get("needs").is_some() && needs.is_empty() {
                report.violations.push(format!(
                    "{name} `{id}`: `needs:` is not a list of capability ids"
                ));
            }
            if row.get("needs").is_some() && engines.is_empty() {
                report.violations.push(format!(
                    "{name} `{id}`: `needs:` on a matrix with no `engines:` columns"
                ));
            }
            for (column, text) in na_cells(row) {
                for code in codes.iter().filter(|c| text.contains(**c)) {
                    report.violations.push(format!(
                        "{name} `{id}` `{column}`: the `na` names {code}, a seam refusal; the cell is derived from `needs:` or the runner, so it is absent"
                    ));
                }
            }
            grade_runners(seam, name, id, row, &mut report);
            if !needs.is_empty() {
                grade_columns(seam, name, id, row, &engines, &needs, &mut report);
            }
        }
    }
    report
}

/// A refused engine column of a `needs:` row is absent, a supported one is present.
fn grade_columns(
    seam: &Seam,
    name: &str,
    id: &str,
    row: &Value,
    engines: &[String],
    needs: &[String],
    report: &mut Report,
) {
    for engine in engines {
        let mut refused: BTreeSet<&str> = BTreeSet::new();
        for need in needs {
            let found = seam
                .cells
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
        let present = row.get(engine.as_str()).is_some();
        match (refused.is_empty(), present) {
            (true, true) => report.supported_cells += 1,
            (true, false) => report.violations.push(format!(
                "{name} `{id}` `{engine}`: the seam supports {needs:?} and the column is absent"
            )),
            (false, false) => report.refused_cells += 1,
            (false, true) => report.violations.push(format!(
                "{name} `{id}` `{engine}`: the seam refuses {needs:?} with {refused:?}, so the cell is derived and the column is absent"
            )),
        }
    }
}

/// A `runners:` cell of a runner the seam refuses on its engine is absent.
fn grade_runners(seam: &Seam, name: &str, id: &str, row: &Value, report: &mut Report) {
    let Some(runners) = row.get("runners").and_then(Value::as_mapping) else {
        return;
    };
    for (key, cell) in &seam.runners {
        let Some(r) = &cell.refusal else {
            continue;
        };
        if runners.contains_key(key.as_str()) {
            report.violations.push(format!(
                "{name} `{id}` `{key}`: the seam refuses {} with {}, so the runner cell is derived and absent",
                cell.capability, r.code
            ));
        } else {
            report.refused_runner_cells += 1;
        }
    }
}

/// Every `docs/*-matrix.yaml`, parsed.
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
    let report = grade(&Seam::product(), &docs_matrices());
    assert!(
        report.violations.is_empty(),
        "{}",
        report.violations.join("\n")
    );
    assert!(
        report.refused_cells > 0 && report.supported_cells > 0 && report.refused_runner_cells > 0,
        "the guard graded {} refused, {} supported and {} refused runner cells: a reader that reads no `needs:` row guards nothing",
        report.refused_cells,
        report.supported_cells,
        report.refused_runner_cells
    );
}

/// A one-row matrix over postgres and mongo, its rows under `key`.
fn synthetic(key: &str, row: &str) -> Vec<(String, Value)> {
    let yaml = format!("engines: [postgres, mongo]\n{key}:\n  - id: r\n{row}");
    vec![("m".into(), serde_yaml_ng::from_str(&yaml).expect("yaml"))]
}

/// The violations of a one-row `scenarios:` matrix.
fn violations(row: &str) -> Vec<String> {
    grade(&Seam::product(), &synthetic("scenarios", row)).violations
}

#[test]
fn a_refused_column_that_holds_a_cell_is_a_violation() {
    let v = violations(
        "    needs: [mode_chunked]\n    postgres: { test: t }\n    mongo: { test: t }\n",
    );
    assert_eq!(v.len(), 1, "{v:?}");
    assert!(v[0].contains("mongo") && v[0].contains("absent"), "{v:?}");
}

#[test]
fn a_refused_column_with_a_hand_na_is_a_violation() {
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
fn a_supported_column_that_is_absent_is_a_violation() {
    let v = violations("    needs: [mode_chunked]\n");
    assert_eq!(v.len(), 1, "{v:?}");
    assert!(
        v[0].contains("postgres") && v[0].contains("supports"),
        "{v:?}"
    );
}

#[test]
fn a_supported_cell_whose_na_names_the_seam_is_a_violation() {
    let v = violations(
        "    needs: [mode_chunked]\n    postgres: { na: RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED }\n",
    );
    assert_eq!(v.len(), 1, "{v:?}");
    assert!(
        v[0].contains("postgres") && v[0].contains("RIVET_"),
        "{v:?}"
    );
}

#[test]
fn a_supported_cell_that_is_na_for_another_reason_is_clean() {
    let v = violations(
        "    needs: [mode_chunked]\n    postgres: { na: \"the stand covers it elsewhere\" }\n",
    );
    assert_eq!(v, Vec::<String>::new());
}

#[test]
fn an_untagged_na_naming_a_seam_code_is_a_violation() {
    let v = violations(
        "    postgres: { test: t }\n    mongo: { na: \"refused (RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED)\" }\n",
    );
    assert_eq!(v.len(), 1, "{v:?}");
    assert!(
        v[0].contains("names RIVET_CONFIG_SOURCE_MODE_UNSUPPORTED"),
        "{v:?}"
    );
}

#[test]
fn an_unknown_capability_is_a_violation() {
    let v =
        violations("    needs: [mode_bogus]\n    postgres: { test: t }\n    mongo: { test: t }\n");
    assert!(v.iter().any(|m| m.contains("mode_bogus")), "{v:?}");
}

#[test]
fn a_row_that_agrees_with_the_seam_is_clean() {
    let v = violations("    needs: [mode_chunked]\n    postgres: { test: t }\n");
    assert_eq!(v, Vec::<String>::new());
}

#[test]
fn a_needs_row_under_any_top_level_list_is_graded() {
    let report = grade(
        &Seam::product(),
        &synthetic(
            "shapes",
            "    needs: [cdc_publication]\n    postgres: { sound: s }\n    mongo: { sound: s }\n",
        ),
    );
    assert!(
        report.violations.iter().any(|m| m.contains("mongo")),
        "{:?}",
        report.violations
    );
}

#[test]
fn a_needs_key_the_reader_cannot_reach_is_a_violation() {
    let doc = "engines: [postgres, mongo]\nscenarios:\n  - id: r\n    postgres: { test: t, nested: { needs: [mode_chunked] } }\n    mongo: { test: t }\n";
    let matrices = vec![("m".to_string(), serde_yaml_ng::from_str(doc).expect("yaml"))];
    let v = grade(&Seam::product(), &matrices).violations;
    assert!(v.iter().any(|m| m.contains("cannot grade")), "{v:?}");
}

#[test]
fn a_refused_runner_cell_is_derived_and_absent() {
    let v = violations(
        "    postgres: { test: t }\n    mongo: { test: t }\n    runners:\n      postgres_chunked_sequential: { test: t }\n      mongo_chunked_sequential: { na: \"no chunked path\" }\n",
    );
    assert_eq!(v.len(), 1, "{v:?}");
    assert!(v[0].contains("mongo_chunked_sequential"), "{v:?}");
    let clean = violations(
        "    postgres: { test: t }\n    mongo: { test: t }\n    runners:\n      postgres_chunked_sequential: { test: t }\n",
    );
    assert_eq!(clean, Vec::<String>::new());
}
