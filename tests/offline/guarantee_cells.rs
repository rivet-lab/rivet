//! The `{ guarantee: <Id> }` ledger cell: an id of the `Guarantee` enum in `tests/scenarios`, valid only in the row a body grades: the `batch_crash_*` row of a boundary whose body declares it, or the row spelled by the id itself.

use std::collections::{BTreeMap, BTreeSet};

use rivet::config::SourceType;
use rivet::pipeline::{BatchRunner, UnitPhase};
use rivet_scenarios::Boundary;
use serde_yaml_ng::Value;

use super::chunking_matrix_guard::enum_variants_in;
use super::nonvacuity::{repo_root, require_enumerated, subject_text};

const BODIES: &str = "tests/scenarios/src/lib.rs";
const LEDGER: &str = "docs/resilience-matrix.yaml";
const ENUM: &str = "Guarantee";
const ROW_PREFIX: &str = "batch_crash_";

/// The camel-case id a ledger row id spells: `no_row_silently_skipped` is `NoRowSilentlySkipped`.
pub fn camel(row_id: &str) -> String {
    row_id
        .split('_')
        .filter(|w| !w.is_empty())
        .map(|w| {
            let mut c = w.chars();
            c.next()
                .map(|f| f.to_ascii_uppercase().to_string() + c.as_str())
                .unwrap_or_default()
        })
        .collect()
}

/// The ledger row a boundary stands behind: the `after_file_write` boundary is `batch_crash_after_file_write`.
pub fn row_of(b: Boundary) -> String {
    format!("{ROW_PREFIX}{}", b.hook())
}

/// Each `batch_crash_*` row with the guarantee ids the body of its boundary declares, read from the typed bodies.
pub fn declared_by_row() -> BTreeMap<String, BTreeSet<String>> {
    Boundary::ALL
        .iter()
        .map(|b| {
            (
                row_of(*b),
                b.guarantees().iter().map(|g| format!("{g:?}")).collect(),
            )
        })
        .collect()
}

/// The ids the enum declares.
pub fn declared(text: &str) -> BTreeSet<String> {
    enum_variants_in(text, ENUM)
        .unwrap_or_default()
        .into_iter()
        .collect()
}

/// The `holds:` list of each `batch_crash_*` ledger row.
pub fn ledger_rows(ledger: &Value) -> BTreeMap<String, BTreeSet<String>> {
    let mut out = BTreeMap::new();
    let rows = ledger
        .get("scenarios")
        .and_then(Value::as_sequence)
        .into_iter()
        .flatten();
    for row in rows {
        let Some(id) = row.get("id").and_then(Value::as_str) else {
            continue;
        };
        if !id.starts_with(ROW_PREFIX) {
            continue;
        }
        let holds = row
            .get("holds")
            .and_then(Value::as_sequence)
            .into_iter()
            .flatten()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect();
        out.insert(id.to_string(), holds);
    }
    out
}

/// The `(row id, guarantee id)` of every `{ guarantee: <Id> }` cell in a matrix document.
pub fn cites_in(doc: &Value) -> Vec<(String, String)> {
    fn walk(v: &Value, row: &str, out: &mut Vec<(String, String)>) {
        match v {
            Value::Mapping(m) => {
                let row = m.get("id").and_then(Value::as_str).unwrap_or(row);
                for (k, v) in m {
                    match (k.as_str(), v.as_str()) {
                        (Some("guarantee"), Some(id)) => {
                            out.push((row.to_string(), id.to_string()))
                        }
                        _ => walk(v, row, out),
                    }
                }
            }
            Value::Sequence(s) => s.iter().for_each(|v| walk(v, row, out)),
            _ => {}
        }
    }
    let mut out = Vec::new();
    walk(doc, "", &mut out);
    out
}

/// Why a `{ guarantee: id }` cell may not sit in row `row_id`, or `None` where it may.
pub fn placement_in(
    bodies: &str,
    by_row: &BTreeMap<String, BTreeSet<String>>,
    row_id: &str,
    id: &str,
) -> Option<String> {
    if !declared(bodies).contains(id) {
        return Some(format!(
            "`{id}` in row `{row_id}` is not a variant of `enum {ENUM}` in {BODIES}"
        ));
    }
    let spelled = camel(row_id) == id;
    let graded = by_row.get(row_id).is_some_and(|ids| ids.contains(id));
    (!(spelled || graded)).then(|| {
        format!(
            "`{id}` in row `{row_id}`: no body grades this row; a guarantee cell sits only in the `{ROW_PREFIX}*` row of a boundary whose body declares it, or in the row spelled `{}`",
            id_snake(id)
        )
    })
}

/// The snake-case spelling of an id: `NoRowSilentlySkipped` is `no_row_silently_skipped`.
fn id_snake(id: &str) -> String {
    let mut out = String::new();
    for (i, ch) in id.chars().enumerate() {
        if ch.is_ascii_uppercase() {
            if i > 0 {
                out.push('_');
            }
            out.push(ch.to_ascii_lowercase());
        } else {
            out.push(ch);
        }
    }
    out
}

/// What is wrong with the enum, the bodies' declarations, the ledger rows and the cells that cite an id.
pub fn problems(
    bodies: &str,
    by_row: &BTreeMap<String, BTreeSet<String>>,
    ledger: &Value,
    cited: &[(String, String)],
) -> Vec<String> {
    let known = declared(bodies);
    let rows = ledger_rows(ledger);
    let mut out = Vec::new();
    let held: BTreeSet<String> = by_row.values().flatten().cloned().collect();
    let cited_ids: BTreeSet<&String> = cited.iter().map(|(_, id)| id).collect();
    for id in &known {
        if !held.contains(id) {
            out.push(format!(
                "`{id}`: no body in {BODIES} declares it, so no cell holds it"
            ));
        }
        if !cited_ids.contains(id) {
            out.push(format!("`{id}`: no ledger cell cites it"));
        }
    }
    for id in held.iter().filter(|id| !known.contains(*id)) {
        out.push(format!(
            "`{id}`: not a variant of `enum {ENUM}` in {BODIES}"
        ));
    }
    out.extend(
        cited
            .iter()
            .filter_map(|(row, id)| placement_in(bodies, by_row, row, id)),
    );
    for (row, ids) in by_row {
        match rows.get(row) {
            None => out.push(format!("`{row}`: {LEDGER} has no such row")),
            Some(holds) if holds != ids => out.push(format!(
                "`{row}`: the row pins holds {holds:?}, the body declares {ids:?}"
            )),
            Some(_) => {}
        }
    }
    for row in rows.keys() {
        if !by_row.contains_key(row) {
            out.push(format!(
                "`{row}`: no body in {BODIES} stands behind this row"
            ));
        }
    }
    out.sort();
    out.dedup();
    out
}

/// The guarantee cells of every `docs/*-matrix.yaml`; a ledger that does not parse is an error.
fn cited_cells() -> Vec<(String, String)> {
    let docs = repo_root().join("docs");
    let mut out = Vec::new();
    let entries = std::fs::read_dir(&docs).unwrap_or_else(|e| panic!("read docs/: {e}"));
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if name.ends_with("-matrix.yaml") {
            let rel = format!("docs/{name}");
            let doc: Value = serde_yaml_ng::from_str(&subject_text(&rel))
                .unwrap_or_else(|e| panic!("{rel} does not parse: {e}"));
            out.extend(cites_in(&doc));
        }
    }
    out
}

/// Every declared guarantee is declared by a body and cited by a ledger cell; each body's row pins exactly what it declares.
#[test]
fn every_guarantee_is_held_by_a_cell_and_cited_by_a_ledger() {
    let bodies = subject_text(BODIES);
    require_enumerated(
        declared(&bodies).len(),
        4,
        &format!("`enum {ENUM}` variants in {BODIES}"),
        "Re-point this reader at the enum: a guarantee list that parses to nothing holds nothing.",
    );
    require_enumerated(
        declared_by_row().len(),
        4,
        &format!("`Boundary` bodies in {BODIES}"),
        "Re-point this reader at the bodies: a body list that is empty holds nothing.",
    );
    let ledger: Value = serde_yaml_ng::from_str(&subject_text(LEDGER))
        .unwrap_or_else(|e| panic!("{LEDGER} does not parse: {e}"));
    let bad = problems(&bodies, &declared_by_row(), &ledger, &cited_cells());
    assert_eq!(
        bad,
        Vec::<String>::new(),
        "guarantees no body declares, rows that pin another list than their body declares, or guarantee cells in a row no body grades:\n  {}",
        bad.join("\n  ")
    );
}

const BODIES_SAMPLE: &str = "
pub enum Guarantee {
    One,
    Two,
}
";

/// The rows the sample bodies stand behind.
fn rows_sample() -> BTreeMap<String, BTreeSet<String>> {
    BTreeMap::from([
        ("batch_crash_first".to_string(), ids(&["One", "Two"])),
        ("batch_crash_second_body".to_string(), ids(&["One"])),
    ])
}

const LEDGER_SAMPLE: &str = "
scenarios:
  - id: batch_crash_first
    holds: [One, Two]
    a: { guarantee: One }
    b: { guarantee: Two }
  - id: batch_crash_second_body
    holds: [One]
    a: { guarantee: One }
  - id: one
    a: { guarantee: One }
  - id: elsewhere
    a: { gap: \"no cell yet\" }
";

fn ids(items: &[&str]) -> BTreeSet<String> {
    items.iter().map(|s| s.to_string()).collect()
}

fn sample_problems(
    bodies: &str,
    by_row: &BTreeMap<String, BTreeSet<String>>,
    ledger: &str,
) -> Vec<String> {
    let ledger: Value = serde_yaml_ng::from_str(ledger).expect("sample ledger parses");
    problems(bodies, by_row, &ledger, &cites_in(&ledger))
}

/// The reader finds the declared ids, the typed rows, the ledger rows and the cells.
#[test]
fn the_reader_finds_declared_ids_rows_and_cells() {
    assert_eq!(declared(BODIES_SAMPLE), ids(&["One", "Two"]));
    assert_eq!(
        row_of(Boundary::FileWrite),
        "batch_crash_after_file_write".to_string()
    );
    assert_eq!(
        camel("no_row_silently_skipped"),
        "NoRowSilentlySkipped".to_string()
    );
    assert_eq!(id_snake("NoRowSilentlySkipped"), "no_row_silently_skipped");
    let ledger: Value = serde_yaml_ng::from_str(LEDGER_SAMPLE).expect("sample ledger parses");
    assert_eq!(
        cites_in(&ledger),
        vec![
            ("batch_crash_first".to_string(), "One".to_string()),
            ("batch_crash_first".to_string(), "Two".to_string()),
            ("batch_crash_second_body".to_string(), "One".to_string()),
            ("one".to_string(), "One".to_string()),
        ]
    );
    assert_eq!(
        sample_problems(BODIES_SAMPLE, &rows_sample(), LEDGER_SAMPLE),
        Vec::<String>::new()
    );
}

/// Dropping a declaration from one body only, one pin from one row only, a ledger pointer or a row is reported.
#[test]
fn a_guarantee_dropped_from_one_side_is_reported() {
    let mut one_sided = rows_sample();
    one_sided.insert("batch_crash_first".to_string(), ids(&["One"]));
    assert!(
        !sample_problems(BODIES_SAMPLE, &one_sided, LEDGER_SAMPLE).is_empty(),
        "a body that stops declaring what its row pins is reported"
    );
    let unpinned = LEDGER_SAMPLE.replace("holds: [One, Two]", "holds: [One]");
    assert!(
        !sample_problems(BODIES_SAMPLE, &rows_sample(), &unpinned).is_empty(),
        "a row that stops pinning what its body declares is reported"
    );
    let uncited = LEDGER_SAMPLE.replace("    b: { guarantee: Two }\n", "");
    assert!(
        !sample_problems(BODIES_SAMPLE, &rows_sample(), &uncited).is_empty(),
        "an id no ledger cell cites is reported"
    );
    let nowhere = LEDGER_SAMPLE.replace("{ guarantee: Two }", "{ guarantee: Three }");
    assert!(
        !sample_problems(BODIES_SAMPLE, &rows_sample(), &nowhere).is_empty(),
        "a pointer at no variant is reported"
    );
    let rowless = LEDGER_SAMPLE.replace("batch_crash_second_body", "other_row");
    assert!(
        !sample_problems(BODIES_SAMPLE, &rows_sample(), &rowless).is_empty(),
        "a body with no ledger row is reported"
    );
}

/// A guarantee cell sits only in a row a body grades; any other row, or a body that does not declare the id, is reported.
#[test]
fn a_guarantee_cell_in_a_row_no_body_grades_is_reported() {
    let stray = LEDGER_SAMPLE.replace("a: { gap: \"no cell yet\" }", "a: { guarantee: One }");
    let found = sample_problems(BODIES_SAMPLE, &rows_sample(), &stray);
    assert!(
        found.iter().any(|p| p.contains("in row `elsewhere`")),
        "a cell in a row no body grades is reported: {found:?}"
    );
    let foreign = LEDGER_SAMPLE.replace(
        "holds: [One]\n    a: { guarantee: One }",
        "holds: [One]\n    a: { guarantee: Two }",
    );
    let found = sample_problems(BODIES_SAMPLE, &rows_sample(), &foreign);
    assert!(
        found
            .iter()
            .any(|p| p.contains("in row `batch_crash_second_body`")),
        "a cell citing an id its row's body does not declare is reported: {found:?}"
    );
    assert_eq!(
        placement_in(BODIES_SAMPLE, &rows_sample(), "two", "Two"),
        None
    );
    assert!(placement_in(BODIES_SAMPLE, &rows_sample(), "two", "One").is_some());
}

/// The crash axis of the cells is the unit driver's: each `UnitPhase` hook has one scenario boundary and each boundary one `UnitPhase`, so a phase added to the driver without a body is reported here.
#[test]
fn every_unit_phase_has_one_boundary_body_and_the_reverse() {
    let phases: Vec<&str> = UnitPhase::ALL.iter().map(|p| p.hook()).collect();
    let boundaries: Vec<&str> = Boundary::ALL.iter().map(|b| b.hook()).collect();
    require_enumerated(
        phases.len(),
        4,
        "`UnitPhase::ALL` phases",
        "Re-point this reader at the driver's phase table: no phases means no crash cell.",
    );
    assert_eq!(
        phases, boundaries,
        "UnitPhase::ALL (src/pipeline/unit_driver.rs) and Boundary::ALL (tests/scenarios) name the same hooks in the same order: a phase needs a body, a body needs a phase"
    );
}

/// Each hook the ledger's `batch_crash_*` rows spell is a `UnitPhase` hook, and each phase has its row.
#[test]
fn the_ledger_has_one_batch_crash_row_per_unit_phase() {
    let ledger: Value = serde_yaml_ng::from_str(&subject_text(LEDGER))
        .unwrap_or_else(|e| panic!("{LEDGER} does not parse: {e}"));
    let rows: BTreeSet<String> = ledger_rows(&ledger).into_keys().collect();
    let want: BTreeSet<String> = UnitPhase::ALL
        .iter()
        .map(|p| format!("{ROW_PREFIX}{}", p.hook()))
        .collect();
    assert_eq!(
        rows, want,
        "one batch_crash_* ledger row per UnitPhase hook"
    );
}

/// Every `SourceType` variant of `src/config/source.rs`, parsed through the config's own spelling.
fn source_types() -> Vec<SourceType> {
    let mut labels: Vec<String> = super::chunking_matrix_guard::source_engine_variants()
        .into_iter()
        .collect();
    labels.sort();
    labels
        .iter()
        .map(|l| {
            serde_yaml_ng::from_str(l).unwrap_or_else(|e| panic!("`{l}` is no SourceType: {e}"))
        })
        .collect()
}

/// The runner x engine pairs where the ledger and the product's answer part: a phase graded where the product refuses the pair, or every phase `na:` where it accepts it.
fn cells_where_ledger_and_product_disagree(
    ledger: &Value,
    has_runner: impl Fn(SourceType, BatchRunner) -> bool,
) -> Vec<String> {
    let mut found = Vec::new();
    for &runner in BatchRunner::ALL {
        for kind in source_types() {
            let na_by_phase: Vec<(String, bool)> = UnitPhase::ALL
                .iter()
                .map(|phase| {
                    let id = format!("{ROW_PREFIX}{}", phase.hook());
                    let row = ledger["scenarios"]
                        .as_sequence()
                        .and_then(|rows| rows.iter().find(|r| r["id"].as_str() == Some(&id)));
                    let at = match (row, runner) {
                        (Some(r), BatchRunner::Single) => &r[kind.label()],
                        (Some(r), _) => &r["runners"][runner.label()][kind.label()],
                        (None, _) => &Value::Null,
                    };
                    (id, at["na"].as_str().is_some())
                })
                .collect();
            let pair = format!("{} x {}", runner.label(), kind.label());
            if has_runner(kind, runner) {
                if na_by_phase.iter().all(|(_, na)| *na) {
                    found.push(format!(
                        "{pair}: the product accepts it, the ledger marks every phase na"
                    ));
                }
            } else {
                for (id, _) in na_by_phase.iter().filter(|(_, na)| !*na) {
                    found.push(format!(
                        "{id} x {pair}: the product refuses it, the ledger grades it"
                    ));
                }
            }
        }
    }
    found
}

/// The ledger marks `na:` exactly the runner x engine pairs the product's config check refuses.
#[test]
fn the_ledger_na_cells_are_exactly_the_runners_the_product_refuses() {
    let ledger: Value = serde_yaml_ng::from_str(&subject_text(LEDGER))
        .unwrap_or_else(|e| panic!("{LEDGER} does not parse: {e}"));
    let apart =
        cells_where_ledger_and_product_disagree(&ledger, |kind, runner| runner.runs_on(kind));
    assert!(
        apart.is_empty(),
        "the ledger's na cells and the product's answer part: {apart:?}"
    );
    let refused = BatchRunner::ALL
        .iter()
        .map(|r| source_types().iter().filter(|k| !r.runs_on(**k)).count())
        .sum::<usize>();
    assert!(
        refused > 0,
        "the product refuses at least one runner x engine pair"
    );
}

/// A pair the product refuses but the ledger grades is reported, once per graded phase, and no other pair is.
#[test]
fn a_runner_the_product_refuses_but_the_ledger_grades_is_reported() {
    let ledger: Value = serde_yaml_ng::from_str(&subject_text(LEDGER))
        .unwrap_or_else(|e| panic!("{LEDGER} does not parse: {e}"));
    let flipped = cells_where_ledger_and_product_disagree(&ledger, |kind, runner| {
        runner.runs_on(kind)
            && !(kind == SourceType::Postgres && runner == BatchRunner::ChunkedParallel)
    });
    assert!(
        flipped.iter().any(|c| c
            == "batch_crash_after_file_write x chunked_parallel x postgres: the product refuses it, the ledger grades it"),
        "{flipped:?}"
    );
    assert!(
        flipped
            .iter()
            .all(|c| c.contains(" x chunked_parallel x postgres: ")),
        "only the flipped pair is reported: {flipped:?}"
    );
}

/// A pair the product accepts but the ledger marks `na:` in every phase is reported once.
#[test]
fn a_runner_the_product_accepts_but_the_ledger_marks_na_is_reported() {
    let ledger: Value = serde_yaml_ng::from_str(&subject_text(LEDGER))
        .unwrap_or_else(|e| panic!("{LEDGER} does not parse: {e}"));
    let flipped = cells_where_ledger_and_product_disagree(&ledger, |kind, runner| {
        runner.runs_on(kind)
            || (kind == SourceType::Mongo && runner == BatchRunner::ChunkedParallel)
    });
    assert!(
        flipped.iter().any(|c| c
            == "chunked_parallel x mongo: the product accepts it, the ledger marks every phase na"),
        "{flipped:?}"
    );
    assert_eq!(flipped.len(), 1, "{flipped:?}");
}
