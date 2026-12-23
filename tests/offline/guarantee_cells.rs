//! The `{ guarantee: <Id> }` ledger cell: an id of the `Guarantee` enum in `tests/scenarios`, valid only in the row a body grades: the `batch_crash_<hook>` row of a `UnitPhase` whose body declares it, or the row spelled by the id itself.

use std::collections::{BTreeMap, BTreeSet};

use rivet::config::SourceType;
use rivet::config::capability::RunnerCapabilities as _;
use rivet::pipeline::BatchRunner;
use rivet_scenarios::leftover;
use rivet_scenarios::{UnitPhase, guarantees};
use serde_yaml_ng::Value;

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

/// The snake-case spelling of a guarantee id: `NoRowSilentlySkipped` is `no_row_silently_skipped`.
fn snake(ty: &str) -> String {
    let mut out = String::new();
    for (i, ch) in ty.chars().enumerate() {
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

/// The ledger row a phase stands behind: `UnitPhase::FileWrite` is `batch_crash_after_file_write`.
fn row_of(phase: UnitPhase) -> String {
    format!("{ROW_PREFIX}{}", phase.hook())
}

/// The variant idents of `enum {enum_name} {` in `text`, or `None` when it is not declared there.
fn enum_variants_in(text: &str, enum_name: &str) -> Option<BTreeSet<String>> {
    let needle = format!("enum {enum_name} {{");
    let body = &text[text.find(&needle)? + needle.len()..];
    let mut out = BTreeSet::new();
    let mut depth = 1usize;
    for line in body.lines() {
        let t = line.trim_start();
        let opens = t.matches('{').count();
        let closes = t.matches('}').count();
        if depth == 1 && !t.starts_with("//") && !t.starts_with('#') {
            let ident: String = t
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                .collect();
            if ident.chars().next().is_some_and(|c| c.is_ascii_uppercase()) {
                out.insert(ident);
            }
        }
        depth = depth + opens - closes.min(depth);
        if depth == 0 {
            break;
        }
    }
    Some(out)
}

/// The ids the enum declares.
pub fn declared(text: &str) -> BTreeSet<String> {
    enum_variants_in(text, ENUM).unwrap_or_default()
}

/// The ids each phase's body declares, keyed by the ledger row that pins them.
pub fn held_by_row() -> BTreeMap<String, BTreeSet<String>> {
    UnitPhase::ALL
        .iter()
        .map(|&phase| {
            let ids = guarantees(phase).iter().map(|g| format!("{g:?}")).collect();
            (row_of(phase), ids)
        })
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
            Value::Null
            | Value::Bool(_)
            | Value::Number(_)
            | Value::String(_)
            | Value::Tagged(_) => {}
        }
    }
    let mut out = Vec::new();
    walk(doc, "", &mut out);
    out
}

/// Why a `{ guarantee: id }` cell may not sit in row `row_id`, or `None` where it may.
pub fn placement_in(
    known: &BTreeSet<String>,
    held: &BTreeMap<String, BTreeSet<String>>,
    row_id: &str,
    id: &str,
) -> Option<String> {
    if !known.contains(id) {
        return Some(format!(
            "`{id}` in row `{row_id}` is not a variant of `enum {ENUM}` in {BODIES}"
        ));
    }
    let spelled = camel(row_id) == id;
    let graded = held.get(row_id).is_some_and(|ids| ids.contains(id));
    (!(spelled || graded)).then(|| {
        format!(
            "`{id}` in row `{row_id}`: no body grades this row; a guarantee cell sits only in the `{ROW_PREFIX}<hook>` row of a phase whose body declares it, or in the row spelled `{}`",
            snake(id)
        )
    })
}

/// What is wrong with the enum, the per-phase declarations, the ledger rows and the cells that cite an id.
pub fn problems(
    known: &BTreeSet<String>,
    held_by_row: &BTreeMap<String, BTreeSet<String>>,
    ledger: &Value,
    cited: &[(String, String)],
) -> Vec<String> {
    let rows = ledger_rows(ledger);
    let mut out = Vec::new();
    let held: BTreeSet<&String> = held_by_row.values().flatten().collect();
    let cited_ids: BTreeSet<&String> = cited.iter().map(|(_, id)| id).collect();
    for id in known {
        if !held.contains(id) {
            out.push(format!(
                "`{id}`: no phase body in {BODIES} declares it, so no cell holds it"
            ));
        }
        if !cited_ids.contains(id) {
            out.push(format!("`{id}`: no ledger cell cites it"));
        }
    }
    for id in held.iter().filter(|id| !known.contains(**id)) {
        out.push(format!(
            "`{id}`: not a variant of `enum {ENUM}` in {BODIES}"
        ));
    }
    out.extend(
        cited
            .iter()
            .filter_map(|(row, id)| placement_in(known, held_by_row, row, id)),
    );
    for (row, ids) in held_by_row {
        match rows.get(row) {
            None => out.push(format!(
                "`{row}`: {LEDGER} has no row for the phase whose hook is `{}`",
                row.trim_start_matches(ROW_PREFIX)
            )),
            Some(holds) if holds != ids => out.push(format!(
                "`{row}`: the row pins holds {holds:?}, the body declares {ids:?}"
            )),
            Some(_) => {}
        }
    }
    for row in rows.keys() {
        if !held_by_row.contains_key(row) {
            out.push(format!(
                "`{row}`: no `UnitPhase` has this hook, so no body stands behind this row"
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

/// Every declared guarantee is declared by a phase body and cited by a ledger cell; each phase's row pins exactly what its body declares.
#[test]
fn every_guarantee_is_held_by_a_cell_and_cited_by_a_ledger() {
    let bodies = subject_text(BODIES);
    let known = declared(&bodies);
    require_enumerated(
        known.len(),
        4,
        &format!("`enum {ENUM}` variants in {BODIES}"),
        "Re-point this reader at the enum: a guarantee list that parses to nothing holds nothing.",
    );
    require_enumerated(
        UnitPhase::ALL.len(),
        4,
        "`UnitPhase::ALL` phases",
        "The phase axis is the product's; an empty one grades no row.",
    );
    let ledger: Value = serde_yaml_ng::from_str(&subject_text(LEDGER))
        .unwrap_or_else(|e| panic!("{LEDGER} does not parse: {e}"));
    let bad = problems(&known, &held_by_row(), &ledger, &cited_cells());
    assert_eq!(
        bad,
        Vec::<String>::new(),
        "guarantees no body declares, rows that pin another list, phases with no row, or guarantee cells in a row no body grades:\n  {}",
        bad.join("\n  ")
    );
}

const ENUM_SAMPLE: &str = "
pub enum Guarantee {
    One,
    Two,
}
";
const LEDGER_SAMPLE: &str = "
scenarios:
  - id: batch_crash_first
    holds: [One, Two]
    a: { guarantee: One }
    b: { guarantee: Two }
  - id: batch_crash_second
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

fn held_sample() -> BTreeMap<String, BTreeSet<String>> {
    BTreeMap::from([
        ("batch_crash_first".to_string(), ids(&["One", "Two"])),
        ("batch_crash_second".to_string(), ids(&["One"])),
    ])
}

fn sample_problems(held: &BTreeMap<String, BTreeSet<String>>, ledger: &str) -> Vec<String> {
    let ledger: Value = serde_yaml_ng::from_str(ledger).expect("sample ledger parses");
    problems(&declared(ENUM_SAMPLE), held, &ledger, &cites_in(&ledger))
}

/// The reader finds the declared ids, the held ids per row, the ledger rows and the cells; the real phases hold what the enum declares.
#[test]
fn the_reader_finds_declared_ids_rows_and_cells() {
    assert_eq!(declared(ENUM_SAMPLE), ids(&["One", "Two"]));
    assert_eq!(
        camel("no_row_silently_skipped"),
        "NoRowSilentlySkipped".to_string()
    );
    assert_eq!(snake("NoRowSilentlySkipped"), "no_row_silently_skipped");
    assert_eq!(row_of(UnitPhase::FileWrite), "batch_crash_after_file_write");
    assert_eq!(held_by_row().len(), UnitPhase::ALL.len());
    let ledger: Value = serde_yaml_ng::from_str(LEDGER_SAMPLE).expect("sample ledger parses");
    assert_eq!(
        cites_in(&ledger),
        vec![
            ("batch_crash_first".to_string(), "One".to_string()),
            ("batch_crash_first".to_string(), "Two".to_string()),
            ("batch_crash_second".to_string(), "One".to_string()),
            ("one".to_string(), "One".to_string()),
        ]
    );
    assert_eq!(
        sample_problems(&held_sample(), LEDGER_SAMPLE),
        Vec::<String>::new()
    );
}

/// Dropping a declaration from one phase only, one pin from one row only, a ledger pointer or a row is reported.
#[test]
fn a_guarantee_dropped_from_one_side_is_reported() {
    let mut one_sided = held_sample();
    one_sided.insert("batch_crash_first".to_string(), ids(&["One"]));
    assert!(
        !sample_problems(&one_sided, LEDGER_SAMPLE).is_empty(),
        "a body that stops declaring what its row pins is reported"
    );
    let unpinned = LEDGER_SAMPLE.replace("holds: [One, Two]", "holds: [One]");
    assert!(
        !sample_problems(&held_sample(), &unpinned).is_empty(),
        "a row that stops pinning what its body declares is reported"
    );
    let uncited = LEDGER_SAMPLE.replace("    b: { guarantee: Two }\n", "");
    assert!(
        !sample_problems(&held_sample(), &uncited).is_empty(),
        "an id no ledger cell cites is reported"
    );
    let nowhere = LEDGER_SAMPLE.replace("{ guarantee: Two }", "{ guarantee: Three }");
    assert!(
        !sample_problems(&held_sample(), &nowhere).is_empty(),
        "a pointer at no variant is reported"
    );
    let rowless = LEDGER_SAMPLE.replace("batch_crash_second", "other_row");
    assert!(
        !sample_problems(&held_sample(), &rowless).is_empty(),
        "a phase with no ledger row is reported"
    );
    let mut extra_phase = held_sample();
    extra_phase.insert("batch_crash_third".to_string(), ids(&["One"]));
    let found = sample_problems(&extra_phase, LEDGER_SAMPLE);
    assert!(
        found.iter().any(|p| p.contains("batch_crash_third")),
        "a phase added to UnitPhase with no ledger row is reported: {found:?}"
    );
}

/// A guarantee cell sits only in a row a body grades; any other row, or a body that does not declare the id, is reported.
#[test]
fn a_guarantee_cell_in_a_row_no_body_grades_is_reported() {
    let stray = LEDGER_SAMPLE.replace("a: { gap: \"no cell yet\" }", "a: { guarantee: One }");
    let found = sample_problems(&held_sample(), &stray);
    assert!(
        found.iter().any(|p| p.contains("in row `elsewhere`")),
        "a cell in a row no body grades is reported: {found:?}"
    );
    let foreign = LEDGER_SAMPLE.replace(
        "holds: [One]\n    a: { guarantee: One }",
        "holds: [One]\n    a: { guarantee: Two }",
    );
    let found = sample_problems(&held_sample(), &foreign);
    assert!(
        found
            .iter()
            .any(|p| p.contains("in row `batch_crash_second`")),
        "a cell citing an id its row's body does not declare is reported: {found:?}"
    );
    let (known, held) = (declared(ENUM_SAMPLE), held_sample());
    assert_eq!(placement_in(&known, &held, "two", "Two"), None);
    assert!(placement_in(&known, &held, "two", "One").is_some());
}

/// Every `SourceType` variant of `crates/rivet-config/src/config/source.rs`, parsed through the config's own spelling.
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

/// The runners the crash matrix grades: every runner of the dispatch that has crash cells.
fn crash_runners() -> Vec<BatchRunner> {
    BatchRunner::ALL
        .iter()
        .copied()
        .filter(|r| r.has_crash_cells())
        .collect()
}

/// Whether the crash rows grade `runner` on `kind`: the keyset runner has crash cells only as the column runner of the engine whose default it is.
fn on_crash_axis(kind: SourceType, runner: BatchRunner) -> bool {
    runner != BatchRunner::KeysetSequential || runner == leftover::column_runner(kind)
}

/// The ledger key of a runner on an engine: the engine column for its column runner, else `<engine>_<runner label>` under `runners:`.
fn ledger_cell(row: &Value, kind: SourceType, runner: BatchRunner) -> &Value {
    if runner == leftover::column_runner(kind) {
        &row[kind.label()]
    } else {
        &row["runners"][format!("{}_{}", kind.label(), runner.label())]
    }
}

/// The runner x engine pairs where the ledger and the product's answer part: a cell where the product refuses the pair (the seam derives it, so it is absent), or every phase `na:` or absent where it accepts it.
fn cells_where_ledger_and_product_disagree(
    ledger: &Value,
    has_runner: impl Fn(SourceType, BatchRunner) -> bool,
) -> Vec<String> {
    let mut found = Vec::new();
    for runner in crash_runners() {
        for kind in source_types()
            .into_iter()
            .filter(|k| on_crash_axis(*k, runner))
        {
            let na_by_phase: Vec<(String, Option<bool>)> = UnitPhase::ALL
                .iter()
                .map(|phase| {
                    let id = row_of(*phase);
                    let row = ledger["scenarios"]
                        .as_sequence()
                        .and_then(|rows| rows.iter().find(|r| r["id"].as_str() == Some(&id)));
                    let at = row.map_or(&Value::Null, |r| ledger_cell(r, kind, runner));
                    (id, (!at.is_null()).then(|| at["na"].as_str().is_some()))
                })
                .collect();
            let pair = format!("{} x {}", runner.label(), kind.label());
            if has_runner(kind, runner) {
                if na_by_phase.iter().all(|(_, na)| *na != Some(false)) {
                    found.push(format!(
                        "{pair}: the product accepts it, the ledger marks every phase na or leaves it absent"
                    ));
                }
            } else {
                for (id, na) in &na_by_phase {
                    if na.is_some() {
                        found.push(format!(
                            "{id} x {pair}: the product refuses it, the ledger holds a cell the seam derives"
                        ));
                    }
                }
            }
        }
    }
    found
}

/// The ledger leaves absent exactly the runner x engine pairs the product's config check refuses.
#[test]
fn the_ledger_leaves_absent_exactly_the_runners_the_product_refuses() {
    let ledger: Value = serde_yaml_ng::from_str(&subject_text(LEDGER))
        .unwrap_or_else(|e| panic!("{LEDGER} does not parse: {e}"));
    let apart =
        cells_where_ledger_and_product_disagree(&ledger, |kind, runner| runner.runs_on(kind));
    assert!(
        apart.is_empty(),
        "the ledger's cells and the product's answer part: {apart:?}"
    );
    let refused = crash_runners()
        .iter()
        .map(|r| source_types().iter().filter(|k| !r.runs_on(**k)).count())
        .sum::<usize>();
    assert!(
        refused > 0,
        "the product refuses at least one runner x engine pair"
    );
}

/// A pair the product refuses but the ledger grades, and one it accepts but the ledger marks na in every phase, are both reported.
#[test]
fn a_ledger_and_product_that_part_are_reported() {
    let ledger: Value = serde_yaml_ng::from_str(&subject_text(LEDGER))
        .unwrap_or_else(|e| panic!("{LEDGER} does not parse: {e}"));
    let refuses_postgres_chunked = |kind: SourceType, runner: BatchRunner| {
        runner.runs_on(kind) && !(kind == SourceType::Postgres && runner != BatchRunner::Single)
    };
    let found = cells_where_ledger_and_product_disagree(&ledger, refuses_postgres_chunked);
    assert!(
        found.iter().any(|p| p.contains("the product refuses it")),
        "a graded pair the product refuses is reported: {found:?}"
    );
    let accepts_mongo_chunked = |kind: SourceType, runner: BatchRunner| {
        runner.runs_on(kind) || (kind == SourceType::Mongo && runner != BatchRunner::Single)
    };
    let found = cells_where_ledger_and_product_disagree(&ledger, accepts_mongo_chunked);
    assert!(
        found
            .iter()
            .any(|p| p.contains("marks every phase na or leaves it absent")),
        "a refused pair the product would accept is reported: {found:?}"
    );
}

/// The Mongo engine column grades the keyset runner its live crash row drives, and `mongo_single` the single runner.
#[test]
fn the_mongo_column_is_graded_as_the_keyset_runner_its_crash_row_drives() {
    let ledger: Value = serde_yaml_ng::from_str(&subject_text(LEDGER))
        .unwrap_or_else(|e| panic!("{LEDGER} does not parse: {e}"));
    let row = &ledger["scenarios"][0];
    assert!(
        crash_runners().contains(&BatchRunner::KeysetSequential),
        "the keyset runner is a crash runner: {:?}",
        crash_runners()
    );
    assert!(
        std::ptr::eq(
            ledger_cell(row, SourceType::Mongo, BatchRunner::KeysetSequential),
            &row["mongo"]
        ),
        "the mongo column grades the keyset runner"
    );
    assert!(
        std::ptr::eq(
            ledger_cell(row, SourceType::Mongo, BatchRunner::Single),
            &row["runners"]["mongo_single"]
        ),
        "mongo_single grades the single runner"
    );
}
