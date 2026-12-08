//! The `{ guarantee: <Id> }` ledger cell: an id of the `Guarantee` enum in `tests/scenarios`, declared by the body that proves it and pinned by the ledger row of that body.

use std::collections::{BTreeMap, BTreeSet};

use regex::Regex;
use serde_yaml_ng::Value;

use super::chunking_matrix_guard::enum_variants_in;
use super::nonvacuity::{repo_root, require_enumerated, subject_text};

const BODIES: &str = "tests/scenarios/src/lib.rs";
const HOST: &str = "tests/live/resilience_batch_crash.rs";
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

/// The snake-case spelling of a body type: `AfterFileWrite` is `after_file_write`.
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

/// The ids the enum declares.
pub fn declared(text: &str) -> BTreeSet<String> {
    enum_variants_in(text, ENUM)
        .unwrap_or_default()
        .into_iter()
        .collect()
}

/// Each body type with the ids its own `GUARANTEES` const declares.
pub fn declared_by_body(text: &str) -> BTreeMap<String, BTreeSet<String>> {
    let body = Regex::new(
        r"impl Scenario for (\w+)\s*\{[^}]*?const GUARANTEES: &'static \[Guarantee\] = &\[([^\]]*)\];",
    )
    .unwrap_or_else(|e| panic!("body pattern: {e}"));
    let mut out = BTreeMap::new();
    for cap in body.captures_iter(text) {
        let ids = cap[2]
            .split(',')
            .map(|s| s.trim().trim_start_matches("Guarantee::").to_string())
            .filter(|s| !s.is_empty())
            .collect();
        out.insert(cap[1].to_string(), ids);
    }
    out
}

/// The `(scenario, body)` pairs the host's `boundary_cells!` invocations bind.
pub fn invocations(host: &str) -> Vec<(String, String)> {
    let inv = Regex::new(r"(?m)^boundary_cells!\(\s*(\w+),\s*(\w+)\s*\);")
        .unwrap_or_else(|e| panic!("invocation pattern: {e}"));
    inv.captures_iter(host)
        .map(|c| (c[1].to_string(), c[2].to_string()))
        .collect()
}

/// The `holds:` list of each `batch_crash_*` ledger row, with the ids its cells cite.
pub fn ledger_rows(ledger: &Value) -> BTreeMap<String, (BTreeSet<String>, BTreeSet<String>)> {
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
        let mut cells = BTreeSet::new();
        if let Some(map) = row.as_mapping() {
            for v in map.values() {
                if let Some(g) = v.get("guarantee").and_then(Value::as_str) {
                    cells.insert(g.to_string());
                }
            }
        }
        out.insert(id.to_string(), (holds, cells));
    }
    out
}

/// What is wrong with the enum, the bodies, the host's bindings, the ledger rows and the ids the ledgers cite.
pub fn problems(bodies: &str, host: &str, ledger: &Value, cited: &BTreeSet<String>) -> Vec<String> {
    let known = declared(bodies);
    let by_body = declared_by_body(bodies);
    let rows = ledger_rows(ledger);
    let mut out = Vec::new();
    let held: BTreeSet<String> = by_body.values().flatten().cloned().collect();
    for id in &known {
        if !held.contains(id) {
            out.push(format!(
                "`{id}`: no body in {BODIES} declares it, so no cell holds it"
            ));
        }
        if !cited.contains(id) {
            out.push(format!("`{id}`: no ledger cell cites it"));
        }
    }
    for id in held.iter().chain(cited.iter()) {
        if !known.contains(id) {
            out.push(format!(
                "`{id}`: not a variant of `enum {ENUM}` in {BODIES}"
            ));
        }
    }
    let bound = invocations(host);
    for (body, ids) in &by_body {
        let row = format!("{ROW_PREFIX}{}", snake(body));
        if !bound.iter().any(|(s, b)| b == body && *s == snake(body)) {
            out.push(format!(
                "`{body}`: {HOST} has no `boundary_cells!({}, {body});`",
                snake(body)
            ));
        }
        match rows.get(&row) {
            None => out.push(format!("`{body}`: {LEDGER} has no row `{row}`")),
            Some((holds, cells)) => {
                if holds != ids {
                    out.push(format!(
                        "`{row}`: the row pins holds {holds:?}, the body declares {ids:?}"
                    ));
                }
                for g in cells.difference(ids) {
                    out.push(format!(
                        "`{row}`: a cell cites `{g}`, which the body does not declare"
                    ));
                }
            }
        }
    }
    for (scenario, body) in &bound {
        if !by_body.contains_key(body) {
            out.push(format!(
                "`{scenario}`: bound to `{body}`, which implements no `Scenario` with guarantees"
            ));
        }
    }
    for row in rows.keys() {
        if !by_body
            .keys()
            .any(|b| format!("{ROW_PREFIX}{}", snake(b)) == *row)
        {
            out.push(format!(
                "`{row}`: no body in {BODIES} stands behind this row"
            ));
        }
    }
    out.sort();
    out.dedup();
    out
}

/// The ids every `docs/*-matrix.yaml` cell points at.
fn cited_ids() -> BTreeSet<String> {
    fn walk(v: &Value, out: &mut BTreeSet<String>) {
        match v {
            Value::Mapping(m) => {
                for (k, v) in m {
                    match (k.as_str(), v.as_str()) {
                        (Some("guarantee"), Some(id)) => {
                            out.insert(id.to_string());
                        }
                        _ => walk(v, out),
                    }
                }
            }
            Value::Sequence(s) => s.iter().for_each(|v| walk(v, out)),
            _ => {}
        }
    }
    let mut out = BTreeSet::new();
    let docs = repo_root().join("docs");
    for entry in std::fs::read_dir(&docs).into_iter().flatten().flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if name.ends_with("-matrix.yaml") {
            let text = subject_text(&format!("docs/{name}"));
            if let Ok(doc) = serde_yaml_ng::from_str::<Value>(&text) {
                walk(&doc, &mut out);
            }
        }
    }
    out
}

/// What is wrong with one pointer: the id must be a declared variant.
pub fn pointer_problem(id: &str) -> Option<String> {
    (!declared(&subject_text(BODIES)).contains(id))
        .then(|| format!("`{id}` is not a variant of `enum {ENUM}` in {BODIES}"))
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
        declared_by_body(&bodies).len(),
        4,
        &format!("`impl Scenario` bodies in {BODIES}"),
        "Re-point this reader at the bodies: a body list that parses to nothing holds nothing.",
    );
    let ledger: Value = serde_yaml_ng::from_str(&subject_text(LEDGER))
        .unwrap_or_else(|e| panic!("{LEDGER} does not parse: {e}"));
    let bad = problems(&bodies, &subject_text(HOST), &ledger, &cited_ids());
    assert_eq!(
        bad,
        Vec::<String>::new(),
        "guarantees no body declares, rows that pin another list, or ledger pointers that name none:\n  {}",
        bad.join("\n  ")
    );
}

const BODIES_SAMPLE: &str = "
pub enum Guarantee {
    One,
    Two,
}
impl Scenario for First {
    const BOUNDARY: Boundary = Boundary::SourceRead;
    const GUARANTEES: &'static [Guarantee] = &[Guarantee::One, Guarantee::Two];
}
impl Scenario for SecondBody {
    const GUARANTEES: &'static [Guarantee] = &[Guarantee::One];
}
";
const HOST_SAMPLE: &str =
    "boundary_cells!(first, First);\nboundary_cells!(second_body, SecondBody);\n";
const LEDGER_SAMPLE: &str = "
scenarios:
  - id: batch_crash_first
    holds: [One, Two]
    a: { guarantee: One }
  - id: batch_crash_second_body
    holds: [One]
    a: { guarantee: One }
";

fn ids(items: &[&str]) -> BTreeSet<String> {
    items.iter().map(|s| s.to_string()).collect()
}

fn sample_problems(bodies: &str, host: &str, ledger: &str, cited: &[&str]) -> Vec<String> {
    let ledger: Value = serde_yaml_ng::from_str(ledger).expect("sample ledger parses");
    problems(bodies, host, &ledger, &ids(cited))
}

/// The reader finds the declared ids, each body's list, the host's bindings and the ledger rows.
#[test]
fn the_reader_finds_declared_ids_bodies_bindings_and_rows() {
    assert_eq!(declared(BODIES_SAMPLE), ids(&["One", "Two"]));
    let by_body = declared_by_body(BODIES_SAMPLE);
    assert_eq!(by_body["First"], ids(&["One", "Two"]));
    assert_eq!(by_body["SecondBody"], ids(&["One"]));
    assert_eq!(
        invocations(HOST_SAMPLE),
        vec![
            ("first".to_string(), "First".to_string()),
            ("second_body".to_string(), "SecondBody".to_string())
        ]
    );
    assert_eq!(snake("AfterFileWrite"), "after_file_write");
    assert_eq!(
        camel("no_row_silently_skipped"),
        "NoRowSilentlySkipped".to_string()
    );
    assert_eq!(
        sample_problems(BODIES_SAMPLE, HOST_SAMPLE, LEDGER_SAMPLE, &["One", "Two"]),
        Vec::<String>::new()
    );
}

/// Dropping a declaration from one body only, one pin from one row only, a ledger pointer, a binding or a row is reported.
#[test]
fn a_guarantee_dropped_from_one_side_is_reported() {
    let cited = ["One", "Two"];
    let one_sided = BODIES_SAMPLE.replace("[Guarantee::One, Guarantee::Two]", "[Guarantee::One]");
    assert!(
        !sample_problems(&one_sided, HOST_SAMPLE, LEDGER_SAMPLE, &cited).is_empty(),
        "a body that stops declaring what its row pins is reported"
    );
    let unpinned = LEDGER_SAMPLE.replace("holds: [One, Two]", "holds: [One]");
    assert!(
        !sample_problems(BODIES_SAMPLE, HOST_SAMPLE, &unpinned, &cited).is_empty(),
        "a row that stops pinning what its body declares is reported"
    );
    assert!(
        !sample_problems(BODIES_SAMPLE, HOST_SAMPLE, LEDGER_SAMPLE, &["One"]).is_empty(),
        "an id no ledger cell cites is reported"
    );
    assert!(
        !sample_problems(
            BODIES_SAMPLE,
            HOST_SAMPLE,
            LEDGER_SAMPLE,
            &["One", "Two", "Three"]
        )
        .is_empty(),
        "a pointer at no variant is reported"
    );
    assert!(
        !sample_problems(BODIES_SAMPLE, "", LEDGER_SAMPLE, &cited).is_empty(),
        "a body the host binds to no cell is reported"
    );
    let rowless = LEDGER_SAMPLE.replace("batch_crash_second_body", "other_row");
    assert!(
        !sample_problems(BODIES_SAMPLE, HOST_SAMPLE, &rowless, &cited).is_empty(),
        "a body with no ledger row is reported"
    );
}
