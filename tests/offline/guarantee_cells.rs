//! The `{ guarantee: <Id> }` ledger cell: an id of the batch crash body's `Guarantee` enum, held by a `boundary_cells!` invocation.

use std::collections::{BTreeMap, BTreeSet};

use regex::Regex;
use serde_yaml_ng::Value;

use super::chunking_matrix_guard::enum_variants_in;
use super::nonvacuity::{repo_root, require_enumerated, subject_text};

const BODY: &str = "tests/live/resilience_batch_crash.rs";
const ENUM: &str = "Guarantee";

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

/// The ids the body declares.
pub fn declared(text: &str) -> BTreeSet<String> {
    enum_variants_in(text, ENUM)
        .unwrap_or_default()
        .into_iter()
        .collect()
}

/// Each declared id with the boundary scenarios whose `boundary_cells!` invocation lists it.
pub fn held_by(text: &str) -> BTreeMap<String, Vec<String>> {
    let invocation = Regex::new(r"boundary_cells!\(\s*(\w+),\s*\w+,\s*\[([^\]]*)\]\s*\)")
        .unwrap_or_else(|e| panic!("invocation pattern: {e}"));
    let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for cap in invocation.captures_iter(text) {
        for id in cap[2].split(',').map(str::trim).filter(|s| !s.is_empty()) {
            out.entry(id.to_string())
                .or_default()
                .push(cap[1].to_string());
        }
    }
    out
}

/// What is wrong with the declared ids, the invocations and the ids the ledgers cite.
pub fn problems(text: &str, cited: &BTreeSet<String>) -> Vec<String> {
    let known = declared(text);
    let held = held_by(text);
    let mut out = Vec::new();
    for id in &known {
        if !held.contains_key(id) {
            out.push(format!(
                "`{id}`: no `boundary_cells!` invocation in {BODY} lists it, so no cell holds it"
            ));
        }
        if !cited.contains(id) {
            out.push(format!("`{id}`: no ledger cell cites it"));
        }
    }
    for id in held.keys().chain(cited.iter()) {
        if !known.contains(id) {
            out.push(format!("`{id}`: not a variant of `enum {ENUM}` in {BODY}"));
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
    (!declared(&subject_text(BODY)).contains(id))
        .then(|| format!("`{id}` is not a variant of `enum {ENUM}` in {BODY}"))
}

/// Every declared guarantee is held by a boundary body and cited by a ledger cell; every cited id is declared.
#[test]
fn every_guarantee_is_held_by_a_cell_and_cited_by_a_ledger() {
    let text = subject_text(BODY);
    require_enumerated(
        declared(&text).len(),
        4,
        &format!("`enum {ENUM}` variants in {BODY}"),
        "Re-point this reader at the enum: a guarantee list that parses to nothing holds nothing.",
    );
    let bad = problems(&text, &cited_ids());
    assert_eq!(
        bad,
        Vec::<String>::new(),
        "guarantees no cell holds, or ledger pointers that name none:\n  {}",
        bad.join("\n  ")
    );
}

const SAMPLE: &str = "
pub enum Guarantee {
    One,
    Two,
}
boundary_cells!(
    first,
    body_one,
    [One, Two]
);
boundary_cells!(second, body_two, [One]);
";

fn ids(items: &[&str]) -> BTreeSet<String> {
    items.iter().map(|s| s.to_string()).collect()
}

/// The reader finds the declared ids and the invocations that list them.
#[test]
fn the_reader_finds_declared_ids_and_their_invocations() {
    assert_eq!(declared(SAMPLE), ids(&["One", "Two"]));
    let held = held_by(SAMPLE);
    assert_eq!(held["One"], vec!["first", "second"]);
    assert_eq!(held["Two"], vec!["first"]);
    assert_eq!(
        camel("no_row_silently_skipped"),
        "NoRowSilentlySkipped".to_string()
    );
}

/// Dropping a declaration from every invocation, or a ledger pointer, or adding an unknown pointer, is reported.
#[test]
fn a_guarantee_nobody_holds_or_cites_is_reported() {
    let cited = ids(&["One", "Two"]);
    assert_eq!(problems(SAMPLE, &cited), Vec::<String>::new());
    let unheld = SAMPLE.replace("[One, Two]", "[One]");
    assert_eq!(problems(&unheld, &cited).len(), 1, "Two is held by no cell");
    assert_eq!(
        problems(SAMPLE, &ids(&["One"])).len(),
        1,
        "Two is cited by no ledger cell"
    );
    assert_eq!(
        problems(SAMPLE, &ids(&["One", "Two", "Three"])).len(),
        1,
        "Three is no variant"
    );
    let no_invocations = SAMPLE.replace("boundary_cells!", "other_cells!");
    assert_eq!(
        problems(&no_invocations, &cited).len(),
        2,
        "an enum with no invocation holds nothing"
    );
}
