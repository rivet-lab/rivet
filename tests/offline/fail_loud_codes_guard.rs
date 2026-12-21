//! The fail-loud matrix's `code:` keys are read against `error::codes::ALL`: each names a registered code, and every code whose exit class is a refusal or a failure sits in a fail-loud row, a `refusal_<code>` row of docs/sabotage-matrix.yaml, or [`EXEMPT`].

use std::collections::{BTreeMap, BTreeSet};

use rivet_core::facade::error::{Code, ExitClass, classify_exit, coded, codes};
use serde::Deserialize;

use super::chunking_matrix_guard::sabotage_refusal_row_codes;

const MATRIX: &str = "docs/fail-loud-matrix.yaml";

/// In-scope codes neither a fail-loud row nor a sabotage `refusal_` row carries, each with a one-line reason.
const EXEMPT: &[(&str, &str)] = &[
    (
        "RIVET_LOAD_COUNT_MISMATCH",
        "a load verification failure on the warehouse axis, not a source-engine condition",
    ),
    (
        "RIVET_LOAD_MANIFEST_INCONSISTENT",
        "a manifest self-consistency failure on the load axis, not a source-engine condition",
    ),
    (
        "RIVET_LOAD_SOURCE_FILE_MISMATCH",
        "a load-time extract count failure on the load axis, not a source-engine condition",
    ),
    (
        "RIVET_LOAD_COPY_COUNT_MISMATCH",
        "a warehouse copy count failure on the load axis, not a source-engine condition",
    ),
    (
        "RIVET_LOAD_WAREHOUSE_ANSWER_UNREADABLE",
        "an unread warehouse answer, a bug report, not a degradation condition",
    ),
    (
        "RIVET_INTERNAL_LOAD_INVARIANT",
        "an invariant breach is a bug report, not a degradation condition",
    ),
    (
        "RIVET_VALIDATE_FAILED",
        "a post-export verification failure graded in docs/operator-contract-matrix.yaml",
    ),
    (
        "RIVET_INTERNAL_VALUE_CONVERTER",
        "an invariant breach is a bug report, not a degradation condition",
    ),
    (
        "RIVET_INTERNAL_SPILL",
        "an invariant breach or a damaged spill directory, not a source degradation condition",
    ),
    (
        "RIVET_INTERNAL_TYPE_BUILDER",
        "an invariant breach is a bug report, not a degradation condition",
    ),
    (
        "RIVET_DEST_PART_ROWS_MISMATCH",
        "a written-part self-check failure, a writer bug or damaged disk, not a source condition",
    ),
    (
        "RIVET_INTERNAL_RUN_INVARIANT",
        "an invariant breach is a bug report, not a degradation condition",
    ),
    (
        "RIVET_INTERNAL_SOURCE_INVARIANT",
        "an invariant breach is a bug report, not a degradation condition",
    ),
    (
        "RIVET_STATE_COPY_COUNT_MISMATCH",
        "a state-migration count failure, no export data is read",
    ),
    (
        "RIVET_INTERNAL_DEST_INVARIANT",
        "an invariant breach is a bug report, not a degradation condition",
    ),
    (
        "RIVET_INTERNAL_STATE_INVARIANT",
        "an invariant breach is a bug report, not a degradation condition",
    ),
];

#[derive(Deserialize)]
struct Matrix {
    scenarios: Vec<Row>,
}

#[derive(Deserialize)]
struct Row {
    id: String,
    #[serde(default)]
    code: Vec<String>,
}

/// The rows of the fail-loud matrix with their `code:` lists.
fn rows() -> Vec<(String, Vec<String>)> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(MATRIX);
    let text = std::fs::read_to_string(&path).unwrap();
    let matrix: Matrix = serde_yaml_ng::from_str(&text).unwrap();
    matrix
        .scenarios
        .into_iter()
        .map(|r| (r.id, r.code))
        .collect()
}

/// The exit class a stop carrying `code` takes, read through the product's own `classify_exit`.
fn class_of(code: Code) -> Option<ExitClass> {
    ExitClass::from_code(classify_exit(&coded(code, "fail-loud guard probe")))
}

/// Whether a stop of `class` is a refusal or a failure that a fail-loud row owes.
fn owes_a_row(class: ExitClass) -> bool {
    match class {
        ExitClass::Refusal
        | ExitClass::DataIntegrity
        | ExitClass::Internal
        | ExitClass::SchemaDrift => true,
        ExitClass::Generic | ExitClass::Retryable => false,
    }
}

/// Every violation of the row-to-code contract over `all`, `rows`, the sabotage-walked codes and `exempt`, one line each.
fn violations(
    all: &[Code],
    rows: &[(String, Vec<String>)],
    walked: &BTreeSet<String>,
    exempt: &[(&str, &str)],
) -> Vec<String> {
    let registered: BTreeMap<&str, Code> = all.iter().map(|c| (c.id, *c)).collect();
    let owed: BTreeSet<&str> = all
        .iter()
        .filter(|c| class_of(**c).is_some_and(owes_a_row))
        .map(|c| c.id)
        .collect();
    let mut out = Vec::new();
    let mut carried = BTreeSet::new();
    for (id, codes) in rows {
        for code in codes {
            if registered.contains_key(code.as_str()) {
                carried.insert(code.as_str());
            } else {
                out.push(format!(
                    "{MATRIX} row `{id}` names code `{code}`, which is not in error::codes::ALL"
                ));
            }
        }
    }
    for code in walked {
        if !registered.contains_key(code.as_str()) {
            out.push(format!(
                "a docs/sabotage-matrix.yaml `refusal_` row names `{code}`, which is not in error::codes::ALL"
            ));
        }
    }
    let mut seen = BTreeSet::new();
    for (code, why) in exempt {
        if !seen.insert(*code) {
            out.push(format!("EXEMPT lists `{code}` twice"));
        }
        if why.trim().is_empty() {
            out.push(format!("EXEMPT entry `{code}` has no reason"));
        }
        if !owed.contains(code) {
            out.push(format!(
                "EXEMPT entry `{code}` is not a registered refusal or failure code; delete it"
            ));
        }
        if carried.contains(code) {
            out.push(format!(
                "EXEMPT entry `{code}` is carried by a fail-loud row; delete the exemption"
            ));
        }
        if walked.contains(*code) {
            out.push(format!(
                "EXEMPT entry `{code}` is walked by its docs/sabotage-matrix.yaml `refusal_` row; delete the exemption"
            ));
        }
    }
    for code in owed {
        if !carried.contains(code) && !walked.contains(code) && !seen.contains(code) {
            out.push(format!(
                "`{code}` is a refusal or failure code that no {MATRIX} row names under `code:`, \
                 no docs/sabotage-matrix.yaml `refusal_` row walks and EXEMPT does not list: \
                 add the row (or the code to a row) or an exemption with its reason"
            ));
        }
    }
    out
}

#[test]
fn every_fail_loud_code_is_registered_and_every_refusal_code_has_a_row() {
    let rows = rows();
    let walked = sabotage_refusal_row_codes();
    assert!(
        walked.len() >= 20,
        "read only {} refusal_ rows",
        walked.len()
    );
    let v = violations(codes::ALL, &rows, &walked, EXEMPT);
    assert_eq!(
        v.join("\n"),
        "",
        "the fail-loud row-to-code contract is broken"
    );
}

#[test]
fn the_guard_names_an_uncarried_refusal_code_and_a_misspelled_row_or_refusal_code() {
    let fresh = Code {
        id: "RIVET_GUARD_PROBE_REFUSAL",
        kind: rivet_core::facade::error::ErrorKind::Refusal,
        action: "a probe",
    };
    let mut all = codes::ALL.to_vec();
    all.push(fresh);
    let mut rows = rows();
    let mut walked = sabotage_refusal_row_codes();
    let v = violations(&all, &rows, &walked, EXEMPT);
    assert!(
        v.iter()
            .any(|l| l.contains("`RIVET_GUARD_PROBE_REFUSAL` is a refusal")),
        "{v:?}"
    );
    rows.push((
        "probe".to_string(),
        vec!["RIVET_SOURCE_CDC_LOG_GAPP".to_string()],
    ));
    let v = violations(codes::ALL, &rows, &walked, EXEMPT);
    assert!(
        v.iter()
            .any(|l| l.contains("`RIVET_SOURCE_CDC_LOG_GAPP`, which is not")),
        "{v:?}"
    );
    rows.pop();
    let v = violations(codes::ALL, &rows, &BTreeSet::new(), EXEMPT);
    assert!(
        v.iter()
            .any(|l| l.contains("`RIVET_STATE_URL_TLS_REQUIRED` is a refusal")),
        "{v:?}"
    );
    walked.insert("RIVET_STATE_URL_TLS_UNREGISTERED".to_string());
    let v = violations(codes::ALL, &rows, &walked, EXEMPT);
    assert!(
        v.iter()
            .any(|l| l.contains("`RIVET_STATE_URL_TLS_UNREGISTERED`, which is not")),
        "{v:?}"
    );
}
