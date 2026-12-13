//! The fail-loud matrix's `code:` keys are read against `error::codes::ALL`: each names a registered code, and every code whose exit class is a refusal or a failure sits in a fail-loud row or in [`EXEMPT`].

use std::collections::{BTreeMap, BTreeSet};

use rivet::error::{Code, ExitClass, classify_exit, coded, codes};
use serde::Deserialize;

const MATRIX: &str = "docs/fail-loud-matrix.yaml";

/// In-scope codes no fail-loud row carries, keyed by the code id, each with a one-line reason.
const EXEMPT: &[(&str, &str)] = &[
    (
        "RIVET_STATE_URL_TLS_REQUIRED",
        "a state-URL policy stop before any read, not a data degradation; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_STATE_URL_LEAVES_STATE_BEHIND",
        "a state-location stop before any read, not a data degradation; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_SOURCE_SESSION_TIME_ZONE_NOT_APPLIED",
        "a session-setup stop before any row is read; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_STATE_SCHEMA_NEWER",
        "a binary-versus-state-version stop, not a data degradation; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_STATE_KEYSET_SEQUENTIAL_ANCHOR_UNFINISHED",
        "a resume-state ownership stop on rivet's own progress; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_STATE_CURSOR_OWNER_MISMATCH",
        "a stored-cursor ownership stop on rivet's own progress; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_STATE_CURSOR_INCOMPARABLE",
        "a stored-cursor type stop on rivet's own progress; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_STATE_CURSOR_PAST_MANIFEST",
        "a stored-cursor versus manifest stop on rivet's own progress; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_STATE_CURSOR_STREAM_MISMATCH",
        "a stored-progress identity stop on rivet's own progress; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_STATE_CURSOR_DESTINATION_MISMATCH",
        "a stored-cursor destination stop on rivet's own progress; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_STATE_CURSOR_SOURCE_RESPELLED",
        "a stored-cursor source identity stop on rivet's own progress; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_STATE_INTERRUPTED_RUN_OWNER_MISMATCH",
        "an interrupted-run ownership stop on rivet's own progress; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_STATE_CDC_TABLE_REJOINED",
        "a CDC baseline-state stop on rivet's own progress; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_STATE_CHUNK_RUN_OWNER_UNKNOWN",
        "a chunk-run ownership stop on rivet's own progress; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_STATE_CHUNK_RUN_SUPERSEDED",
        "a chunk-run ownership stop on rivet's own progress; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_STATE_CHUNK_PLAN_CHANGED",
        "a chunk-plan identity stop on rivet's own progress; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_STATE_CHUNK_WINDOWS_BROKEN",
        "a damaged chunk-state stop on rivet's own progress; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_STATE_CHUNK_CHECKPOINT_GONE",
        "a lost chunk-run row stop on rivet's own progress; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_SOURCE_CURSOR_FINER_THAN_MICROSECOND",
        "a cursor-precision config stop before any read; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_SOURCE_CDC_FOREIGN_CHECKPOINT",
        "a CDC checkpoint ownership stop on rivet's own progress; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_SOURCE_CDC_CHECKPOINT_SHARED",
        "a CDC checkpoint sharing stop on rivet's own progress; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_SOURCE_CDC_CHECKPOINT_INVALID",
        "a damaged CDC checkpoint stop on rivet's own progress; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_SOURCE_CDC_UNDECODABLE",
        "a CDC log span no reader decodes; its cells live in docs/cdc-matrix.yaml; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_SOURCE_PROBE_UNREADABLE",
        "a planner-probe type stop before any row is read; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_DEST_RELATIVE_PATH_MOVED",
        "a destination-location stop before any write; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_DEST_ALREADY_COMPLETE",
        "a resume over a complete prefix, nothing to lose; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_LOAD_VALUE_OUT_OF_TARGET_RANGE",
        "a warehouse-target type stop graded in docs/type-capability-matrix.yaml; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_LOAD_COUNT_MISMATCH",
        "a load verification failure on the warehouse axis, not a source-engine condition",
    ),
    (
        "RIVET_LOAD_ADOPTION_COLUMN_MISMATCH",
        "a warehouse-table adoption stop on the load axis; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_LOAD_TARGET_NOT_RIVETS",
        "a warehouse ownership stop on the load axis; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_LOAD_KEY_COLUMN_LANDS_INEXACT",
        "a keyed-load target type stop on the load axis; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_LOAD_EMPTY_RUN_UNSUPPORTED",
        "an empty-run load stop on the load axis; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_LOAD_RUN_NOT_LOADABLE",
        "an incomplete-run load stop on the load axis; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_LOAD_STAGING_OBJECT_UNSAFE",
        "a foreign staging object stop on the load axis; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_LOAD_SOURCES_SHARED",
        "a shared prefix or target stop on the load axis; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_LOAD_COLUMN_RESPELLED",
        "a renamed-column load stop on the load axis; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_LOAD_COLUMN_UNIT_CHANGED",
        "a time-unit change load stop on the load axis; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_LOAD_TARGET_OBJECT_CONFLICT",
        "a warehouse object conflict stop on the load axis; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_LOAD_COMPACT_BASE_MISSING",
        "a compact-without-base stop on the load axis; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_LOAD_CHANGELOG_PARTITION_CHANGED",
        "a change-log partitioning stop on the load axis; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_LOAD_BUFFER_NOT_COMPACTED",
        "an uncompacted-buffer stop on the load axis; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_LOAD_REBASELINE_OVER_CHANGES",
        "a re-baseline over a change log stop graded in docs/load-mode-matrix.yaml; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_LOAD_CDC_POSITION_UNORDERABLE",
        "an old-part position stop on the load axis; walked by its refusal_ row in docs/sabotage-matrix.yaml",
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
        "RIVET_PLAN_ARTIFACT_STALE",
        "a stale plan-artifact stop before any read; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_PLAN_CHUNK_KEY_NULL",
        "a nullable chunk-key plan stop; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_PLAN_CURSOR_NULLABLE",
        "a nullable cursor plan stop; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_SOURCE_KEYSET_KEY_COARSE",
        "a keyset seek that cannot advance; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_STATE_CHUNK_RUN_UNFINISHED",
        "an unfinished chunk-run stop on rivet's own progress; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_DEST_COMMITTED_PART_GONE",
        "a committed part missing from the destination; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_DEST_CONTROL_ARTIFACT_INVALID",
        "a damaged destination manifest stop; walked by its refusal_ row in docs/sabotage-matrix.yaml",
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
        "RIVET_SOURCE_ID_TYPES_MIXED",
        "a keyed Mongo load over mixed _id types, pinned offline by mongo_keyed_id_types_refusal; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_DEST_PREFIX_FOREIGN_EXPORT",
        "a prefix owned by another export; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_INIT_CDC_NAME_TAKEN",
        "a scaffold-writing stop in rivet init, no data is read; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_INIT_CONFIG_EXISTS",
        "a scaffold-writing stop in rivet init, no data is read; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_INIT_NOTHING_EXPORTABLE",
        "a scaffold-writing stop in rivet init, no data is read; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_LOAD_SPLIT_GENERATIONS_MIXED",
        "a mixed split-generation stop on the load axis; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_LOAD_SPEC_MISSING",
        "a load with no recorded column types on the load axis; walked by its refusal_ row in docs/sabotage-matrix.yaml",
    ),
    (
        "RIVET_STATE_COPY_TARGET_NOT_EMPTY",
        "a state-migration stop, no export data is read; walked by its refusal_ row in docs/sabotage-matrix.yaml",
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

/// Every violation of the row-to-code contract over `all`, `rows` and `exempt`, one line each.
fn violations(
    all: &[Code],
    rows: &[(String, Vec<String>)],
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
    }
    for code in owed {
        if !carried.contains(code) && !seen.contains(code) {
            out.push(format!(
                "`{code}` is a refusal or failure code that no {MATRIX} row names under `code:` \
                 and EXEMPT does not list: add the row (or the code to a row) or an exemption with its reason"
            ));
        }
    }
    out
}

#[test]
fn every_fail_loud_code_is_registered_and_every_refusal_code_has_a_row() {
    let rows = rows();
    let v = violations(codes::ALL, &rows, EXEMPT);
    assert_eq!(
        v.join("\n"),
        "",
        "the fail-loud row-to-code contract is broken"
    );
}

#[test]
fn the_guard_names_a_refusal_code_with_no_row_and_a_misspelled_row_code() {
    let fresh = Code {
        id: "RIVET_GUARD_PROBE_REFUSAL",
        kind: rivet::error::ErrorKind::Refusal,
        action: "a probe",
    };
    let mut all = codes::ALL.to_vec();
    all.push(fresh);
    let mut rows = rows();
    let v = violations(&all, &rows, EXEMPT);
    assert!(
        v.iter()
            .any(|l| l.contains("`RIVET_GUARD_PROBE_REFUSAL` is a refusal")),
        "{v:?}"
    );
    rows.push((
        "probe".to_string(),
        vec!["RIVET_SOURCE_CDC_LOG_GAPP".to_string()],
    ));
    let v = violations(codes::ALL, &rows, EXEMPT);
    assert!(
        v.iter()
            .any(|l| l.contains("`RIVET_SOURCE_CDC_LOG_GAPP`, which is not")),
        "{v:?}"
    );
}
