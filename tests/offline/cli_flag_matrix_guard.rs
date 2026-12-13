//! The flag rows of `docs/cli-flag-matrix.yaml` are derived from the clap command tree
//! (ADR-0040 D2): they equal the export-strategy flags of `rivet init`, `rivet plan` and
//! `rivet run`, read through `cli_reference`, minus the exemptions below.

use std::collections::BTreeSet;
use std::path::PathBuf;

use serde_yaml_ng::Value;

use super::cli_reference::subcommand_flags;

const MATRIX: &str = "docs/cli-flag-matrix.yaml";

/// The subcommands whose flags pick, plan or execute an export strategy.
const SUBCOMMANDS: &[&str] = &["init", "plan", "run"];

/// Flags of `SUBCOMMANDS` that do not choose an export strategy, each with its reason.
const EXEMPT: &[(&str, &str)] = &[
    (
        "--annotate-waves",
        "plan writes the wave schedule into the config; scheduling, not the per-export read strategy",
    ),
    (
        "--azure-account",
        "init destination scaffold; graded by docs/destination-matrix.yaml",
    ),
    (
        "--azure-container",
        "init destination scaffold; graded by docs/destination-matrix.yaml",
    ),
    (
        "--azure-endpoint",
        "init destination scaffold; graded by docs/destination-matrix.yaml",
    ),
    (
        "--bigquery-dataset",
        "init load-target scaffold; the read strategy is unchanged by it",
    ),
    (
        "--bigquery-project",
        "init load-target scaffold; the read strategy is unchanged by it",
    ),
    (
        "--clickhouse-database",
        "init load-target scaffold; the read strategy is unchanged by it",
    ),
    (
        "--clickhouse-url",
        "init load-target scaffold; the read strategy is unchanged by it",
    ),
    (
        "--clickhouse-user",
        "init load-target scaffold; the read strategy is unchanged by it",
    ),
    (
        "--config",
        "names the config file; carries no strategy of its own",
    ),
    (
        "--date",
        "plan freezes the `{date}` destination token; destination naming, not read strategy",
    ),
    (
        "--discover",
        "init output format (JSON discovery artefact) over the same strategy decision",
    ),
    (
        "--exclude",
        "init table selection; which tables, not how each is read",
    ),
    (
        "--export",
        "selects an export by name; carries no strategy of its own",
    ),
    (
        "--force",
        "run safety-gate override for an already-complete prefix; not a read strategy",
    ),
    (
        "--format",
        "plan output rendering; the plan's strategy is the same in either format",
    ),
    (
        "--gcs-bucket",
        "init destination scaffold; graded by docs/destination-matrix.yaml",
    ),
    (
        "--gcs-credentials-file",
        "init destination credentials; graded by docs/destination-matrix.yaml",
    ),
    (
        "--include",
        "init table selection; which tables, not how each is read",
    ),
    (
        "--json",
        "run summary rendering to stdout; graded by run_summary_contract",
    ),
    (
        "--output",
        "output path of init or plan; carries no strategy of its own",
    ),
    (
        "--parallel-export-processes",
        "concurrency across exports, not one export's read strategy",
    ),
    (
        "--parallel-exports",
        "concurrency across exports, not one export's read strategy",
    ),
    (
        "--param",
        "query parameter substitution; carries no strategy of its own",
    ),
    (
        "--reconcile",
        "post-run row-count audit; graded by docs/cross-config-matrix.yaml",
    ),
    (
        "--resume",
        "chunked crash/resume; graded per engine by docs/chunking-matrix.yaml",
    ),
    (
        "--s3-bucket",
        "init destination scaffold; graded by docs/destination-matrix.yaml",
    ),
    (
        "--s3-region",
        "init destination scaffold; graded by docs/destination-matrix.yaml",
    ),
    (
        "--schema",
        "init schema selection; which tables, not how each is read",
    ),
    (
        "--snowflake-account",
        "init load-target scaffold; the read strategy is unchanged by it",
    ),
    (
        "--snowflake-database",
        "init load-target scaffold; the read strategy is unchanged by it",
    ),
    (
        "--snowflake-private-key-path",
        "init load-target scaffold; the read strategy is unchanged by it",
    ),
    (
        "--snowflake-role",
        "init load-target scaffold; the read strategy is unchanged by it",
    ),
    (
        "--snowflake-schema",
        "init load-target scaffold; the read strategy is unchanged by it",
    ),
    (
        "--snowflake-storage-integration",
        "init load-target scaffold; the read strategy is unchanged by it",
    ),
    (
        "--snowflake-user",
        "init load-target scaffold; the read strategy is unchanged by it",
    ),
    (
        "--snowflake-warehouse",
        "init load-target scaffold; the read strategy is unchanged by it",
    ),
    ("--source", "source URL; graded by cli_flag_coverage_guard"),
    (
        "--source-env",
        "source URL from env; graded by cli_flag_coverage_guard",
    ),
    (
        "--source-file",
        "source URL from a file; graded by cli_flag_coverage_guard",
    ),
    (
        "--strict",
        "type-mapping refusal; graded by docs/type-fidelity-matrix.yaml",
    ),
    (
        "--summary-output",
        "run summary file; graded by run_summary_contract",
    ),
    (
        "--table",
        "init table selection; which table, not how it is read",
    ),
    (
        "--tls",
        "connection TLS posture; carries no strategy of its own",
    ),
    (
        "--tls-ca",
        "connection CA file; carries no strategy of its own",
    ),
    (
        "--validate",
        "post-write manifest check; graded by docs/cross-config-matrix.yaml",
    ),
];

/// The row kinds the matrix may declare.
const KINDS: &[&str] = &["flag", "behaviour"];

/// The rows of the matrix.
fn rows() -> Vec<Value> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(MATRIX);
    let text = std::fs::read_to_string(&path).expect("read cli-flag-matrix.yaml");
    let doc: Value = serde_yaml_ng::from_str(&text).expect("parse cli-flag-matrix.yaml");
    doc.get("scenarios")
        .and_then(Value::as_sequence)
        .expect("`scenarios:` sequence")
        .clone()
}

/// A row's `(id, kind)`.
fn id_and_kind(row: &Value) -> (String, String) {
    let field = |k: &str| row.get(k).and_then(Value::as_str).unwrap_or("").to_string();
    (field("id"), field("kind"))
}

/// Every flag the clap tree defines on `SUBCOMMANDS`.
fn derived_flags() -> BTreeSet<String> {
    SUBCOMMANDS
        .iter()
        .flat_map(|s| subcommand_flags(s))
        .collect()
}

#[test]
fn every_row_is_a_flag_or_a_behaviour() {
    for (id, kind) in rows().iter().map(id_and_kind) {
        assert!(
            KINDS.contains(&kind.as_str()),
            "{MATRIX} row `{id}` has kind `{kind}`; a row is one of {KINDS:?}"
        );
        assert_eq!(
            kind == "flag",
            id.starts_with("--"),
            "{MATRIX} row `{id}` is `{kind}`: a flag row is keyed by its `--flag`, a behaviour row is not"
        );
    }
}

#[test]
fn every_exemption_names_a_derived_flag_once() {
    let derived = derived_flags();
    let names: Vec<&str> = EXEMPT.iter().map(|(f, _)| *f).collect();
    let unique: BTreeSet<&str> = names.iter().copied().collect();
    assert_eq!(unique.len(), names.len(), "EXEMPT names a flag twice");
    let stale: Vec<&str> = names
        .into_iter()
        .filter(|f| !derived.contains(*f))
        .collect();
    assert_eq!(
        stale,
        Vec::<&str>::new(),
        "EXEMPT names {stale:?}, which no subcommand of {SUBCOMMANDS:?} defines; delete the stale exemption"
    );
}

#[test]
fn flag_rows_equal_the_derived_strategy_flags() {
    let exempt: BTreeSet<&str> = EXEMPT.iter().map(|(f, _)| *f).collect();
    let strategy: BTreeSet<String> = derived_flags()
        .into_iter()
        .filter(|f| !exempt.contains(f.as_str()))
        .collect();
    let declared: BTreeSet<String> = rows()
        .iter()
        .map(id_and_kind)
        .filter(|(_, kind)| kind == "flag")
        .map(|(id, _)| id)
        .collect();
    let missing: Vec<&String> = strategy.difference(&declared).collect();
    let unknown: Vec<&String> = declared.difference(&strategy).collect();
    assert_eq!(
        declared, strategy,
        "{MATRIX} flag rows disagree with the flags the clap tree defines on {SUBCOMMANDS:?}: \
         no row for {missing:?} (add a `kind: flag` row or an EXEMPT entry with its reason); \
         a row for {unknown:?}, which is no flag of those subcommands or is exempt"
    );
}
