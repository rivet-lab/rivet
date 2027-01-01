//! The `kind: flag` rows of `docs/cli-flag-matrix.yaml` equal the clap tree's strategy flags (ADR-0040 D2).

use std::collections::BTreeSet;
use std::path::PathBuf;

use serde_yaml_ng::Value;

use crate::cli_reference::{subcommand_flags, subcommands};

const MATRIX: &str = "docs/cli-flag-matrix.yaml";

/// Subcommands whose flags choose no export strategy, each with its reason.
const SUBCOMMAND_EXEMPT: &[(&str, &str)] = &[
    (
        "cdc",
        "change data capture; its flags are the rows of docs/cdc-cli-surface-matrix.yaml",
    ),
    ("check", "reports column types and schema; exports nothing"),
    (
        "doctor",
        "verifies source and destination auth; exports nothing",
    ),
    (
        "load",
        "loads written Parquet into a warehouse; reads no source",
    ),
    (
        "compact",
        "merges a warehouse change buffer into its base table; reads no source",
    ),
    (
        "completions",
        "prints a shell completion script; touches no database",
    ),
    (
        "repair",
        "re-exports the ranges reconcile flagged with the export's configured strategy; its flags pick the report and whether to execute",
    ),
    (
        "validate",
        "re-verifies a written destination; no extraction",
    ),
    (
        "reconcile",
        "re-counts partitions on the source against the export; no extraction",
    ),
    ("metrics", "shows the metrics history; touches no database"),
    ("journal", "inspects the run journal; touches no database"),
    (
        "schema",
        "emits machine-readable schemas; touches no database",
    ),
    (
        "schema config",
        "emits machine-readable schemas; touches no database",
    ),
    (
        "schema cli",
        "emits machine-readable schemas; touches no database",
    ),
    (
        "schema errors",
        "emits machine-readable schemas; touches no database",
    ),
    ("state", "reads or edits the state store; reads no source"),
    (
        "state show",
        "reads or edits the state store; reads no source",
    ),
    (
        "state reset",
        "reads or edits the state store; reads no source",
    ),
    (
        "state accept",
        "reads or edits the state store; reads no source",
    ),
    (
        "state files",
        "reads or edits the state store; reads no source",
    ),
    (
        "state reset-chunks",
        "reads or edits the state store; reads no source",
    ),
    (
        "state chunks",
        "reads or edits the state store; reads no source",
    ),
    (
        "state progression",
        "reads or edits the state store; reads no source",
    ),
    (
        "state runs",
        "reads or edits the state store; reads no source",
    ),
    (
        "state finish-run",
        "reads or edits the state store; reads no source",
    ),
    (
        "state move-target",
        "reads or edits the state store; reads no source",
    ),
    (
        "state copy",
        "reads or edits the state store; reads no source",
    ),
    (
        "state vacuum",
        "reads or edits the state store; reads no source",
    ),
    (
        "state loads",
        "reads or edits the state store; reads no source",
    ),
];

/// Flags of the graded subcommands that choose no export strategy; a grading claim names its cell.
const EXEMPT: &[(&str, &str)] = &[
    (
        "--annotate-waves",
        "plan writes the wave schedule into the config; scheduling, not the per-export read strategy",
    ),
    (
        "--azure-account",
        "init destination scaffold; cell `an_azure_scaffold_runs_as_written_into_azurite` at tests/live/live_init_extended.rs:525",
    ),
    (
        "--azure-container",
        "init destination scaffold; cell `an_azure_scaffold_runs_as_written_into_azurite` at tests/live/live_init_extended.rs:523",
    ),
    (
        "--azure-endpoint",
        "init destination scaffold; cell `an_azure_scaffold_runs_as_written_into_azurite` at tests/live/live_init_extended.rs:527",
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
        "init output format: a JSON discovery artefact instead of the YAML scaffold",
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
        "overrides a safety gate that refuses a run or an apply; not a read strategy",
    ),
    (
        "--format",
        "plan output rendering; the plan's strategy is the same in either format",
    ),
    (
        "--gcs-bucket",
        "init destination scaffold; cell `init_cloud_destination_flags_scaffold_and_exclude_each_other` at tests/live/live_init_extended.rs:271",
    ),
    (
        "--gcs-credentials-file",
        "init destination credentials, run only as refused without --gcs-bucket; cell `init_cloud_destination_flags_scaffold_and_exclude_each_other` at tests/live/live_init_extended.rs:291",
    ),
    (
        "--include",
        "init table selection; which tables, not how each is read",
    ),
    (
        "--json",
        "run or apply summary rendering to stdout; cell `run_json_flag_prints_aggregate_summary_to_stdout` at tests/live/live_cli_flags.rs:122",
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
        "--pool",
        "apply schedules exports into one bounded pool; concurrency across exports, not one export's read strategy",
    ),
    (
        "--reconcile",
        "post-run row-count audit; cells `reconcile_agrees_with_the_source_*` in tests/live/live_cross_config.rs",
    ),
    (
        "--resume",
        "chunked crash/resume; cell `range_crash_resume_checkpoint_postgres` in tests/live/live_chunked_recovery.rs",
    ),
    (
        "--s3-bucket",
        "init destination scaffold; cell `init_cloud_destination_flags_scaffold_and_exclude_each_other` at tests/live/live_init_extended.rs:249",
    ),
    (
        "--s3-region",
        "init destination scaffold; cell `init_cloud_destination_flags_scaffold_and_exclude_each_other` at tests/live/live_init_extended.rs:251",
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
    (
        "--source",
        "source URL; cell `init_discover_flag_emits_json_artifact` at tests/live/live_init_extended.rs:138",
    ),
    (
        "--source-env",
        "source URL from env; cell `init_source_env_reads_url_from_env_var` at tests/live/live_init_extended.rs:26",
    ),
    (
        "--source-file",
        "source URL from a file; cell `init_source_file_reads_url_from_file` at tests/live/live_init_extended.rs:68",
    ),
    (
        "--strict",
        "type-mapping refusal; cell `check_strict_and_run_strict_agree_on_an_undeclared_timestamp_9_and_refuse_a_declared_lossy_one` at tests/live/live_type_policy.rs:218",
    ),
    (
        "--summary-output",
        "run or apply summary file; cell `run_summary_output_writes_json_to_file` at tests/live/live_cli_flags.rs:171",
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
        "post-write manifest check; cell `full_export_with_validate_flag_matches_exported_row_count` at tests/live/live_parquet_roundtrip.rs:193",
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

/// The subcommands the reference documents, minus `SUBCOMMAND_EXEMPT`.
fn graded_subcommands() -> Vec<String> {
    let exempt: BTreeSet<&str> = SUBCOMMAND_EXEMPT.iter().map(|(s, _)| *s).collect();
    subcommands()
        .into_iter()
        .filter(|s| !exempt.contains(s.as_str()))
        .collect()
}

/// Every flag the clap tree defines on the graded subcommands.
fn derived_flags() -> BTreeSet<String> {
    graded_subcommands()
        .iter()
        .flat_map(|s| subcommand_flags(s))
        .collect()
}

/// The `(test fn, file, line)` a reason cites as `cell \`fn\` at path:line`.
fn cited_cell(reason: &str) -> Option<(&str, &str, usize)> {
    let (_, rest) = reason.split_once("cell `")?;
    let (test, rest) = rest.split_once("` at ")?;
    let (file, line) = rest.rsplit_once(':')?;
    Some((test, file, line.parse().expect("a cited line is a number")))
}

/// The names of a list, failing on a duplicate.
fn unique_names<'a>(list: &[(&'a str, &str)], what: &str) -> BTreeSet<&'a str> {
    let mut seen = BTreeSet::new();
    let dups: Vec<&str> = list
        .iter()
        .map(|(n, _)| *n)
        .filter(|n| !seen.insert(*n))
        .collect();
    assert_eq!(dups, Vec::<&str>::new(), "{what} names {dups:?} twice");
    seen
}

#[test]
fn every_row_is_a_flag_or_a_behaviour_with_a_unique_id() {
    let mut seen = BTreeSet::new();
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
        assert!(
            seen.insert(id.clone()),
            "{MATRIX} declares row `{id}` twice"
        );
    }
}

#[test]
fn every_subcommand_exemption_names_a_documented_subcommand_once() {
    let documented = subcommands();
    let names = unique_names(SUBCOMMAND_EXEMPT, "SUBCOMMAND_EXEMPT");
    let stale: Vec<&str> = names
        .into_iter()
        .filter(|s| !documented.iter().any(|d| d == s))
        .collect();
    assert_eq!(
        stale,
        Vec::<&str>::new(),
        "SUBCOMMAND_EXEMPT names {stale:?}, which the reference does not document; delete it"
    );
    assert!(
        graded_subcommands().iter().any(|s| s == "run"),
        "no graded subcommand left: {:?}",
        graded_subcommands()
    );
}

#[test]
fn every_exemption_names_a_derived_flag_once() {
    let derived = derived_flags();
    let stale: Vec<&str> = unique_names(EXEMPT, "EXEMPT")
        .into_iter()
        .filter(|f| !derived.contains(*f))
        .collect();
    assert_eq!(
        stale,
        Vec::<&str>::new(),
        "EXEMPT names {stale:?}, which no subcommand of {:?} defines; delete the stale exemption",
        graded_subcommands()
    );
}

#[test]
fn every_cited_cell_runs_its_flag() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    for (flag, reason) in EXEMPT {
        let Some((test, file, line)) = cited_cell(reason) else {
            assert!(
                !reason.contains("graded"),
                "EXEMPT `{flag}` claims a grading without citing its cell: {reason}"
            );
            continue;
        };
        let text = std::fs::read_to_string(root.join(file))
            .unwrap_or_else(|e| panic!("EXEMPT `{flag}` cites {file}, unreadable: {e}"));
        let lines: Vec<&str> = text.lines().collect();
        let at = lines.get(line.wrapping_sub(1)).copied().unwrap_or("");
        assert!(
            at.contains(flag),
            "EXEMPT `{flag}` cites {file}:{line}, which does not pass it: `{}`",
            at.trim()
        );
        let owner = lines[..line].iter().rev().find_map(|l| {
            let l = l.trim_start();
            let l = l.strip_prefix("pub ").unwrap_or(l);
            l.strip_prefix("fn ")
                .map(|r| r.split('(').next().unwrap_or(""))
        });
        assert_eq!(
            owner,
            Some(test),
            "EXEMPT `{flag}` cites `{test}`, but {file}:{line} sits in another fn"
        );
    }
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
        declared,
        strategy,
        "{MATRIX} flag rows disagree with the flags the clap tree defines on {:?}: \
         no row for {missing:?} (add a `kind: flag` row or an EXEMPT entry with its reason); \
         a row for {unknown:?}, which is no flag of those subcommands or is exempt",
        graded_subcommands()
    );
}
