//! The `load:` block of each warehouse.

use crate::config::capability::EngineCapabilities;
use crate::config::load::LoadTargetKind;
use crate::init::InitYamlDestination;
use crate::init::yaml_scaffold::decisions::ScaffoldDecisions;
use crate::init::yaml_scaffold::yaml_text::yaml_quote_if_needed;

/// The `layout:` lines of a warehouse that compacts.
fn base_buffer_lines(compactable: bool, d: &mut ScaffoldDecisions) -> Vec<String> {
    if compactable {
        d.compacts = true;
        vec![
            "  # base_buffer: `<table>` is a physical table and `<table>__changes` a".to_string(),
            "  # disposable buffer `rivet compact` merges into it. Drop this key to keep"
                .to_string(),
            "  # a changelog plus a dedup view instead (no compaction, full scan per read)."
                .to_string(),
            "  layout: base_buffer".to_string(),
        ]
    } else {
        vec![
            "  # No export here takes deltas, so there is nothing to compact: each load"
                .to_string(),
            "  # OVERWRITES the table. Re-run init with `--mode incremental` (a cursor".to_string(),
            "  # column is required) for the base + buffer cycle `rivet compact` merges."
                .to_string(),
        ]
    }
}

/// The `layout:` lines on Snowflake, where `base_buffer` is the default and is not written.
fn snowflake_layout_lines(compactable: bool, d: &mut ScaffoldDecisions) -> Vec<String> {
    if compactable && d.cdc_without_baseline {
        return vec![
            "  # A CDC stream here names no baseline, so a base would start empty:".to_string(),
            "  # keep the change log and its current-state view instead.".to_string(),
            "  layout: log_view".to_string(),
        ];
    }
    if compactable {
        d.compacts = true;
        return vec![
            "  # layout: base_buffer is the default here: `<table>` is a physical table and"
                .to_string(),
            "  # `<table>__changes` a disposable buffer `rivet compact` merges into it. Write"
                .to_string(),
            "  # `layout: log_view` to keep a changelog plus a dedup view instead.".to_string(),
        ];
    }
    base_buffer_lines(false, d)
}

/// The comment that stands in for a `load:` block the config loader would refuse.
pub(super) const NO_LOAD_BLOCK: &str = "# No `load:` block: ";

/// The `load:` block of a ClickHouse target.
fn clickhouse_load_lines(url: &str, database: &str, user: Option<&str>) -> Vec<String> {
    vec![
        String::new(),
        "# The warehouse half of the cycle: `rivet load` fills ClickHouse. A CDC table is".into(),
        "# a change log the engine collapses by key, read through the `<table>` view.".into(),
        "# Review every value below — they are guesses, not decisions.".into(),
        "load:".into(),
        "  target: clickhouse".into(),
        format!("  url: {}", yaml_quote_if_needed(url)),
        format!("  database: {}", yaml_quote_if_needed(database)),
        format!(
            "  user: {}",
            yaml_quote_if_needed(user.unwrap_or("default"))
        ),
        "  password_env: CLICKHOUSE_PASSWORD".into(),
        "  pk: auto  # the source primary key `rivet run` recorded".into(),
        "  cluster_by: auto".into(),
        "  cleanup_source: true".into(),
    ]
}

/// The `load:` block of a Snowflake target.
fn snowflake_load_lines(
    sf: &crate::init::InitSnowflakeTarget,
    compactable: bool,
    d: &mut ScaffoldDecisions,
) -> Vec<String> {
    let mut lines = vec![
        String::new(),
        "# The warehouse half of the cycle: `rivet load` COPYs into Snowflake from a GCS".into(),
        "# external stage, `rivet compact` merges.".into(),
        "# Review every value below — they are guesses, not decisions.".into(),
        "load:".into(),
        "  target: snowflake".into(),
        format!("  account: {}", yaml_quote_if_needed(&sf.account)),
        format!("  user: {}", yaml_quote_if_needed(&sf.user)),
        format!(
            "  private_key_path: {}  # unencrypted PKCS#8; its public key is registered on the user",
            yaml_quote_if_needed(&sf.private_key_path)
        ),
        match &sf.role {
            Some(role) => format!("  role: {}", yaml_quote_if_needed(role)),
            None => "  # role: MY_ROLE  # omitted: the user's default role".into(),
        },
        format!("  warehouse: {}", yaml_quote_if_needed(&sf.warehouse)),
        format!("  database: {}", yaml_quote_if_needed(&sf.database)),
        format!("  schema: {}", yaml_quote_if_needed(&sf.schema)),
        format!(
            "  storage_integration: {}  # pre-created; must grant Snowflake read on the bucket",
            yaml_quote_if_needed(&sf.storage_integration)
        ),
        "  pk: auto  # the source primary key `rivet run` recorded".into(),
        "  cluster_by: auto".into(),
    ];
    lines.extend(snowflake_layout_lines(compactable, d));
    lines.push("  cleanup_source: true".into());
    lines
}

/// `recipe` (a stream's baseline recipe) emits the `table:` shortcut whatever the engine's default form, and no `load:` block.
pub(super) fn load_block_lines(
    dest: &InitYamlDestination,
    compactable: bool,
    cdc_source: Option<crate::config::SourceType>,
    d: &mut ScaffoldDecisions,
) -> Vec<String> {
    let refused = |target| {
        cdc_source
            .and_then(|s| s.refusal(crate::config::capability::Capability::CdcLoad(target)))
            .map(|r| {
                vec![
                    String::new(),
                    format!("{NO_LOAD_BLOCK}{}.", r.why),
                    "# `rivet run` still captures every table to Parquet under its `destination:`."
                        .to_string(),
                ]
            })
    };
    if let (Some(url), Some(database)) = (
        dest.clickhouse_url
            .as_ref()
            .map(crate::secret::Secret::expose),
        dest.clickhouse_database.as_deref(),
    ) {
        if let Some(lines) = refused(LoadTargetKind::Clickhouse) {
            d.load_refused = true;
            return lines;
        }
        d.has_load = true;
        return clickhouse_load_lines(url, database, dest.clickhouse_user.as_deref());
    }
    if let Some(sf) = &dest.snowflake {
        if let Some(lines) = refused(LoadTargetKind::Snowflake) {
            d.load_refused = true;
            return lines;
        }
        d.has_load = true;
        return snowflake_load_lines(sf, compactable, d);
    }
    let (Some(project), Some(dataset)) = (
        dest.bigquery_project.as_deref(),
        dest.bigquery_dataset.as_deref(),
    ) else {
        return Vec::new();
    };
    if let Some(lines) = refused(LoadTargetKind::Bigquery) {
        d.load_refused = true;
        return lines;
    }
    d.has_load = true;
    let mut lines: Vec<String> = vec![
        String::new(),
        "# The warehouse half of the cycle: `rivet load` fills it, `rivet compact` merges.".into(),
        "# Review every value below — they are guesses from the catalog, not decisions.".into(),
        "load:".into(),
        "  target: bigquery".into(),
        format!("  project: {project}"),
        format!("  dataset: {dataset}"),
        "  pk: auto  # the source primary key `rivet run` recorded".into(),
        "  cluster_by: auto".into(),
    ];
    lines.extend(base_buffer_lines(compactable, d));
    lines.push("  cleanup_source: true".to_string());
    lines
}

#[cfg(test)]
mod tests {
    use crate::config::dial::DialPosture;
    use crate::init::yaml_scaffold::decisions::ScaffoldDecisions;
    use crate::init::yaml_scaffold::load_block::{NO_LOAD_BLOCK, load_block_lines};
    use crate::init::yaml_scaffold::scaffold_table;
    use crate::init::yaml_scaffold::test_support::{col, make_table, pk, scaffold};
    use crate::init::{InitYamlDestination, TableInfo};

    /// `--bigquery-project/--dataset` is what scaffolds the `load:` block, and a DELTA mode must get the base+buffer layout.
    #[test]
    fn only_a_delta_mode_scaffolds_the_base_and_buffer_load_layout() {
        let dest = InitYamlDestination {
            bigquery_project: Some("proj".into()),
            bigquery_dataset: Some("ds".into()),
            ..Default::default()
        };
        let cols = || vec![pk("id", "bigint"), col("updated_at", "timestamp")];

        for mode in ["incremental", "cdc"] {
            let cfg = scaffold(mode, &dest, cols());
            let load = cfg
                .load
                .as_ref()
                .unwrap_or_else(|| panic!("{mode}: --bigquery-* must scaffold a load: block"));
            assert!(
                load.layout.is_some(),
                "{mode} carries deltas, so the load must land base+buffer for compact to merge"
            );
        }

        let full = scaffold("full", &dest, cols());
        let load = full.load.as_ref().expect("full still gets a load: block");
        assert!(
            load.layout.is_none(),
            "a full load overwrites its table — a layout key here promises a compaction \
             cycle that never runs"
        );
    }

    /// The `load:` block appears only when a warehouse was NAMED, and it carries the values an operator is expected to review rather than a silent default.
    #[test]
    fn the_load_block_is_written_only_when_a_warehouse_is_named() {
        let bare = InitYamlDestination {
            gcs_bucket: Some("b".into()),
            gcs_credentials_file: None,
            s3_bucket: None,
            s3_region: None,
            bigquery_project: None,
            bigquery_dataset: None,
            clickhouse_url: None,
            clickhouse_database: None,
            clickhouse_user: None,
            snowflake: None,
            cdc_name_stem: None,
            azure: None,
        };
        assert!(
            load_block_lines(&bare, true, None, &mut ScaffoldDecisions::default()).is_empty(),
            "no warehouse named, no load block"
        );

        let named = InitYamlDestination {
            bigquery_project: Some("p".into()),
            bigquery_dataset: Some("d".into()),
            ..bare
        };
        let block =
            load_block_lines(&named, true, None, &mut ScaffoldDecisions::default()).join("\n");
        for want in [
            "load:",
            "  target: bigquery",
            "  project: p",
            "  dataset: d",
            "  pk: auto",
            "  layout: base_buffer",
        ] {
            assert!(block.contains(want), "missing `{want}` in:\n{block}");
        }
        assert!(
            block.contains("Review every value"),
            "the block says it is a guess: {block}"
        );

        let overwriting =
            load_block_lines(&named, false, None, &mut ScaffoldDecisions::default()).join("\n");
        assert!(
            !overwriting.contains("layout:"),
            "no delta, no layout key: {overwriting}"
        );
        assert!(
            overwriting.contains("--mode incremental"),
            "it names the way to the compaction cycle: {overwriting}"
        );
    }

    /// A ClickHouse scaffold names its endpoint, database and user, and promises no compaction.
    #[test]
    fn a_clickhouse_load_block_carries_its_connection_and_no_layout() {
        let dest = InitYamlDestination {
            gcs_bucket: Some("b".into()),
            clickhouse_url: Some("https://ch:8443".into()),
            clickhouse_database: Some("raw".into()),
            clickhouse_user: Some("loader".into()),
            ..Default::default()
        };
        let block =
            load_block_lines(&dest, true, None, &mut ScaffoldDecisions::default()).join("\n");
        for want in [
            "  target: clickhouse",
            "  url: https://ch:8443",
            "  database: raw",
            "  user: loader",
            "  password_env: CLICKHOUSE_PASSWORD",
            "  pk: auto",
        ] {
            assert!(block.contains(want), "missing `{want}` in:\n{block}");
        }
        assert!(
            !block.contains("layout:") && !block.contains("partition"),
            "{block}"
        );
    }

    /// A Snowflake scaffold carries the five values the loader requires, writes no `layout:` (a base and a buffer are the default for a mode that takes deltas), and the generated file parses into a Snowflake target with exactly those values.
    #[test]
    fn a_snowflake_load_block_carries_its_key_pair_login_and_parses_into_the_target() {
        let dest = InitYamlDestination {
            gcs_bucket: Some("my-bucket".into()),
            snowflake: Some(crate::init::InitSnowflakeTarget {
                account: "myorg-acct".into(),
                user: "RIVET".into(),
                private_key_path: "/keys/rivet.p8".into(),
                role: Some("LOADER".into()),
                warehouse: "COMPUTE_WH".into(),
                database: "ANALYTICS".into(),
                schema: "PUBLIC".into(),
                storage_integration: "MY_GCS_INT".into(),
            }),
            ..Default::default()
        };
        let info = TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            table: "orders".into(),
            ..make_table(vec![
                pk("id", "bigint"),
                col("created_at", "timestamp"),
                col("updated_at", "timestamp"),
            ])
        };
        for mode in ["full", "incremental", "cdc"] {
            let s = scaffold_table(
                &info,
                crate::init::source_type_of("postgresql://u:p@localhost/db").unwrap(),
                &crate::init::SourceProvenance::Inline,
                &dest,
                Some(mode),
                DialPosture::Undeclared,
            )
            .unwrap();
            let yaml = &s.text;
            let takes_deltas = mode != "full";
            assert!(
                s.decisions.has_load && s.decisions.compacts == takes_deltas,
                "{mode}:\n{yaml}"
            );
            assert!(yaml.contains("Review every value"), "{mode}:\n{yaml}");
            assert!(
                !yaml.contains("\n  layout:"),
                "{mode}: base_buffer is the default on Snowflake and is not written:\n{yaml}"
            );
            assert_eq!(
                yaml.contains("# layout: base_buffer is the default here"),
                takes_deltas,
                "{mode}: the default is explained exactly where deltas are taken:\n{yaml}"
            );
            let cfg = crate::config::Config::from_yaml(yaml)
                .unwrap_or_else(|e| panic!("{mode}: the scaffold must load: {e:#}\n{yaml}"));
            let load = cfg.load.as_ref().expect("a load: block");
            assert_eq!(
                load.target,
                crate::config::load::LoadTarget::Snowflake {
                    account: "myorg-acct".into(),
                    user: "RIVET".into(),
                    private_key_path: "/keys/rivet.p8".into(),
                    role: Some("LOADER".into()),
                    warehouse: "COMPUTE_WH".into(),
                    database: "ANALYTICS".into(),
                    schema: "PUBLIC".into(),
                    storage_integration: "MY_GCS_INT".into(),
                },
                "{mode}:\n{yaml}"
            );
            assert!(load.cleanup_source, "{mode}");
            assert!(load.target.compacts(), "{mode}");
            let export = cfg
                .exports
                .iter()
                .find(|e| e.mode == crate::config::ExportMode::Cdc)
                .unwrap_or(&cfg.exports[0]);
            assert_eq!(
                crate::plan::load_settings::resolved_layout(&cfg, export, None)
                    == crate::plan::load_settings::CdcLayout::BaseAndBuffer,
                takes_deltas,
                "{mode}:\n{yaml}"
            );
            assert_eq!(
                export.destination.destination_type,
                crate::config::DestinationType::Gcs,
                "{mode}"
            );
            assert!(load.target.reads_from(export.destination.destination_type));
            if mode == "cdc" {
                continue;
            }
            let spec = crate::plan::load_settings::resolved_partition(&cfg, export, None)
                .unwrap_or_else(|| panic!("{mode}: a partition guess:\n{yaml}"));
            assert!(
                matches!(
                    spec.form,
                    crate::config::load::PartitionForm::Column { ref column, granularity }
                        if column == "created_at"
                            && granularity == crate::config::load::Granularity::Day
                ),
                "{mode}: {spec:?}"
            );
        }
    }

    /// A CDC stream with no baseline (a table named `snapshot`) cannot start a base on Snowflake, so the scaffold writes `layout.
    #[test]
    fn a_snowflake_cdc_scaffold_without_a_baseline_writes_log_view_and_loads() {
        let dest = InitYamlDestination {
            gcs_bucket: Some("my-bucket".into()),
            snowflake: Some(crate::init::InitSnowflakeTarget {
                account: "myorg-acct".into(),
                user: "RIVET".into(),
                private_key_path: "/keys/rivet.p8".into(),
                role: None,
                warehouse: "WH".into(),
                database: "DB".into(),
                schema: "PUBLIC".into(),
                storage_integration: "INT".into(),
            }),
            ..Default::default()
        };
        let info = TableInfo {
            cdc_capture_instance: None,
            table: "snapshot".into(),
            ..make_table(vec![pk("id", "bigint")])
        };
        let s = scaffold_table(
            &info,
            crate::init::source_type_of("postgresql://u:p@localhost/db").unwrap(),
            &crate::init::SourceProvenance::Inline,
            &dest,
            Some("cdc"),
            DialPosture::Undeclared,
        )
        .unwrap();
        assert!(
            s.decisions.cdc_without_baseline && !s.decisions.compacts,
            "{}",
            s.text
        );
        assert!(s.text.contains("\n  layout: log_view"), "{}", s.text);
        let cfg = crate::config::Config::from_yaml(&s.text)
            .unwrap_or_else(|e| panic!("the scaffold must load: {e:#}\n{}", s.text));
        assert_eq!(
            crate::plan::load_settings::resolved_layout(&cfg, &cfg.exports[0], None),
            crate::plan::load_settings::CdcLayout::LogAndView
        );
    }

    /// An Oracle CDC stream cannot load into Snowflake.
    #[test]
    fn a_snowflake_scaffold_of_an_oracle_cdc_stream_has_no_load_block() {
        let dest = InitYamlDestination {
            gcs_bucket: Some("b".into()),
            snowflake: Some(crate::init::InitSnowflakeTarget::default()),
            ..Default::default()
        };
        let mut d = ScaffoldDecisions::default();
        let lines = load_block_lines(&dest, true, Some(crate::config::SourceType::Oracle), &mut d);
        assert!(d.load_refused && !d.has_load, "{lines:?}");
        assert!(
            lines.iter().any(|l| l.starts_with(NO_LOAD_BLOCK)),
            "{lines:?}"
        );
    }
}
