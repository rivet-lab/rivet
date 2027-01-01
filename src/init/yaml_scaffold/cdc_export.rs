//! The export block of one captured table, and of one stream that carries several.

use crate::config::SourceType;
use crate::init::partition::PartitionPick;
use crate::init::yaml_scaffold::cdc_names::{cdc_ident, per_cluster_note, server_id, slot_name};
use crate::init::yaml_scaffold::decimals::{cdc_multiplex_column_lines, decimal_override_lines};
use crate::init::yaml_scaffold::decisions::ScaffoldDecisions;
use crate::init::yaml_scaffold::destination::{
    CDC_NAME_SUFFIX, cdc_multiplex_destination, destination_scaffold, stemmed,
};
use crate::init::yaml_scaffold::yaml_text::yaml_quote_if_needed;
use crate::init::{InitYamlDestination, TableInfo};
use crate::source::init::CdcStream;

/// The line every scaffolded CDC export bounds its drain with.
pub(super) const BOUNDED_DRAIN_LINE: &str =
    "      until_current: true  # drain to the current log end and exit (good for a scheduler)";

/// The `mode: cdc` export block: `table:` + the `cdc:` knobs (engine-specific stream params, with the source prerequisite as an inline comment) + destination.
pub(super) fn cdc_export_lines(
    info: &TableInfo,
    source_type: SourceType,
    dest: &InitYamlDestination,
    qualified_table: &str,
    (ordinal, ident): (usize, &str),
    backfill: bool,
    d: &mut ScaffoldDecisions,
) -> Vec<String> {
    d.has_delta = true;
    let mut lines = vec![
        format!(
            "  - name: {}",
            yaml_quote_if_needed(&format!(
                "{}{}",
                info.table,
                seeded!("init-cdc-shares-batch-name", "", CDC_NAME_SUFFIX)
            ))
        ),
        "    # change data capture — reads the transaction log (grants: docs/reference/cdc.md)"
            .to_string(),
        format!("    table: {}", yaml_quote_if_needed(qualified_table)),
        "    mode: cdc".to_string(),
        "    format: parquet".to_string(),
        "    cdc:".to_string(),
        format!(
            "      checkpoint: ./cdc/{}.ckpt  # resume position; keep it (semantics of \
omitting differ per engine — see cdc.md)",
            stemmed(dest.cdc_name_stem.as_deref(), ident)
        ),
        BOUNDED_DRAIN_LINE.to_string(),
    ];
    lines.push(
        if backfill {
            d.has_baseline = true;
            "      backfill: auto  # baseline through the batch export above (paged by its key), after the anchor — no gap"
        } else if qualified_table.rsplit('.').next() == Some("snapshot") {
            d.cdc_without_baseline = true;
            "      # no baseline: a table named `snapshot` collides with the baseline's `snapshot/` sub-prefix — capture-only"
        } else {
            d.has_baseline = true;
            "      initial: snapshot  # first run: anchor, then read the whole table as the baseline; later runs take only changes"
        }
        .to_string(),
    );
    match crate::engines::of(source_type).init().cdc_stream {
        CdcStream::ServerId => lines.push(format!(
            "      server_id: {}  # unique replica id{}; source needs binlog_format=ROW + REPLICATION SLAVE and REPLICATION CLIENT grants",
            server_id(dest.cdc_name_stem.as_deref(), ordinal),
            per_cluster_note(dest)
        )),
        CdcStream::Slot => lines.push(format!(
            "      slot: {}  # logical slot (auto-created){}; source needs wal_level=logical + a REPLICATION role",
            slot_name(dest.cdc_name_stem.as_deref(), ident),
            per_cluster_note(dest)
        )),
        CdcStream::CaptureInstance => lines.push(match seeded!(
            "init-capture-instance-derived",
            &None::<String>,
            &info.cdc_capture_instance
        ) {
            Some(ci) => format!(
                "      capture_instance: {}  # the instance cdc.change_tables holds for this table; needs SQL Server Agent",
                yaml_quote_if_needed(ci)
            ),
            None => format!(
                "      capture_instance: {schema}_{table}  # CDC is not enabled on this table yet: EXEC sys.sp_cdc_enable_table @source_schema = N'{schema}', @source_name = N'{table}', @role_name = NULL, @capture_instance = N'{schema}_{table}'; needs SQL Server Agent",
                schema = info.schema,
                table = info.table
            ),
        }),
        CdcStream::LogMiner => lines.push(format!(
            "      # LogMiner: the table needs ALTER TABLE {qualified_table} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS; the user is a common C## user"
        )),
        CdcStream::ChangeStream => {}
    }
    lines.extend(destination_scaffold(info, source_type, dest, "cdc"));
    lines.extend(decimal_override_lines(info));
    lines
}

/// One consolidated `mode: cdc` export over MANY tables through a single stream.
pub(super) fn cdc_multiplex_export_lines(
    infos: &[TableInfo],
    source_type: SourceType,
    dest: &InitYamlDestination,
    d: &mut ScaffoldDecisions,
) -> Vec<String> {
    d.has_delta = true;
    d.has_baseline = true;
    let schema = infos.first().map_or("", |i| i.schema.as_str());
    let name = if schema.is_empty() {
        "cdc".to_string()
    } else {
        format!("{}_cdc", cdc_ident(schema))
    };
    let table_list = infos
        .iter()
        .map(|i| yaml_quote_if_needed(&i.table))
        .collect::<Vec<_>>()
        .join(", ");
    let mut lines = vec![
        format!("  - name: {}", yaml_quote_if_needed(&name)),
        "    # CDC over ALL tables through ONE stream (grants: docs/reference/cdc.md)".to_string(),
        format!("    tables: [{table_list}]"),
        "    mode: cdc".to_string(),
        "    format: parquet".to_string(),
        "    cdc:".to_string(),
        "      backfill: auto  # baseline through the batch exports above (a table's recipe = the export reading it), after the anchor — no gap"
            .to_string(),
        BOUNDED_DRAIN_LINE.to_string(),
    ];
    match crate::engines::of(source_type).init().cdc_stream {
        CdcStream::ServerId => {
            lines.push(format!(
                "      checkpoint: ./cdc/{}.ckpt  # one resume position for the whole stream",
                stemmed(dest.cdc_name_stem.as_deref(), &name)
            ));
            lines.push(format!(
                "      server_id: {}  # ONE replica id for the stream{}; source needs binlog_format=ROW + REPLICATION SLAVE and REPLICATION CLIENT grants",
                server_id(dest.cdc_name_stem.as_deref(), 0),
                per_cluster_note(dest)
            ));
        }
        CdcStream::Slot => {
            lines.push(format!(
                "      checkpoint: ./cdc/{}.ckpt  # the last position rivet confirmed on the slot",
                stemmed(dest.cdc_name_stem.as_deref(), &name)
            ));
            lines.push(format!(
                "      slot: {}  # ONE logical slot for the whole stream{}; source needs wal_level=logical + a REPLICATION role",
                slot_name(dest.cdc_name_stem.as_deref(), &name),
                per_cluster_note(dest)
            ));
        }
        CdcStream::LogMiner => lines.push(format!(
            "      checkpoint: ./cdc/{}.ckpt  # one resume position for the whole stream; every table needs ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS",
            stemmed(dest.cdc_name_stem.as_deref(), &name)
        )),
        CdcStream::CaptureInstance | CdcStream::ChangeStream => {}
    }
    lines.extend(cdc_multiplex_destination(dest));
    lines.extend(cdc_multiplex_column_lines(infos));
    lines.extend(cdc_multiplex_load_lines(infos, dest));
    lines
}

/// The per-table partition guesses, where the LOAD reads them for a stream: its `load.tables.<name>` blocks.
fn cdc_multiplex_load_lines(infos: &[TableInfo], dest: &InitYamlDestination) -> Vec<String> {
    let Some(guess) = dest.partition_guess() else {
        return Vec::new();
    };
    let guesses: Vec<String> = infos
        .iter()
        .filter_map(|i| {
            PartitionPick::of(i).column.map(|col| {
                format!(
                    "        {}: {{ partition: {{ column: {}, granularity: {} }} }}",
                    yaml_quote_if_needed(&i.table),
                    yaml_quote_if_needed(col),
                    guess.granularity.as_str()
                )
            })
        })
        .collect();
    if guesses.is_empty() {
        return Vec::new();
    }
    let mut lines = vec![
        "    load:".to_string(),
        format!(
            "      # Each table's warehouse partition, guessed from its own columns — {}",
            guess.why
        ),
        "      tables:".to_string(),
    ];
    lines.extend(guesses);
    lines
}

#[cfg(test)]
mod tests {
    use crate::config::SourceType;
    use crate::config::dial::DialPosture;
    use crate::init::yaml_scaffold::cdc_export::{
        cdc_export_lines, cdc_multiplex_export_lines, cdc_multiplex_load_lines,
    };
    use crate::init::yaml_scaffold::decisions::ScaffoldDecisions;
    use crate::init::yaml_scaffold::test_support::{
        HOSTILE_DECIMAL, col, decimal_col, hostile_table, make_table, pk, scaffold, top_level_keys,
    };
    use crate::init::yaml_scaffold::{generate_config, generate_schema_config, scaffold_schema};
    use crate::init::{ColumnInfo, InitYamlDestination, TableInfo};

    #[test]
    fn a_cdc_scaffold_names_the_stream_object_each_engine_reads() {
        let lines_for = |st: SourceType, info: &TableInfo| {
            let mut d = ScaffoldDecisions::default();
            cdc_export_lines(
                info,
                st,
                &InitYamlDestination::default(),
                "dbo.payments",
                (0, "payments"),
                false,
                &mut d,
            )
            .join("\n")
        };
        let mut info = make_table(vec![pk("id", "bigint")]);
        info.schema = "dbo".into();
        let derived = lines_for(SourceType::Mssql, &info);
        assert!(
            derived.contains("      capture_instance: dbo_payments  # CDC is not enabled on this table yet: EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'payments', @role_name = NULL, @capture_instance = N'dbo_payments';"),
            "{derived}"
        );
        info.cdc_capture_instance = Some("ci_payments_v2".into());
        let read = lines_for(SourceType::Mssql, &info);
        assert!(
            read.contains("      capture_instance: ci_payments_v2  # the instance cdc.change_tables holds for this table"),
            "{read}"
        );
        assert!(!read.contains("dbo_payments"), "{read}");
        let pg = lines_for(SourceType::Postgres, &info);
        assert!(pg.contains("      slot: rivet_payments  #"), "{pg}");
        assert!(pg.contains("    mode: cdc"), "{pg}");
    }

    /// A CDC stream needs both halves to be repeatable.
    #[test]
    fn a_scaffolded_cdc_export_carries_a_resume_position_and_a_bounded_run() {
        let cfg = scaffold(
            "cdc",
            &Default::default(),
            vec![pk("id", "bigint"), col("updated_at", "timestamp")],
        );
        let e = cfg
            .exports
            .iter()
            .find(|e| e.mode == crate::config::ExportMode::Cdc)
            .expect("the cdc export");
        let cdc = e
            .cdc
            .as_ref()
            .expect("a cdc scaffold must carry a cdc: block");
        assert!(
            cdc.checkpoint.is_some(),
            "no checkpoint: the next run re-anchors instead of resuming"
        );
        assert!(
            cdc.until_current,
            "an unbounded first run never returns, so there is no second run to be a delta"
        );
    }

    /// A table the Oracle capture would refuse is left out of a CDC scaffold with the capture's own reason, and a schema-wide CDC scaffold keeps the tables it can capture.
    #[test]
    fn an_oracle_table_logminer_cannot_mine_is_left_out_of_a_cdc_scaffold() {
        let url = "oracle://u@localhost:1521/FREEPDB1";
        let mut blob = make_table(vec![col("ID", "bigint")]);
        blob.table = "DOCS".into();
        blob.cdc_unmineable = Some("oracle cdc: `APP.DOCS` cannot be captured: B BLOB".into());
        let mut plain = make_table(vec![col("ID", "bigint")]);
        plain.table = "ORDERS".into();
        let scaffold = |mode: Option<&str>| {
            scaffold_schema(
                &[blob.clone(), plain.clone()],
                crate::init::source_type_of(url).unwrap(),
                &crate::init::SourceProvenance::Inline,
                "schema APP",
                &InitYamlDestination::default(),
                mode,
                DialPosture::Undeclared,
            )
            .unwrap()
        };
        let cdc = scaffold(Some("cdc"));
        assert_eq!(cdc.decisions.skipped, ["DOCS"], "{}", cdc.text);
        assert!(
            cdc.text.contains("# SKIPPED DOCS: oracle cdc:"),
            "{}",
            cdc.text
        );
        let cfg = crate::config::Config::from_yaml(&cdc.text)
            .unwrap_or_else(|e| panic!("{e:#}\n{}", cdc.text));
        assert_eq!(
            cfg.exports
                .iter()
                .map(|e| e.name.as_str())
                .collect::<Vec<_>>(),
            vec![cfg.exports[0].name.as_str()],
            "{}",
            cdc.text
        );
        assert!(
            cfg.exports[0].name.to_lowercase().contains("orders"),
            "{}",
            cdc.text
        );
        let batch = scaffold(None);
        assert!(batch.decisions.skipped.is_empty(), "{}", batch.text);
        assert!(!batch.text.contains("SKIPPED"), "{}", batch.text);
    }

    #[test]
    fn cdc_mode_scaffolds_cdc_block_not_batch() {
        let info = make_table(vec![col("id", "bigint"), decimal_col("amount", 18, 2)]);
        let dest = InitYamlDestination::default();
        let yaml = generate_config(
            &info,
            "mysql://rivet:rivet@localhost/rivet",
            &crate::init::SourceProvenance::Inline,
            &dest,
            Some("cdc"),
            None,
        )
        .unwrap();
        assert!(yaml.contains("mode: cdc"), "got:\n{yaml}");
        assert!(yaml.contains("    cdc:"), "cdc block missing:\n{yaml}");
        assert!(yaml.contains("checkpoint:"), "got:\n{yaml}");
        assert!(yaml.contains("server_id:"), "got:\n{yaml}");
        assert!(
            !yaml.contains("meta_columns"),
            "cdc must not emit meta_columns:\n{yaml}"
        );
        assert!(
            !yaml.contains("cursor_column"),
            "cdc must not emit cursor_column:\n{yaml}"
        );
        assert!(yaml.contains("amount: decimal(18,2)"), "got:\n{yaml}");
    }

    /// A CDC scaffold written to `-o <stem>.yaml` names its checkpoint and its destination after the stem, per table and for a whole schema, so two configs of one source never share either.
    #[test]
    fn a_cdc_scaffold_names_its_checkpoint_and_destination_after_the_output_file() {
        let t = |name: &str| TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "app".into(),
            table: name.into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![pk("id", "bigint")],
        };
        let staging = InitYamlDestination {
            cdc_name_stem: Some("staging".into()),
            ..Default::default()
        };
        let bucket = |stem: Option<&str>| InitYamlDestination {
            cdc_name_stem: stem.map(str::to_string),
            gcs_bucket: Some("b".into()),
            ..Default::default()
        };
        let one = |dest: &InitYamlDestination| {
            generate_config(
                &t("orders"),
                "mysql://u:p@localhost/app",
                &crate::init::SourceProvenance::Inline,
                dest,
                Some("cdc"),
                None,
            )
            .unwrap()
        };
        let named = one(&staging);
        assert!(
            named.contains("checkpoint: ./cdc/staging_orders.ckpt "),
            "{named}"
        );
        assert!(
            named.contains("path: ./output/staging/orders_cdc/"),
            "{named}"
        );
        assert!(
            one(&bucket(Some("staging"))).contains("prefix: exports/staging/orders_cdc/"),
            "{}",
            one(&bucket(Some("staging")))
        );
        let plain = one(&InitYamlDestination::default());
        assert!(plain.contains("checkpoint: ./cdc/orders.ckpt "), "{plain}");
        assert!(plain.contains("path: ./output/orders_cdc/"), "{plain}");
        assert!(one(&bucket(None)).contains("prefix: exports/orders_cdc/"));
        let schema = |dest: &InitYamlDestination| {
            generate_schema_config(
                &[t("orders"), t("invoices")],
                "mysql://u:p@localhost/app",
                &crate::init::SourceProvenance::Inline,
                "MySQL database \"app\"",
                dest,
                Some("cdc"),
                None,
            )
            .unwrap()
        };
        let named = schema(&staging);
        assert!(
            named.contains("checkpoint: ./cdc/staging_app_cdc.ckpt "),
            "{named}"
        );
        assert!(named.contains("path: ./output/staging/cdc/"), "{named}");
        assert!(schema(&bucket(Some("staging"))).contains("prefix: staging/cdc/"));
        let plain = schema(&InitYamlDestination::default());
        assert!(plain.contains("checkpoint: ./cdc/app_cdc.ckpt "), "{plain}");
        assert!(plain.contains("path: ./output/cdc/"), "{plain}");
        let oracle = |dest: &InitYamlDestination| {
            cdc_multiplex_export_lines(
                &[t("orders"), t("invoices")],
                SourceType::Oracle,
                dest,
                &mut ScaffoldDecisions::default(),
            )
            .join("\n")
        };
        let named = oracle(&staging);
        assert!(
            named.contains("checkpoint: ./cdc/staging_app_cdc.ckpt "),
            "{named}"
        );
        let plain = oracle(&InitYamlDestination::default());
        assert!(plain.contains("checkpoint: ./cdc/app_cdc.ckpt "), "{plain}");
        let postgres = |dest: &InitYamlDestination| {
            cdc_multiplex_export_lines(
                &[t("orders"), t("invoices")],
                SourceType::Postgres,
                dest,
                &mut ScaffoldDecisions::default(),
            )
            .join("\n")
        };
        for (dest, stem) in [
            (&staging, "staging_app_cdc"),
            (&InitYamlDestination::default(), "app_cdc"),
        ] {
            let yaml = postgres(dest);
            assert!(
                yaml.contains(&format!("checkpoint: ./cdc/{stem}.ckpt "))
                    && yaml.contains(&format!("slot: rivet_{stem} ")),
                "{yaml}"
            );
        }
    }

    #[test]
    fn whole_db_cdc_consolidates_into_one_tables_stream() {
        let orders = TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "app".into(),
            table: "orders".into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![col("id", "bigint"), decimal_col("amount", 18, 2)],
        };
        let invoices = TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "app".into(),
            table: "invoices".into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![col("id", "bigint"), decimal_col("total", 20, 4)],
        };
        let dest = InitYamlDestination::default();
        let yaml = generate_schema_config(
            &[orders, invoices],
            "mysql://rivet:rivet@localhost/app",
            &crate::init::SourceProvenance::Inline,
            "MySQL database \"app\"",
            &dest,
            Some("cdc"),
            None,
        )
        .unwrap();
        assert_eq!(
            yaml.matches("mode: cdc").count(),
            1,
            "one consolidated cdc export expected:\n{yaml}"
        );
        assert!(
            yaml.contains("tables: [orders, invoices]"),
            "both tables in one stream:\n{yaml}"
        );
        assert_eq!(
            yaml.matches("server_id:").count(),
            1,
            "one server_id for the whole stream:\n{yaml}"
        );
        assert!(
            yaml.contains("\"orders.amount\": decimal(18,2)"),
            "qualified override for orders:\n{yaml}"
        );
        assert!(
            yaml.contains("\"invoices.total\": decimal(20,4)"),
            "qualified override for invoices:\n{yaml}"
        );
    }

    /// The consolidated stream's baseline is `backfill.
    #[test]
    fn whole_db_cdc_scaffold_quotes_a_table_named_like_a_yaml_scalar() {
        let pk = |name: &str, ty: &str| ColumnInfo {
            is_primary_key: true,
            ..col(name, ty)
        };
        let t = |name: &str| TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "app".into(),
            table: name.into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![pk("id", "bigint")],
        };
        let dest = InitYamlDestination::default();
        let yaml = generate_schema_config(
            &[t("null"), t("orders")],
            "mysql://rivet:rivet@localhost/app",
            &crate::init::SourceProvenance::Inline,
            "MySQL database \"app\"",
            &dest,
            Some("cdc"),
            None,
        )
        .unwrap();
        let cfg = crate::config::Config::from_yaml(&yaml)
            .unwrap_or_else(|e| panic!("the scaffold must load: {e}\n{yaml}"));
        let stream = cfg
            .exports
            .iter()
            .find(|e| e.mode == crate::config::ExportMode::Cdc)
            .expect("one stream");
        assert_eq!(
            stream.tables.as_deref(),
            Some(&["null".to_string(), "orders".to_string()][..]),
            "{yaml}"
        );
        assert!(
            cfg.exports
                .iter()
                .any(|e| e.table.as_deref() == Some("null")),
            "the recipe reads the table literally named `null`:\n{yaml}"
        );
    }

    #[test]
    fn whole_db_cdc_scaffolds_a_backfill_recipe_per_table_not_a_snapshot_leg() {
        let pk = |name: &str, ty: &str| ColumnInfo {
            is_primary_key: true,
            ..col(name, ty)
        };
        let orders = TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "app".into(),
            table: "orders".into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![pk("id", "bigint"), decimal_col("amount", 18, 2)],
        };
        let audit = TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "app".into(),
            table: "audit".into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![col("note", "text")],
        };
        let dest = InitYamlDestination::default();
        let yaml = generate_schema_config(
            &[orders, audit],
            "mysql://rivet:rivet@localhost/app",
            &crate::init::SourceProvenance::Inline,
            "MySQL database \"app\"",
            &dest,
            Some("cdc"),
            None,
        )
        .unwrap();
        assert!(
            !yaml.contains("initial: snapshot"),
            "the baseline is the recipes, not the single-stream snapshot leg:\n{yaml}"
        );
        assert!(yaml.contains("backfill: auto"), "{yaml}");
        assert_eq!(yaml.matches("mode: cdc").count(), 1, "one stream:\n{yaml}");

        let cfg = crate::config::Config::from_yaml(&yaml)
            .expect("the scaffold must be a config rivet accepts");
        let stream = cfg
            .exports
            .iter()
            .find(|e| e.mode == crate::config::ExportMode::Cdc)
            .expect("the cdc export");
        let pairs = crate::config::resolve_backfill(stream, &cfg.exports)
            .expect("every captured table pairs with exactly one recipe");
        let mut paired: Vec<&str> = pairs.iter().map(|(t, _)| t.as_str()).collect();
        paired.sort_unstable();
        assert_eq!(paired, vec!["audit", "orders"]);
        let recipe = |t: &str| crate::config::backfill_recipe_for(&pairs, t).expect("paired above");
        assert_eq!(
            recipe("orders").chunk_key_lead(),
            Some("id"),
            "a single-column PK reads by keyset, as init would scaffold the batch export"
        );
        assert_eq!(recipe("audit").mode, crate::config::ExportMode::Full);
        assert!(
            recipe("audit").table.is_some() && recipe("audit").query.is_none(),
            "a recipe reads by `table:`, never `query:`:\n{yaml}"
        );
    }

    /// A stamp the warehouse does not partition by gets no partition, on a table's own export (with a comment) and in a stream's `load.tables`; a table without the refusal keeps its own.
    #[test]
    fn a_refused_partition_column_leaves_a_note_and_no_partition() {
        use crate::types::{RivetType, SourceColumn, TimeUnit, TypeMapping};
        let dest = InitYamlDestination {
            bigquery_project: Some("proj".into()),
            bigquery_dataset: Some("ds".into()),
            gcs_bucket: Some("b".into()),
            ..Default::default()
        };
        let mk = |table: &str, unit: TimeUnit| {
            let timezone = None;
            let read = RivetType::Timestamp { unit, timezone };
            let source = SourceColumn::simple("created_at", "datetime2", false);
            let id = ColumnInfo {
                is_primary_key: true,
                ..col("id", "bigint")
            };
            let made = ColumnInfo {
                delivered: Some(TypeMapping::from_source(&source, read)),
                ..col("created_at", "datetime2")
            };
            let mut info = TableInfo {
                cdc_capture_instance: None,
                hidden: false,
                cdc_unmineable: None,
                density: None,
                schema: "dbo".into(),
                table: table.into(),
                row_estimate: 100,
                total_bytes: None,
                columns: vec![id, made],
            };
            let guess = dest.partition_guess().expect("a warehouse is named");
            guess.mark(std::slice::from_mut(&mut info), crate::targets::partitions);
            info
        };
        let fine = mk("fine", TimeUnit::Nanosecond);
        let coarse = mk("coarse", TimeUnit::Microsecond);
        let stream = cdc_multiplex_load_lines(&[fine.clone(), coarse], &dest).join("\n");
        assert!(
            stream.contains("        coarse: { partition: { column: created_at"),
            "{stream}"
        );
        assert!(!stream.contains("fine: {"), "{stream}");
        assert!(cdc_multiplex_load_lines(std::slice::from_ref(&fine), &dest).is_empty());
        for mode in ["full", "incremental"] {
            let yaml = generate_schema_config(
                std::slice::from_ref(&fine),
                "sqlserver://rivet:rivet@localhost/app",
                &crate::init::SourceProvenance::Inline,
                "SQL Server database \"app\"",
                &dest,
                Some(mode),
                None,
            )
            .unwrap();
            assert!(
                yaml.contains("    # no partition by created_at: "),
                "{yaml}"
            );
            assert!(!yaml.contains("partition: {"), "{yaml}");
            crate::config::Config::from_yaml(&yaml).expect("a config rivet accepts");
        }
    }

    /// With BigQuery (day), ClickHouse (month) or Snowflake (day), the whole-DB scaffold's partition guesses sit where the LOAD reads them for a stream.
    #[test]
    fn whole_db_cdc_puts_each_tables_partition_where_the_load_reads_it() {
        let mk = |table: &str| TableInfo {
            cdc_capture_instance: None,
            hidden: false,
            cdc_unmineable: None,
            density: None,
            schema: "app".into(),
            table: table.into(),
            row_estimate: 100,
            total_bytes: None,
            columns: vec![
                ColumnInfo {
                    is_primary_key: true,
                    ..col("id", "bigint")
                },
                col("created_at", "datetime"),
            ],
        };
        use crate::config::load::{Granularity, PartitionForm};
        let bigquery = InitYamlDestination {
            bigquery_project: Some("proj".into()),
            bigquery_dataset: Some("ds".into()),
            gcs_bucket: Some("b".into()),
            ..Default::default()
        };
        let clickhouse = InitYamlDestination {
            clickhouse_url: Some("https://ch:8443".into()),
            clickhouse_database: Some("raw".into()),
            gcs_bucket: Some("b".into()),
            ..Default::default()
        };
        let snowflake = InitYamlDestination {
            snowflake: Some(crate::init::InitSnowflakeTarget {
                account: "a".into(),
                user: "u".into(),
                private_key_path: "/k.p8".into(),
                role: None,
                warehouse: "w".into(),
                database: "d".into(),
                schema: "s".into(),
                storage_integration: "i".into(),
            }),
            gcs_bucket: Some("b".into()),
            ..Default::default()
        };
        for (dest, want) in [
            (bigquery, Granularity::Day),
            (clickhouse, Granularity::Month),
            (snowflake, Granularity::Day),
        ] {
            for mode in [Some("cdc"), Some("incremental")] {
                let yaml = generate_schema_config(
                    &[mk("orders"), mk("items")],
                    "mysql://rivet:rivet@localhost/app",
                    &crate::init::SourceProvenance::Inline,
                    "MySQL database \"app\"",
                    &dest,
                    mode,
                    None,
                )
                .unwrap();
                let cfg = crate::config::Config::from_yaml(&yaml)
                    .expect("the scaffold must be a config rivet accepts");
                for table in ["orders", "items"] {
                    let export = cfg
                        .exports
                        .iter()
                        .find(|e| {
                            e.mode == crate::config::ExportMode::Cdc
                                || (mode != Some("cdc") && e.name == table)
                        })
                        .expect("the export that loads the table");
                    let spec =
                        crate::plan::load_settings::resolved_partition(&cfg, export, Some(table))
                            .unwrap_or_else(|| {
                                panic!("{table} has a partition where the load reads it:\n{yaml}")
                            });
                    assert!(
                        matches!(
                            spec.form,
                            PartitionForm::Column { ref column, granularity } if column == "created_at" && granularity == want
                        ),
                        "{mode:?} {table}: {spec:?}"
                    );
                }
                if mode == Some("cdc") {
                    assert!(
                        cfg.exports
                            .iter()
                            .filter(|e| e.mode != crate::config::ExportMode::Cdc)
                            .all(|e| e.load.is_none()),
                        "a recipe carries no `load:` block — the load never reads one:\n{yaml}"
                    );
                }
            }
        }
    }

    /// A whole-database CDC stream keys each decimal override by the exact `<table>.<column>` it names.
    #[test]
    fn a_hostile_column_name_keys_its_stream_override_exactly() {
        let dest = InitYamlDestination::default();
        let infos = [
            hostile_table("orders", "db", true),
            hostile_table("items", "db", true),
        ];
        let yaml = generate_schema_config(
            &infos,
            "mysql://u:p@h/d",
            &crate::init::SourceProvenance::Inline,
            "MySQL database \"x\ny: z\"",
            &dest,
            Some("cdc"),
            None,
        )
        .unwrap();
        let doc: serde_yaml_ng::Value =
            serde_yaml_ng::from_str(&yaml).unwrap_or_else(|e| panic!("must parse ({e}):\n{yaml}"));
        let stream = doc["exports"]
            .as_sequence()
            .unwrap()
            .iter()
            .find(|e| e["mode"].as_str() == Some("cdc"))
            .expect("the stream export");
        let cols = stream["columns"].as_mapping().expect("columns");
        for table in ["orders", "items"] {
            assert!(
                cols.contains_key(format!("{table}.{HOSTILE_DECIMAL}")),
                "{yaml}"
            );
        }
        assert_eq!(top_level_keys(&doc), ["exports", "source"], "{yaml}");
    }
}
